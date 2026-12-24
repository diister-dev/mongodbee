/**
 * Rewriting and deleting documents a running application may be writing.
 *
 * Each write says what the document held when it was read, and MongoDB applies
 * it only if the document still holds exactly that. A document changed since is
 * reported back to be read and handled again: it costs retries for itself
 * alone, and no lock, page or transaction spans two documents.
 *
 * @module
 */

import { createHash } from "node:crypto";
import * as m from "mongodb";
import type { Db } from "../../mongodb.ts";
import { PRIMARY } from "../../read-preference.ts";
import { decodeOptions } from "../../request-context.ts";
import {
  checkTransactionEnabled,
  getSessionContext,
  type WithSessionOptions,
} from "../../session.ts";
import {
  isRetryableTransactionFailure,
  isWriteConflictError,
} from "../../utils/retry.ts";

type Doc = Record<string, unknown>;
type Raw = m.Collection<m.Document>;

/** How long one document may keep changing before the migration gives up. */
const CONTENTION_BUDGET_MS = 120_000;

/** After this many refusals in a row, a document is locked before it is read. */
const ATTEMPTS_BEFORE_LOCK = 20;

/** Its writes are as durable as the ones around them, and like them do not
 *  wait for a member of the replica set that is down: the history record that
 *  follows them is what the deployment confirms. */
const ONE_DOCUMENT: WithSessionOptions = {
  readConcern: { level: "local" },
  writeConcern: { w: 1 },
};

/** Written to lock a document, in a transaction that replaces it whole. */
const LOCK_FIELD = "__mongodbee_lock__";

/** A guarded write carries the document twice in one statement, which MongoDB
 *  limits to 16 MB. */
const GUARDED_BYTES_LIMIT = 15 * 1024 * 1024;

/** The most a page holds, whatever its number of documents. */
const PAGE_BYTES = 16 * 1024 * 1024;

/** A bulk stays below what the driver sends as one command (16 MB), so that
 *  the server starts it whole or not at all. */
const BULK_BYTES = 8 * 1024 * 1024;
const BULK_STATEMENTS = 250;

/** Statements of one bulk run one after the other; those of a page touch
 *  different documents, so several bulks run at once. */
const PARALLEL_BULKS = 4;

const STALE = "mongodbee-stale-";
const CONVERSION_FAILURE = 241;
const DUPLICATE_KEY = 11000;
const OPERATION_NOT_SUPPORTED_IN_TRANSACTION = 263;

/** A document as it was read. */
export interface Snapshot {
  readonly id: unknown;
  readonly key: string;
  readonly bytes: Uint8Array;
  /** Decoded as the client's options ask: what a transform receives. */
  readonly document: Doc;
}

export interface Replacement {
  readonly snapshot: Snapshot;
  readonly document: Doc;
}

/** The stored values with their BSON types, so that comparing them with the
 *  document cannot differ for a reason other than a write. */
function exactly(bytes: Uint8Array): Doc {
  return m.BSON.deserialize(bytes, {
    promoteValues: false,
    promoteLongs: false,
    bsonRegExp: true,
  });
}

function keyOf(_id: unknown): string {
  return m.BSON.EJSON.stringify({ _id }, { relaxed: false });
}

export function digestOf({ bytes }: Snapshot): string {
  return createHash("sha1").update(bytes).digest("base64");
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  return m.BSON.ByteUtils.compare(a, b) === 0;
}

function unchangedSince(snapshot: Snapshot): m.Document {
  return { $eq: ["$$ROOT", { $literal: exactly(snapshot.bytes) }] };
}

type Refusal = { readonly index: number; readonly duplicate?: Error };

/** The statements the guard refused, and those a unique index did. Any other
 *  error is thrown: it must not be read as "changed since". */
function refusalsOf(error: unknown): Refusal[] {
  if (!(error instanceof m.MongoBulkWriteError)) throw error;
  const errors = [error.writeErrors].flat();
  if (errors.length === 0 || error.result.getWriteConcernError()) throw error;
  return errors.map(({ code, errmsg, index }) => {
    if (code === CONVERSION_FAILURE && errmsg?.includes(STALE)) {
      return { index };
    }
    if (code === DUPLICATE_KEY) return { index, duplicate: error };
    throw error;
  });
}

interface Sized {
  readonly bytes: number;
}

/** `items` in order, cut into bulks. */
function inBulks<T extends Sized>(items: readonly T[]): T[][] {
  const bulks: T[][] = [];
  let bytes = 0;
  for (const item of items) {
    const current = bulks.at(-1);
    if (
      current === undefined ||
      current.length === BULK_STATEMENTS ||
      bytes + item.bytes > BULK_BYTES
    ) {
      bulks.push([item]);
      bytes = item.bytes;
    } else {
      current.push(item);
      bytes += item.bytes;
    }
  }
  return bulks;
}

/** `items` in order, each one written alone apart from the others. */
function inRuns<T extends { readonly alone: boolean }>(
  items: readonly T[],
): T[][] {
  const runs: T[][] = [];
  for (const item of items) {
    const run = runs.at(-1);
    if (run === undefined || item.alone || run[0].alone) runs.push([item]);
    else run.push(item);
  }
  return runs;
}

/** Runs `work` on every bulk, `lanes` at a time, and starts no other one once
 *  a bulk has failed; those already running are waited for. */
async function runBulks<T, R>(
  bulks: readonly T[],
  lanes: number,
  work: (bulk: T) => Promise<readonly R[]>,
): Promise<R[]> {
  const results: R[] = [];
  let next = 0;
  let failure: { readonly error: unknown } | undefined;
  const lane = async () => {
    while (next < bulks.length && !failure) {
      try {
        results.push(...(await work(bulks[next++])));
      } catch (error) {
        failure ??= { error };
      }
    }
  };
  await Promise.all(Array.from({ length: lanes }, lane));
  if (failure) throw failure.error;
  return results;
}

/** What `replaceOne` treats apart from a pipeline update: a `$` field at the
 *  top is refused, and an empty timestamp there is filled in. */
function needsReplaceOne(document: Doc): boolean {
  return Object.entries(document).some(
    ([field, value]) =>
      field.startsWith("$") || (value instanceof m.Timestamp && value.isZero()),
  );
}

export interface UnchangedWrites {
  read(collection: Raw, filter: m.Document, limit: number): Promise<Snapshot[]>;
  /** Replaces the documents that did not change, and returns the others. */
  replace(
    collection: Raw,
    replacements: readonly Replacement[],
  ): Promise<Snapshot[]>;
  /** Deletes the documents that did not change, and returns the others. */
  remove(collection: Raw, snapshots: readonly Snapshot[]): Promise<Snapshot[]>;
  /**
   * Reads each of `stale` again and gives it to `attempt`, which returns it if
   * it changed once more, until it went through or stopped matching `filter`.
   */
  settle(
    collection: Raw,
    filter: m.Document,
    stale: readonly Snapshot[],
    attempt: (fresh: Snapshot) => Promise<readonly Snapshot[]>,
  ): Promise<void>;
  /** Gives a document another `_id` and other fields, without a moment where
   *  it is lost. */
  reidentify(
    collection: Raw,
    snapshot: Snapshot,
    filter: m.Document,
    fields: Doc & { _id: unknown },
  ): Promise<void>;
}

export function createUnchangedWrites(db: Db): UnchangedWrites {
  const collations = new Map<string, Promise<boolean>>();
  /** Collections where a document took a unique value another one gives up. */
  const handsOver = new Set<string>();
  /** Documents the guard refused though their bytes did not change: they hold
   *  a value that does not survive decoding (the retired `undefined` type). */
  const incomparable = new Set<string>();
  /** Documents locked by the transaction of a session, by key: nobody else can
   *  change them, so they are written in it without a guard. */
  const locked = new Map<
    string,
    { readonly session: m.ClientSession; written: boolean }
  >();

  /** `$eq` follows the collection's collation, under which "a" may equal "A". */
  function hasCollation(collection: Raw): Promise<boolean> {
    const name = collection.collectionName;
    const known = collations.get(name);
    if (known) return known;
    const asked = db
      .listCollections({ name }, { readPreference: PRIMARY })
      .toArray()
      .then(([info]) => {
        const { collation } =
          (info as { options?: m.CreateCollectionOptions } | undefined)
            ?.options ?? {};
        return collation !== undefined && collation.locale !== "simple";
      });
    collations.set(name, asked);
    return asked;
  }

  function snapshotOf(collection: Raw, bytes: Uint8Array): Snapshot {
    // From a copy: a decoded binary is a view, which a transform may edit.
    const document = m.BSON.deserialize(
      new Uint8Array(bytes),
      decodeOptions(collection, {}),
    );
    // Text is the same whatever the options; a number has lost its type.
    const { _id } =
      typeof document._id === "string" ? document : exactly(bytes);
    return { id: _id, key: keyOf(_id), bytes, document };
  }

  const pause = () =>
    new Promise((resolve) => setTimeout(resolve, Math.random() * 10));

  function stillContended(collection: Raw, id: unknown, cause?: unknown) {
    return new Error(
      `Document ${String(id)} of ${collection.collectionName} kept being written for ${CONTENTION_BUDGET_MS / 1000} s. ` +
        "Nothing written to it was overwritten; stop what writes it, then migrate again.",
      { cause },
    );
  }

  /** `work` on one document, in a transaction of its own where the server and
   *  the collection allow one. */
  async function alone<T>(
    collection: Raw,
    id: unknown,
    work: (session: m.ClientSession | undefined) => Promise<T>,
  ): Promise<T> {
    if (!(await checkTransactionEnabled(db.client, db))) {
      return await work(undefined);
    }
    const { withSession } = getSessionContext(db.client);
    const deadline = Date.now() + CONTENTION_BUDGET_MS;
    while (true) {
      try {
        return await withSession(work, ONE_DOCUMENT);
      } catch (error) {
        const code = (error as { code?: unknown } | null)?.code;
        if (code === OPERATION_NOT_SUPPORTED_IN_TRANSACTION) {
          return await work(undefined);
        }
        if (
          !isRetryableTransactionFailure(error) &&
          !isWriteConflictError(error)
        ) {
          throw error;
        }
        if (Date.now() > deadline) throw stillContended(collection, id, error);
        await pause();
      }
    }
  }

  /** For what a guarded statement cannot carry or compare: read, compare and
   *  write, isolated by a transaction. */
  function writeAlone(
    collection: Raw,
    snapshot: Snapshot,
    write: (session: m.ClientSession | undefined) => Promise<unknown>,
  ): Promise<boolean> {
    return alone(collection, snapshot.id, async (session) => {
      const stored = await collection.findOne({ _id: snapshot.id } as Doc, {
        session,
        raw: true,
      });
      if (stored === null) return true;
      if (!sameBytes(stored as unknown as Uint8Array, snapshot.bytes)) {
        return false;
      }
      await write(session);
      return true;
    });
  }

  async function read(
    collection: Raw,
    filter: m.Document,
    limit: number,
  ): Promise<Snapshot[]> {
    const cursor = collection
      .find(filter, { raw: true })
      .sort({ _id: 1 })
      .limit(limit);
    const page: Snapshot[] = [];
    let bytes = 0;
    try {
      for await (const found of cursor) {
        const document = found as unknown as Uint8Array;
        page.push(snapshotOf(collection, document));
        bytes += document.length;
        if (bytes >= PAGE_BYTES) break;
      }
    } finally {
      await cursor.close();
    }
    return page;
  }

  type Guarded = Replacement & Sized & { readonly alone: boolean };
  type Refused = {
    readonly snapshot: Snapshot;
    readonly duplicate?: unknown;
  };

  async function replaceGuarded(
    collection: Raw,
    bulk: readonly Guarded[],
  ): Promise<Refused[]> {
    const operations = bulk.map(({ snapshot, document }) => ({
      updateOne: {
        filter: { _id: snapshot.id } as Doc,
        update: [
          {
            $replaceWith: {
              $cond: [
                unchangedSince(snapshot),
                { $literal: document },
                // Read from the document, so that it fails when it is
                // reached and not while the pipeline is parsed.
                { $toInt: { $concat: [STALE, { $type: "$_id" }] } },
              ],
            },
          },
        ],
      },
    }));
    try {
      await collection.bulkWrite(operations, { ordered: false });
      return [];
    } catch (error) {
      return refusalsOf(error).map(({ index, duplicate }) => ({
        snapshot: bulk[index].snapshot,
        duplicate,
      }));
    }
  }

  async function replaceAlone(
    collection: Raw,
    { snapshot, document }: Replacement,
  ): Promise<Refused[]> {
    const lock = locked.get(snapshot.key);
    if (lock) {
      lock.written = true;
      await collection.replaceOne({ _id: snapshot.id } as Doc, document, {
        session: lock.session,
      });
      return [];
    }
    try {
      const written = await writeAlone(collection, snapshot, (session) =>
        collection.replaceOne({ _id: snapshot.id } as Doc, document, {
          session,
        }),
      );
      return written ? [] : [{ snapshot }];
    } catch (error) {
      if ((error as { code?: unknown } | null)?.code !== DUPLICATE_KEY) {
        throw error;
      }
      return [{ snapshot, duplicate: error }];
    }
  }

  async function replace(
    collection: Raw,
    replacements: readonly Replacement[],
  ): Promise<Snapshot[]> {
    const collated = await hasCollation(collection);
    const changes: Guarded[] = [];
    for (const { snapshot, document } of replacements) {
      const written = m.BSON.serialize(document, { ignoreUndefined: false });
      const special = needsReplaceOne(document);
      // Nothing to write. A document changed since it was read holds what it
      // would if that change had come after this one.
      if (!special && sameBytes(written, snapshot.bytes)) continue;
      const bytes = snapshot.bytes.length + written.length;
      changes.push({
        snapshot,
        document,
        bytes,
        alone:
          special ||
          collated ||
          locked.has(snapshot.key) ||
          incomparable.has(snapshot.key) ||
          bytes > GUARDED_BYTES_LIMIT,
      });
    }
    const write = (items: readonly Guarded[], lanes: number) =>
      runBulks(inRuns(items).flatMap(inBulks), lanes, (bulk) =>
        bulk[0].alone
          ? replaceAlone(collection, bulk[0])
          : replaceGuarded(collection, bulk),
      );
    const { collectionName } = collection;
    let refused = await write(
      changes,
      handsOver.has(collectionName) ? 1 : PARALLEL_BULKS,
    );
    const duplicates = new Set(
      refused.flatMap(({ snapshot, duplicate }) =>
        duplicate ? [snapshot] : [],
      ),
    );
    // The value may belong to a document of another bulk that gives it up:
    // one after the other, in the order of the page, each finds it free.
    if (duplicates.size > 0 && !handsOver.has(collectionName)) {
      handsOver.add(collectionName);
      refused = [
        ...refused.filter(({ duplicate }) => !duplicate),
        ...(await write(
          changes.filter(({ snapshot }) => duplicates.has(snapshot)),
          1,
        )),
      ];
    }
    // A value may still be held by a document that changed and comes back
    // later: with one of those, the duplicates are tried again after it.
    if (refused.length > 0 && refused.every(({ duplicate }) => duplicate)) {
      throw refused[0].duplicate;
    }
    const again = new Set(refused.map(({ snapshot }) => snapshot));
    return replacements
      .map(({ snapshot }) => snapshot)
      .filter((snapshot) => again.has(snapshot));
  }

  async function remove(
    collection: Raw,
    snapshots: readonly Snapshot[],
  ): Promise<Snapshot[]> {
    const collated = await hasCollation(collection);
    const changed: Snapshot[] = [];
    const guarded: { snapshot: Snapshot; bytes: number }[] = [];
    for (const snapshot of snapshots) {
      const lock = locked.get(snapshot.key);
      if (lock) {
        lock.written = true;
        await collection.deleteOne({ _id: snapshot.id } as Doc, {
          session: lock.session,
        });
        continue;
      }
      const bytes = snapshot.bytes.length;
      if (
        !collated &&
        !incomparable.has(snapshot.key) &&
        bytes <= GUARDED_BYTES_LIMIT
      ) {
        guarded.push({ snapshot, bytes });
        continue;
      }
      const removed = await writeAlone(collection, snapshot, (session) =>
        collection.deleteOne({ _id: snapshot.id } as Doc, { session }),
      );
      if (!removed) changed.push(snapshot);
    }
    const stale = await runBulks(
      inBulks(guarded),
      PARALLEL_BULKS,
      async (bulk) => {
        const { deletedCount } = await collection.bulkWrite(
          bulk.map(({ snapshot }) => ({
            deleteOne: {
              filter: {
                _id: snapshot.id,
                $expr: unchangedSince(snapshot),
              } as Doc,
            },
          })),
          { ordered: false },
        );
        if (deletedCount === bulk.length) return [];
        const left = await collection
          .find(
            { _id: { $in: bulk.map(({ snapshot }) => snapshot.id) } } as Doc,
            {
              projection: { _id: 1 },
              raw: true,
            },
          )
          .toArray();
        const keys = new Set(
          left.map((found) =>
            keyOf(exactly(found as unknown as Uint8Array)._id),
          ),
        );
        return bulk
          .map(({ snapshot }) => snapshot)
          .filter(({ key }) => keys.has(key));
      },
    );
    return [...changed, ...stale];
  }

  /** Whether the document was handled, or needed no handling any more. */
  function attemptLocked(
    collection: Raw,
    filter: m.Document,
    id: unknown,
    attempt: (fresh: Snapshot) => Promise<readonly Snapshot[]>,
  ): Promise<boolean> {
    return alone(collection, id, async (session) => {
      if (!session) return false;
      const { matchedCount } = await collection.updateOne(
        { $and: [filter, { _id: id }] },
        { $set: { [LOCK_FIELD]: true } },
        { session },
      );
      if (matchedCount === 0) return true;
      const stored = await collection.findOne({ _id: id } as Doc, {
        session,
        raw: true,
      });
      const { [LOCK_FIELD]: _lock, ...document } = exactly(
        stored as unknown as Uint8Array,
      );
      const fresh = snapshotOf(collection, m.BSON.serialize(document));
      const lock = { session, written: false };
      locked.set(fresh.key, lock);
      try {
        await attempt(fresh);
      } finally {
        locked.delete(fresh.key);
      }
      if (!lock.written) {
        await collection.replaceOne({ _id: id } as Doc, document, { session });
      }
      return true;
    });
  }

  async function settle(
    collection: Raw,
    filter: m.Document,
    stale: readonly Snapshot[],
    attempt: (fresh: Snapshot) => Promise<readonly Snapshot[]>,
  ): Promise<void> {
    for (const { id, bytes } of stale) {
      let previous = bytes;
      const deadline = Date.now() + CONTENTION_BUDGET_MS;
      for (let attempts = 1; ; attempts++) {
        if (
          attempts > ATTEMPTS_BEFORE_LOCK &&
          (await attemptLocked(collection, filter, id, attempt))
        ) {
          break;
        }
        const [fresh] = await read(
          collection,
          { $and: [filter, { _id: id }] },
          1,
        );
        if (!fresh) break;
        if (sameBytes(fresh.bytes, previous)) incomparable.add(fresh.key);
        previous = fresh.bytes;
        if ((await attempt(fresh)).length === 0) break;
        if (Date.now() > deadline) throw stillContended(collection, id);
      }
    }
  }

  async function reidentify(
    collection: Raw,
    snapshot: Snapshot,
    filter: m.Document,
    fields: Doc & { _id: unknown },
  ): Promise<void> {
    const source = { _id: snapshot.id } as Doc;
    await alone(collection, snapshot.id, async (session) => {
      const stored = await collection.findOne(
        { $and: [filter, source] },
        { session, raw: true },
      );
      if (stored === null) return;
      const before: m.Document = exactly(stored as unknown as Uint8Array);
      const after: m.Document = { ...before, ...fields };
      if (session) {
        await collection.deleteOne(source, { session });
        await collection.insertOne(after, { session });
        return;
      }
      // Nothing undoes a delete here, so the insert goes first; only a unique
      // index that both copies cannot share makes the delete go first.
      try {
        await collection.insertOne(after);
      } catch (error) {
        const duplicate = error as { code?: unknown; keyPattern?: Doc };
        if (
          duplicate.code !== DUPLICATE_KEY ||
          duplicate.keyPattern === undefined ||
          "_id" in duplicate.keyPattern
        ) {
          throw error;
        }
        await collection.deleteOne(source);
        try {
          await collection.insertOne(after);
        } catch (refused) {
          await collection.insertOne(before);
          throw refused;
        }
        return;
      }
      await collection.deleteOne(source);
    });
  }

  return { read, replace, remove, settle, reidentify };
}
