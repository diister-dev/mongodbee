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
import { checkTransactionEnabled, getSessionContext } from "../../session.ts";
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

/** Written to lock a document, in a transaction that replaces it whole. */
const LOCK_FIELD = "__mongodbee_lock__";

/** A guarded write carries the document twice in one statement, which MongoDB
 *  limits to 16 MB. */
const GUARDED_BYTES_LIMIT = 15 * 1024 * 1024;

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

export function digestOf({ bytes }: Snapshot): string {
  return createHash("sha1").update(bytes).digest("base64");
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  return m.BSON.ByteUtils.compare(a, b) === 0;
}

function unchangedSince(snapshot: Snapshot): m.Document {
  return { $eq: ["$$ROOT", { $literal: exactly(snapshot.bytes) }] };
}

/** The error of the write, when it is not the guard refusing it, must not be
 *  read as "changed since": it is thrown. */
function staleIndexes(error: unknown): number[] {
  if (!(error instanceof m.MongoBulkWriteError)) throw error;
  const errors = Array.isArray(error.writeErrors)
    ? error.writeErrors
    : [error.writeErrors];
  const refused = errors.filter(
    ({ code, errmsg }) =>
      code === CONVERSION_FAILURE && errmsg?.includes(STALE),
  );
  if (
    errors.length === 0 ||
    refused.length < errors.length ||
    error.result.getWriteConcernError()
  ) {
    throw errors.find((candidate) => !refused.includes(candidate)) ?? error;
  }
  return refused.map(({ index }) => index);
}

/** Runs `work` on slices of `items` at once, waiting for all of them before a
 *  failure is thrown so that no write outlives the migration. */
async function inParallelSlices<T, R>(
  items: readonly T[],
  work: (slice: readonly T[]) => Promise<readonly R[]>,
): Promise<R[]> {
  const size = Math.ceil(items.length / PARALLEL_BULKS);
  const slices = Array.from({ length: PARALLEL_BULKS }, (_, i) =>
    items.slice(i * size, (i + 1) * size),
  ).filter((slice) => slice.length > 0);
  const outcomes = await Promise.allSettled(slices.map(work));
  return outcomes.flatMap((outcome) => {
    if (outcome.status === "rejected") throw outcome.reason;
    return outcome.value;
  });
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
    const { _id } = exactly(bytes);
    return {
      id: _id,
      key: m.BSON.EJSON.stringify({ _id }, { relaxed: false }),
      bytes,
      document: m.BSON.deserialize(bytes, decodeOptions(collection, {})),
    };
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
        return await withSession(work);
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
    const found = await collection
      .find(filter, { raw: true })
      .sort({ _id: 1 })
      .limit(limit)
      .toArray();
    return found.map((bytes) =>
      snapshotOf(collection, bytes as unknown as Uint8Array),
    );
  }

  async function replace(
    collection: Raw,
    replacements: readonly Replacement[],
  ): Promise<Snapshot[]> {
    const collated = await hasCollation(collection);
    const guarded: Replacement[] = [];
    const changed: Snapshot[] = [];
    for (const replacement of replacements) {
      const { snapshot, document } = replacement;
      const lock = locked.get(snapshot.key);
      if (lock) {
        lock.written = true;
        await collection.replaceOne({ _id: snapshot.id } as Doc, document, {
          session: lock.session,
        });
        continue;
      }
      const size = snapshot.bytes.length + m.BSON.calculateObjectSize(document);
      if (
        !collated &&
        !incomparable.has(snapshot.key) &&
        size <= GUARDED_BYTES_LIMIT &&
        !needsReplaceOne(document)
      ) {
        guarded.push(replacement);
        continue;
      }
      const written = await writeAlone(collection, snapshot, (session) =>
        collection.replaceOne({ _id: snapshot.id } as Doc, document, {
          session,
        }),
      );
      if (!written) changed.push(snapshot);
    }
    const stale = await inParallelSlices(guarded, async (slice) => {
      const operations = slice.map(({ snapshot, document }) => ({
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
        return staleIndexes(error).map((index) => slice[index].snapshot);
      }
    });
    return [...changed, ...stale];
  }

  async function remove(
    collection: Raw,
    snapshots: readonly Snapshot[],
  ): Promise<Snapshot[]> {
    const collated = await hasCollation(collection);
    const changed: Snapshot[] = [];
    const guarded: Snapshot[] = [];
    for (const snapshot of snapshots) {
      const lock = locked.get(snapshot.key);
      if (lock) {
        lock.written = true;
        await collection.deleteOne({ _id: snapshot.id } as Doc, {
          session: lock.session,
        });
        continue;
      }
      if (
        !collated &&
        !incomparable.has(snapshot.key) &&
        snapshot.bytes.length <= GUARDED_BYTES_LIMIT
      ) {
        guarded.push(snapshot);
        continue;
      }
      const removed = await writeAlone(collection, snapshot, (session) =>
        collection.deleteOne({ _id: snapshot.id } as Doc, { session }),
      );
      if (!removed) changed.push(snapshot);
    }
    const stale = await inParallelSlices(guarded, async (slice) => {
      const { deletedCount } = await collection.bulkWrite(
        slice.map((snapshot) => ({
          deleteOne: {
            filter: {
              _id: snapshot.id,
              $expr: unchangedSince(snapshot),
            } as Doc,
          },
        })),
        { ordered: false },
      );
      if (deletedCount === slice.length) return [];
      const ids = slice.map(({ id }) => id);
      const left = await read(collection, { _id: { $in: ids } }, slice.length);
      const keys = new Set(left.map(({ key }) => key));
      return slice.filter(({ key }) => keys.has(key));
    });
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
