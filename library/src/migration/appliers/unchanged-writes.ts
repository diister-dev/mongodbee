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

/** Written then removed in one transaction, to lock a document. */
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

export function digestOf({ bytes }: Pick<Snapshot, "bytes">): string {
  return createHash("sha1").update(bytes).digest("base64");
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  return m.BSON.ByteUtils.compare(a, b) === 0;
}

function unchangedSince(snapshot: Snapshot): m.Document {
  return { $eq: ["$$ROOT", { $literal: exactly(snapshot.bytes) }] };
}

type Refusal = {
  readonly index: number;
  readonly duplicate?: Error;
  /** The value already held is the `_id`. */
  readonly onId?: boolean;
};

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
    if (code === DUPLICATE_KEY) {
      return {
        index,
        duplicate: error,
        onId: errmsg?.includes(" index: _id_ "),
      };
    }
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

/** What an attempt at a document that kept changing came to. */
export interface Attempt {
  /** The document, if it changed once more. */
  readonly changed: readonly Snapshot[];
  readonly learned?: Learned;
}

/** What an attempt knows of the database if its writes are there. One whose
 *  transaction is undone gets neither call. */
export interface Learned {
  /** The writes are there for good. */
  adopt(): void;
  /** Its commit got no answer: they are there or not, so neither this nor what
   *  was known before of the same documents can be trusted. */
  forget(): void;
}

export interface GuardedWrites {
  read(collection: Raw, filter: m.Document, limit: number): Promise<Snapshot[]>;
  /** Replaces the documents that did not change, and returns the others. One
   *  that is gone needs nothing more, unless `missing` says it is a change. */
  replace(
    collection: Raw,
    replacements: readonly Replacement[],
    options?: { readonly missing: "changed" },
  ): Promise<Snapshot[]>;
  /** Inserts the documents whose `_id` nothing holds, and returns the `_id` of
   *  the others. */
  insert(collection: Raw, documents: readonly Doc[]): Promise<unknown[]>;
  /** Deletes the documents that did not change, and returns the others. */
  remove(collection: Raw, snapshots: readonly Snapshot[]): Promise<Snapshot[]>;
}

type Try = (fresh: Snapshot, writes: GuardedWrites) => Promise<Attempt>;

export interface UnchangedWrites extends GuardedWrites {
  /**
   * Reads each of `stale` again and gives it to `attempt`, until it went
   * through or stopped matching `filter`. What `attempt` writes goes through
   * the `writes` it is given: they may belong to a transaction.
   */
  settle(
    collection: Raw,
    filter: m.Document,
    stale: readonly Snapshot[],
    attempt: Try,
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

/** A document among those of every collection: a flow writes in two, where the
 *  same `_id` may be. */
const placeOf = (collection: Raw, { key }: Snapshot) =>
  `${collection.collectionName} ${key}`;

export function createUnchangedWrites(db: Db): UnchangedWrites {
  const collations = new Map<string, Promise<boolean>>();
  /** Documents the guard refused though their bytes did not change: they hold
   *  a value that does not survive decoding (the retired `undefined` type). */
  const incomparable = new Set<string>();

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
      key: keyOf(_id),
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
    whenMissing = true,
  ): Promise<boolean> {
    return alone(collection, snapshot.id, async (session) => {
      const stored = await collection.findOne({ _id: snapshot.id } as Doc, {
        session,
        raw: true,
      });
      if (stored === null) return whenMissing;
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
    session?: m.ClientSession,
  ): Promise<Snapshot[]> {
    const cursor = collection
      .find(filter, { raw: true, session })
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

  /** Whether the order of the writes matters: a value one document gives up
   *  may be the one the next takes. */
  async function hasUniqueIndex(collection: Raw): Promise<boolean> {
    const indexes = await collection.listIndexes().toArray();
    return indexes.some(({ name, unique }) => unique && name !== "_id_");
  }

  type Guarded = Replacement & Sized;
  type Refused = {
    readonly snapshot: Snapshot;
    readonly duplicate?: unknown;
  };

  async function replaceGuarded(
    collection: Raw,
    bulk: readonly Guarded[],
    missingIsChanged: boolean,
  ): Promise<Refused[]> {
    const operations = bulk.map(({ snapshot, document }) => ({
      updateOne: {
        filter: { _id: snapshot.id } as Doc,
        // A missing document then fails the guard, instead of matching nothing.
        upsert: missingIsChanged,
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
    missingIsChanged: boolean,
  ): Promise<Refused[]> {
    try {
      const written = await writeAlone(
        collection,
        snapshot,
        (session) =>
          collection.replaceOne({ _id: snapshot.id } as Doc, document, {
            session,
          }),
        !missingIsChanged,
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
    options?: { readonly missing: "changed" },
  ): Promise<Snapshot[]> {
    const missingIsChanged = options?.missing === "changed";
    const collated = await hasCollation(collection);
    const sized = replacements.map(
      (replacement): Guarded & { alone: boolean } => {
        const { snapshot, document } = replacement;
        const bytes =
          snapshot.bytes.length + m.BSON.calculateObjectSize(document);
        return {
          ...replacement,
          bytes,
          alone:
            collated ||
            incomparable.has(placeOf(collection, snapshot)) ||
            bytes > GUARDED_BYTES_LIMIT ||
            needsReplaceOne(document),
        };
      },
    );
    const inOrder =
      replacements.length > 1 && (await hasUniqueIndex(collection));
    // In the order of the page, a document written alone ends the bulk before.
    const bulks = inOrder
      ? sized
          .reduce<(typeof sized)[]>((runs, item) => {
            const run = runs.at(-1);
            if (run === undefined || item.alone || run[0].alone) {
              runs.push([item]);
            } else {
              run.push(item);
            }
            return runs;
          }, [])
          .flatMap(inBulks)
      : [
          ...inBulks(sized.filter(({ alone }) => !alone)),
          ...sized.filter(({ alone }) => alone).map((item) => [item]),
        ];
    const refused = await runBulks(
      bulks,
      inOrder ? 1 : PARALLEL_BULKS,
      async (bulk) =>
        bulk[0].alone
          ? await replaceAlone(collection, bulk[0], missingIsChanged)
          : await replaceGuarded(collection, bulk, missingIsChanged),
    );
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

  async function insert(
    collection: Raw,
    documents: readonly Doc[],
  ): Promise<unknown[]> {
    const sized = documents.map((document) => ({
      document,
      bytes: m.BSON.calculateObjectSize(document),
    }));
    return await runBulks(inBulks(sized), PARALLEL_BULKS, async (bulk) => {
      try {
        await collection.bulkWrite(
          bulk.map(({ document }) => ({ insertOne: { document } })),
          { ordered: false },
        );
        return [];
      } catch (error) {
        return refusalsOf(error).map(({ index, onId }) => {
          if (!onId) throw error;
          return bulk[index].document._id;
        });
      }
    });
  }

  async function remove(
    collection: Raw,
    snapshots: readonly Snapshot[],
  ): Promise<Snapshot[]> {
    const collated = await hasCollation(collection);
    const changed: Snapshot[] = [];
    const guarded: { snapshot: Snapshot; bytes: number }[] = [];
    for (const snapshot of snapshots) {
      const bytes = snapshot.bytes.length;
      if (
        !collated &&
        !incomparable.has(placeOf(collection, snapshot)) &&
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

  const unlocked: GuardedWrites = {
    read: (collection, filter, limit) => read(collection, filter, limit),
    replace,
    insert,
    remove,
  };

  /** Writes of a transaction, of documents it has read: MongoDB refuses the
   *  write of one that changed since, and the transaction starts over. */
  function writesWithin(session: m.ClientSession): GuardedWrites {
    return {
      read: (collection, filter, limit) =>
        read(collection, filter, limit, session),
      async replace(collection, replacements) {
        for (const { snapshot, document } of replacements) {
          await collection.replaceOne({ _id: snapshot.id } as Doc, document, {
            session,
          });
        }
        return [];
      },
      async insert(collection, documents) {
        for (const document of documents) {
          await collection.insertOne(document, { session });
        }
        return [];
      },
      async remove(collection, snapshots) {
        for (const { id } of snapshots) {
          await collection.deleteOne({ _id: id } as Doc, { session });
        }
        return [];
      },
    };
  }

  /** Whether the document was handled, or needed no handling any more. */
  async function attemptLocked(
    collection: Raw,
    filter: m.Document,
    id: unknown,
    attempt: Try,
  ): Promise<boolean> {
    let unanswered: Attempt | undefined;
    const committed = await alone<Attempt | undefined>(
      collection,
      id,
      async (session) => {
        unanswered?.learned?.forget();
        unanswered = undefined;
        if (!session) return undefined;
        const itself = { _id: id } as Doc;
        const { matchedCount } = await collection.updateOne(
          { $and: [filter, itself] },
          { $set: { [LOCK_FIELD]: true } },
          { session },
        );
        if (matchedCount === 0) return { changed: [] };
        await collection.updateOne(
          itself,
          { $unset: { [LOCK_FIELD]: true } },
          { session },
        );
        const [fresh] = await read(collection, itself, 1, session);
        unanswered = await attempt(fresh, writesWithin(session));
        return unanswered;
      },
    );
    committed?.learned?.adopt();
    return committed !== undefined;
  }

  async function settle(
    collection: Raw,
    filter: m.Document,
    stale: readonly Snapshot[],
    attempt: Try,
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
        if (sameBytes(fresh.bytes, previous)) {
          incomparable.add(placeOf(collection, fresh));
        }
        previous = fresh.bytes;
        const { changed, learned } = await attempt(fresh, unlocked);
        learned?.adopt();
        if (changed.length === 0) break;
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

  return { ...unlocked, settle, reidentify };
}
