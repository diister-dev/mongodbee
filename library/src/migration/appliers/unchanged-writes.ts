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
import {
  DUPLICATE_KEY_CODE,
  duplicateKeyOf,
  isDuplicateKeyError,
} from "../../duplicate-key.ts";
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
import { inLockTurn } from "../migration-lock.ts";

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

/** `$eq` follows the collection's collation, under which "a" may equal "A"; a
 *  hash does not, but takes 1.2 for 1.3. Together they miss nothing. */
function unchangedSince(snapshot: Snapshot, collated: boolean): m.Document {
  const read = { $literal: exactly(snapshot.bytes) };
  if (!collated) return { $eq: ["$$ROOT", read] };
  const hash = (value: string) => ({ $toHashedIndexKey: value });
  return {
    $let: {
      vars: { read },
      in: {
        $and: [
          { $eq: ["$$ROOT", "$$read"] },
          { $eq: [hash("$$ROOT"), hash("$$read")] },
        ],
      },
    },
  };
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
    if (code === DUPLICATE_KEY_CODE) {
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
  /** Collections where a document took a unique value another one gives up. */
  const handsOver = new Set<string>();
  /** Documents the guard refused though their bytes did not change: they hold
   *  a value that does not survive decoding (the retired `undefined` type). */
  const incomparable = new Set<string>();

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
        return await inLockTurn(db, () => withSession(work, ONE_DOCUMENT));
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

  type Guarded = Replacement &
    Sized & {
      readonly alone: boolean;
      readonly collated: boolean;
      readonly missingIsChanged: boolean;
    };
  type Refused = {
    readonly snapshot: Snapshot;
    readonly duplicate?: Error;
  };

  const writtenIf = (condition: m.Document, document: Doc) => [
    {
      $replaceWith: {
        $cond: [
          condition,
          { $literal: document },
          // Read from the document, so that it fails when it is reached and
          // not while the pipeline is parsed.
          { $toInt: { $concat: [STALE, { $type: "$_id" }] } },
        ],
      },
    },
  ];

  function guardedUpdate(item: Guarded) {
    const { snapshot, document, collated, missingIsChanged } = item;
    return {
      filter: { _id: snapshot.id } as Doc,
      update: writtenIf(unchangedSince(snapshot, collated), document),
      // A missing document then fails the guard, instead of matching nothing.
      upsert: missingIsChanged,
    };
  }

  async function replaceGuarded(
    collection: Raw,
    bulk: readonly Guarded[],
  ): Promise<Refused[]> {
    try {
      await collection.bulkWrite(
        bulk.map((item) => ({ updateOne: guardedUpdate(item) })),
        { ordered: false },
      );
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
    { snapshot, document, missingIsChanged }: Guarded,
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
      if (!isDuplicateKeyError(error)) throw error;
      return [{ snapshot, duplicate: error as Error }];
    }
  }

  /** The document that holds the unique value `item` takes. */
  async function holderOf(
    collection: Raw,
    item: Guarded,
  ): Promise<Snapshot | undefined> {
    let refusal: unknown;
    try {
      if (item.alone) {
        const [refused] = await replaceAlone(collection, item);
        refusal = refused?.duplicate;
      } else {
        const { filter, update, upsert } = guardedUpdate(item);
        await collection.updateOne(filter, update, { upsert });
      }
    } catch (error) {
      // Only the answer to a statement sent by itself carries the value.
      refusal = error;
    }
    const value = Object.entries(duplicateKeyOf(refusal)?.keyValue ?? {});
    if (value.length === 0) return undefined;
    const [holder] = await read(
      collection,
      {
        $and: [
          { _id: { $ne: item.snapshot.id } },
          ...value.map(([path, held]) => ({ [path]: { $eq: held } })),
        ],
      },
      1,
    );
    return holder;
  }

  /** What makes the first of `stuck` impossible to write, if it can be told:
   *  documents that exchange their values, or two that end with the same. */
  async function whyStuck(
    collection: Raw,
    page: readonly Replacement[],
    stuck: readonly Guarded[],
  ): Promise<string | undefined> {
    const waiting = new Map(stuck.map((item) => [item.snapshot.key, item]));
    const passed: string[] = [];
    let item = stuck[0];
    while (true) {
      const holder = await holderOf(collection, item);
      if (!holder) return undefined;
      const id = keyOf(item.snapshot.id);
      const held = keyOf(holder.id);
      passed.push(id);
      const start = passed.indexOf(held);
      if (start >= 0) {
        const cycle = passed.slice(start);
        const some = cycle.slice(0, 5).join(", ");
        return `These documents exchange unique values, each taking the one of the next, and none can be written first: ${some}${cycle.length > 5 ? `, … (${cycle.length} documents)` : ""}. Give them temporary values in a first transform, or drop the index and create it again after.`;
      }
      const next = waiting.get(held);
      if (next) {
        item = next;
        continue;
      }
      return page.some(({ snapshot }) => snapshot.key === held)
        ? `Two documents end with the same unique value: ${[id, held].sort().join(" and ")}.`
        : `Document ${id} takes the unique value of ${held}, which keeps it or gives it up only later.`;
    }
  }

  async function replace(
    collection: Raw,
    replacements: readonly Replacement[],
    options?: { readonly missing: "changed" },
  ): Promise<Snapshot[]> {
    const missingIsChanged = options?.missing === "changed";
    const collated = await hasCollation(collection);
    const changes: Guarded[] = [];
    for (const { snapshot, document } of replacements) {
      const written = m.BSON.serialize(document, collection.bsonOptions);
      const special = needsReplaceOne(document);
      // Nothing to write. A document changed since it was read holds what it
      // would if that change had come after this one; one that is gone does not.
      if (!missingIsChanged && !special && sameBytes(written, snapshot.bytes)) {
        continue;
      }
      const bytes = snapshot.bytes.length + written.length;
      changes.push({
        snapshot,
        document,
        bytes,
        collated,
        missingIsChanged,
        alone:
          special ||
          incomparable.has(placeOf(collection, snapshot)) ||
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
    const refused = new Map<Snapshot, Refused>();
    const duplicates = () =>
      changes.filter(({ snapshot }) => refused.get(snapshot)?.duplicate);
    const attempt = async (items: readonly Guarded[], lanes: number) => {
      const again = await write(items, lanes);
      for (const { snapshot } of items) refused.delete(snapshot);
      for (const refusal of again) refused.set(refusal.snapshot, refusal);
    };
    await attempt(changes, handsOver.has(collectionName) ? 1 : PARALLEL_BULKS);
    // The value may belong to a document that gives it up in turn. Tried until
    // none gets through, they all do or fail whatever the order the server saw
    // them in; one way then the other, a long chain takes a few passes.
    let stuck = duplicates();
    for (let backwards = false; stuck.length > 0; backwards = !backwards) {
      handsOver.add(collectionName);
      const before = stuck.length;
      await attempt(backwards ? stuck.toReversed() : stuck, 1);
      stuck = duplicates();
      if (stuck.length === before) break;
    }
    // A value may still be held by a document that changed and comes back
    // later: with one of those, the duplicates are tried again after it.
    if (stuck.length > 0 && stuck.length === refused.size) {
      const error = refused.get(stuck[0].snapshot)?.duplicate as Error;
      const why = await whyStuck(collection, replacements, stuck).catch(
        () => {},
      );
      if (why) error.message += `\n${why}`;
      throw error;
    }
    return replacements
      .map(({ snapshot }) => snapshot)
      .filter((snapshot) => refused.has(snapshot));
  }

  /** Each document by an upsert that refuses any other than the bare `_id` it
   *  starts from. Under the migration lock a bulk of inserts is a transaction,
   *  where one `_id` already held undoes the others. */
  async function insert(
    collection: Raw,
    documents: readonly Doc[],
  ): Promise<unknown[]> {
    const nothing = { $eq: ["$$ROOT", { _id: "$_id" }] };
    const sized = documents.map((document) => {
      const bytes = m.BSON.calculateObjectSize(document);
      const alone = needsReplaceOne(document) || bytes > GUARDED_BYTES_LIMIT;
      return { document, bytes, alone };
    });
    const bulks = inRuns(sized).flatMap(inBulks);
    return await runBulks(bulks, PARALLEL_BULKS, async (bulk) => {
      try {
        await collection.bulkWrite(
          bulk.map(({ document, alone }) =>
            alone
              ? { insertOne: { document } }
              : {
                  updateOne: {
                    filter: { _id: document._id } as Doc,
                    update: writtenIf(nothing, document),
                    upsert: true,
                  },
                },
          ),
          { ordered: false },
        );
        return [];
      } catch (error) {
        return refusalsOf(error).map(({ index, duplicate, onId }) => {
          if (duplicate && !onId) throw error;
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
                $expr: unchangedSince(snapshot, collated),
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
    const settleOne = async ({ id, bytes }: Snapshot) => {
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
    };
    // Each of them may take a unique value that another one is to give up.
    let left = stale;
    while (left.length > 0) {
      const blocked: { snapshot: Snapshot; error: unknown }[] = [];
      for (const snapshot of left) {
        try {
          await settleOne(snapshot);
        } catch (error) {
          if (!isDuplicateKeyError(error)) throw error;
          blocked.push({ snapshot, error });
        }
      }
      if (blocked.length === left.length) throw blocked[0].error;
      left = blocked.map(({ snapshot }) => snapshot);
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
        const { keyPattern } = (error ?? {}) as { keyPattern?: Doc };
        if (
          !isDuplicateKeyError(error) ||
          keyPattern === undefined ||
          "_id" in keyPattern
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
