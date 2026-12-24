/**
 * The lease that keeps two runs from migrating one database at once.
 *
 * One document holds it: who, since when, until when, and which migration is
 * being applied. Every date in it is the server's (`$$NOW`), so the machines'
 * clocks never matter. The holder renews it while it lives; a holder that dies
 * stops renewing, and the lease runs out by itself.
 *
 * A process can also freeze, then wake up in the middle of a write. So the
 * holder works on a `Db` that checks, before every command that writes, that
 * the lease is still its own; and every update and delete carries the expiry
 * it was sent under, which the server compares with its own clock when it
 * starts the command. A command refused that way did nothing: if nobody took
 * the lease meanwhile, it is renewed and the command sent again. Between the
 * expiry and the moment another run may take over, a grace period lets the
 * commands already started finish.
 *
 * A transaction lands at its commit, which carries no expiry. It writes to the
 * lease's document too, so that it and a run taking over exclude each other;
 * so do the inserts and upserts, which have no place for an expiry. Only the
 * commands on collections and indexes have neither.
 *
 * @module
 */

import { hostname } from "node:os";
import process from "node:process";
import * as m from "mongodb";
import type { Db } from "../mongodb.ts";
import { PRIMARY } from "../read-preference.ts";
import { checkTransactionEnabled, getSessionContext } from "../session.ts";
import { createLogger } from "../utils/logger.ts";
import { getAppliedMigrationIds } from "./history.ts";
import { getMultiModelAppliedMigrationIds } from "./multicollection-registry.ts";

const log = createLogger("migration-lock");

/** Holds the lease, next to the migration history. */
export const MIGRATION_LOCK_COLLECTION = "__dbee_migration_lock__";

const LOCK_ID = "migration";
const DEFAULT_WAIT_MS = 5 * 60_000;
const DEFAULT_LEASE_MS = 30_000;
const POLL_MS = 500;
const DUPLICATE_KEY = 11000;
const MAX_TIME_MS_EXPIRED = 50;
const CONVERSION_FAILURE = 241;
const OPERATION_NOT_SUPPORTED_IN_TRANSACTION = 263;
const FENCED = "mongodbee-lease-over-";

/** A lock write is done once the primary has it. Waiting longer for the write
 *  concern would hang a replica set that has lost a member. */
const CONFIRMATION_MS = 5_000;

/** How long a holder keeps trying to renew against a server in trouble. */
const RENEWAL_BUDGET_MS = 120_000;

/** How many times one command may reach the server after its expiry. */
const MAX_LATE_SENDS = 20;

/** The most documents inserted in one transaction, which the server ends after
 *  60 s. */
const LARGEST_TRANSACTION = 10_000;

export interface MigrationLockOptions {
  /** How long to wait for another run to finish. Defaults to 5 minutes. */
  readonly waitMs?: number;
  /**
   * How long the lease lasts without being renewed. A run that dies frees the
   * database after this plus a third of it. Defaults to 30 seconds.
   */
  readonly leaseMs?: number;
}

/** Who holds the lease. */
export interface MigrationLockHolder {
  readonly command: string;
  readonly host: string;
  readonly pid: number;
  readonly since: Date;
}

/** The migration a run is in the middle of. */
export interface ApplyingMigration {
  readonly migration: string;
  readonly direction: "up" | "down";
  /** The multi-model instance being caught up, when only one is. */
  readonly instance?: string;
}

type ApplyingRecord = ApplyingMigration & {
  readonly run: string;
  readonly holder: MigrationLockHolder;
};

type LockDocument = {
  _id: string;
  owner?: string;
  holder?: MigrationLockHolder;
  expiresAt?: Date;
  /** What this run is in the middle of, and what earlier ones left so. */
  applying?: ApplyingRecord[];
  /** Changed by each transaction of the holder, so that it conflicts with a
   *  run that takes over. */
  transactions?: number;
};

type LockState = LockDocument & { readonly free: boolean };

function describe({ command, host, pid, since }: MigrationLockHolder): string {
  return `mongodbee ${command} (host ${host}, pid ${pid}, since ${since.toISOString()})`;
}

/** Another run held the lease for as long as this one agreed to wait. */
export class MigrationLockedError extends Error {
  readonly holder: MigrationLockHolder;

  constructor(database: string, holder: MigrationLockHolder, waitMs: number) {
    super(
      `Database "${database}" is being migrated by ${describe(holder)}. ` +
        `Waited ${Math.round(waitMs / 1000)} s; nothing was applied. ` +
        "Run the command again once it is done, or wait longer with --lock-timeout <seconds>. " +
        "If that process is dead, its lock frees itself within two minutes: there is nothing to delete.",
    );
    this.name = "MigrationLockedError";
    this.holder = holder;
  }
}

function describeInterrupted({
  migration,
  direction,
  instance,
  holder,
}: ApplyingRecord): string {
  const what = direction === "up" ? "applying" : "rolling back";
  return `${describe(holder)} stopped in the middle of ${what} ${migration}${instance ? ` on ${instance}` : ""}`;
}

/** What stops a second run at an operation that is done already. */
const UNDO_FIRST = {
  up: "give the collections it has renamed their old name back, and remove the _information and _migrations documents of those it has marked as a multi-model: a second run would stop there",
  down: "give the collections it has renamed back their new name again, and create those it has dropped, empty: a second run would stop there",
} as const;

/** What to do about `record`, whose run may only be frozen if `mayBeAlive`. */
function adviseInterrupted(
  { migration, direction, holder }: ApplyingRecord,
  mayBeAlive: boolean,
): string {
  return [
    mayBeAlive &&
      `First make sure that process ${holder.pid} on ${holder.host} is really gone: if it is only frozen, it can wake up and go on, and a document both runs transform is transformed twice.`,
    "Some of the operations, and some pages of a transform, may be done already: check the documents they write, and put back those a second run would damage.",
    `Also ${UNDO_FIRST[direction]}.`,
    direction === "up"
      ? `As long as ${migration} is pending, migrate starts it again from its first operation.`
      : `As long as ${migration} is applied, rollback undoes all of its operations again.`,
  ]
    .filter(Boolean)
    .join(" ");
}

/** The run this one was waiting for stopped in the middle of a migration. */
export class MigrationInterruptedError extends Error {
  readonly migration: string;

  constructor(database: string, record: ApplyingRecord, mayBeAlive: boolean) {
    const { migration, direction, holder } = record;
    const again = direction === "up" ? "transform" : "undo";
    super(
      [
        `Database "${database}": ${describeInterrupted(record)}. This run waited for its lock, then applied nothing: it would start ${migration} from its first operation, and ${again} a second time the documents already done. What to do:`,
        mayBeAlive &&
          `- make sure that process ${holder.pid} on ${holder.host} is really gone: one that is only frozen can wake up and go on;`,
        `- in any case, ${UNDO_FIRST[direction]};`,
        `- if running ${migration} twice over the same documents is safe, run the command again: the next run does not refuse, and starts it from its first operation;`,
        "- if it is not (a value multiplied, moved or appended), first put the documents it writes back as they were, from a backup or by hand, then run the command again.",
      ]
        .filter(Boolean)
        .join("\n"),
    );
    this.name = "MigrationInterruptedError";
    this.migration = record.migration;
  }
}

/** This run no longer holds the lease: it stopped before its next write. */
export class MigrationLockLostError extends Error {
  constructor(database: string, holder?: MigrationLockHolder) {
    super(
      `This run lost the migration lock of database "${database}"${holder ? ` to ${describe(holder)}` : ""}: it was paused, or cut off from the server, for longer than its lease. ` +
        "It stopped before its next write. Check what the other run did, then run the command again. " +
        "If this run was sending a command on a collection or an index as it was paused, that one may have landed late, and neither status nor migrate sees it: " +
        "an old validator refuses every insert, one left off refuses nothing, and an old unique index refuses values that are valid by now. Run mongodbee sync once: it puts validators and indexes back. " +
        "Nothing puts back a collection dropped or renamed late: check that those this migration drops or renames are as the other run left them.",
    );
    this.name = "MigrationLockLostError";
  }
}

/** Milliseconds that passed since it was created, a suspended machine
 *  included, whichever clock saw them. */
function stopwatch(): () => number {
  const wall = Date.now();
  const monotonic = performance.now();
  return () => Math.max(Date.now() - wall, performance.now() - monotonic);
}

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** `operation`, or `undefined` if it takes longer than `ms`. */
async function within<T>(
  operation: Promise<T>,
  ms: number,
): Promise<T | undefined> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      operation,
      new Promise<undefined>((resolve) => {
        timer = setTimeout(resolve, ms, undefined);
      }),
    ]);
  } finally {
    clearTimeout(timer);
    operation.catch(() => {});
  }
}

const APPLYING = { $ifNull: ["$applying", []] };

/** The records of `applying` for which `condition`, on `$$record`, holds. */
function keeping(condition: m.Document): m.Document {
  return { $filter: { input: APPLYING, as: "record", cond: condition } };
}

/** `list`, or no field at all when it is empty. */
function orRemoved(list: m.Document): m.Document {
  return { $cond: [{ $eq: [list, []] }, "$$REMOVE", list] };
}

class MigrationLease {
  readonly #locks: m.Collection<LockDocument>;
  readonly #owner = crypto.randomUUID();
  readonly #leaseMs: number;
  #expiresAt = new Date(0);
  #remaining: () => number = () => 0;
  #renewal: Promise<void> | undefined;
  #lost: MigrationLockLostError | undefined;
  #closed = false;
  readonly #writing = new Set<Promise<unknown>>();
  #turn: Promise<unknown> = Promise.resolve();

  constructor(db: Db, leaseMs: number) {
    // The deployment's own write concern: the lock is as durable as what the
    // migration writes, and never waits for a member that is down.
    this.#locks = db.collection<LockDocument>(MIGRATION_LOCK_COLLECTION, {
      readPreference: PRIMARY,
    });
    this.#leaseMs = leaseMs;
  }

  #hold(elapsed: () => number, { expiresAt }: LockDocument): void {
    this.#expiresAt = expiresAt ?? new Date(0);
    this.#remaining = () => this.#leaseMs - elapsed();
  }

  /** Writes to the lock, then reads what it holds: neither a write concern
   *  that is not met nor a lost answer says whether the write took place. */
  async #write(
    filter: m.Filter<LockDocument>,
    update: m.UpdateFilter<LockDocument> | m.Document[],
    upsert = false,
  ): Promise<LockState> {
    try {
      await within(
        // The server gives up first: a write left waiting for a transaction
        // that holds the lock would land after we have looked.
        this.#locks.updateOne(filter, update, {
          upsert,
          maxTimeMS: CONFIRMATION_MS / 2,
        }),
        CONFIRMATION_MS,
      );
    } catch (error) {
      const { code } = error as { code?: unknown };
      if (
        code !== DUPLICATE_KEY &&
        code !== MAX_TIME_MS_EXPIRED &&
        !(error instanceof m.MongoWriteConcernError)
      ) {
        throw error;
      }
    }
    return await this.read();
  }

  /** `free`: nobody has it, or its holder's lease and grace are over. */
  get #isFree(): m.Document {
    const freeAt = { $add: ["$expiresAt", Math.ceil(this.#leaseMs / 3)] };
    return { $not: [{ $gt: [freeAt, "$$NOW"] }] };
  }

  async read(): Promise<LockState> {
    const found = await within(
      this.#locks
        .find({ _id: LOCK_ID })
        .project<LockState>({
          owner: 1,
          holder: 1,
          expiresAt: 1,
          applying: 1,
          free: this.#isFree,
        })
        .toArray(),
      CONFIRMATION_MS,
    );
    if (found === undefined) {
      throw new Error(
        `The server did not say within ${CONFIRMATION_MS / 1000} s who holds the migration lock of "${this.#locks.dbName}"`,
      );
    }
    return found[0] ?? { _id: LOCK_ID, free: true };
  }

  /** Takes the lease if it is still free, with the same interrupted migration
   *  as in `seen`. */
  async acquire(command: string, seen: LockState): Promise<boolean> {
    const elapsed = stopwatch();
    const mine = {
      _id: LOCK_ID,
      owner: this.#owner,
      holder: {
        command: { $literal: command },
        host: { $literal: hostname() },
        pid: { $literal: process.pid },
        since: "$$NOW",
      },
      expiresAt: { $add: ["$$NOW", this.#leaseMs] },
      applying: { $ifNull: ["$applying", "$$REMOVE"] },
    };
    const unchanged = {
      $eq: [
        { $ifNull: ["$applying", null] },
        { $literal: seen.applying ?? null },
      ],
    };
    const now = await this.#write(
      { _id: LOCK_ID },
      [
        {
          $replaceWith: {
            $cond: [{ $and: [this.#isFree, unchanged] }, mine, "$$ROOT"],
          },
        },
      ],
      true,
    );
    if (now.owner !== this.#owner) return false;
    this.#hold(elapsed, now);
    return true;
  }

  /** Extends the lease. Late is fine as long as nobody took it over. */
  renew(): Promise<void> {
    this.#renewal ??= this.#extend([
      { $set: { expiresAt: { $add: ["$$NOW", this.#leaseMs] } } },
    ]).finally(() => {
      this.#renewal = undefined;
    });
    return this.#renewal;
  }

  async #extend(update: m.Document[]): Promise<void> {
    const elapsed = stopwatch();
    const now = await this.#write({ _id: LOCK_ID, owner: this.#owner }, update);
    if (now.owner === this.#owner) {
      // The write may still be on its way: only what is read is relied on.
      if (now.expiresAt?.getTime() !== this.#expiresAt.getTime()) {
        this.#hold(elapsed, now);
      }
      return;
    }
    this.#lost = new MigrationLockLostError(this.#locks.dbName, now.holder);
    throw this.#lost;
  }

  /** Says which migration this run is in the middle of, until another one
   *  replaces it or the run ends well. */
  async applying(migration: ApplyingMigration): Promise<void> {
    await this.ensure();
    const elapsed = stopwatch();
    const record = { ...migration, run: this.#owner };
    // What this run marked before is done by now. What others left is kept: a
    // catch-up, or a migration before it, must not hide it.
    const others = keeping({
      $and: [
        { $ne: ["$$record.run", this.#owner] },
        {
          $or: [
            { $ne: ["$$record.migration", { $literal: migration.migration }] },
            {
              $ne: [
                { $ifNull: ["$$record.instance", null] },
                { $literal: migration.instance ?? null },
              ],
            },
          ],
        },
      ],
    });
    const mine = {
      $mergeObjects: [{ $literal: record }, { holder: "$holder" }],
    };
    const { owner, applying, holder } = await this.#write(
      { _id: LOCK_ID, owner: this.#owner },
      [{ $set: { applying: { $concatArrays: [others, [mine]] } } }],
    );
    if (owner !== this.#owner) {
      this.#lost = new MigrationLockLostError(this.#locks.dbName, holder);
      throw this.#lost;
    }
    if (
      !applying?.some(
        ({ run, migration: marked }) =>
          run === this.#owner && marked === migration.migration,
      )
    ) {
      throw new Error(
        `The server did not record in ${Math.round(elapsed() / 1000)} s that ${migration.migration} is being applied; nothing of it was`,
      );
    }
  }

  /** Forgets the interrupted migrations that `stillMatters` says no to. */
  async forget(
    stillMatters: (migration: ApplyingMigration) => boolean,
  ): Promise<void> {
    const { applying = [] } = await this.read();
    const over = applying.filter((record) => !stillMatters(record));
    if (over.length === 0) return;
    await this.ensure();
    await this.#write({ _id: LOCK_ID, owner: this.#owner }, [
      {
        $set: {
          applying: orRemoved(
            keeping({ $not: [{ $in: ["$$record", { $literal: over }] }] }),
          ),
        },
      },
    ]);
  }

  /** Resolves once the lease has at least half its time left, to the expiry
   *  the next command goes under. */
  async ensure(): Promise<Date> {
    return await this.#keep(false);
  }

  /** The same, asking the server whatever time is left: for a command that
   *  destroys what another run may have made. */
  async confirm(): Promise<void> {
    await this.#keep(true);
  }

  async #keep(ask: boolean): Promise<Date> {
    let asked = !ask;
    if (this.#closed) {
      throw new Error(
        `A write on "${this.#locks.dbName}" came after its run had released the migration lock: await every operation of the run`,
      );
    }
    const tried = stopwatch();
    while (true) {
      if (this.#lost) throw this.#lost;
      if (asked && this.#remaining() >= this.#leaseMs / 2) {
        return this.#expiresAt;
      }
      try {
        // One already under way may have read the lock a while ago.
        if (!asked) await this.#renewal?.catch(() => {});
        await this.renew();
        asked = true;
      } catch (error) {
        if (this.#lost || tried() > RENEWAL_BUDGET_MS) throw error;
        log.debug("the migration lock was not renewed:", error);
        await wait(POLL_MS);
      }
    }
  }

  /**
   * Writes to the lock in the transaction of `session`. Until that one ends,
   * nobody else can write there: another run takes the lease either before,
   * which this write finds out, or after the commit. The expiry cannot do it:
   * the server compares it when a statement starts, and a commit is not one.
   */
  async holdIn(session: m.ClientSession): Promise<void> {
    if (this.#closed || this.#lost) await this.ensure();
    const { matchedCount } = await this.#locks.updateOne(
      { _id: LOCK_ID, owner: this.#owner },
      { $inc: { transactions: 1 } },
      { session },
    );
    if (matchedCount > 0) return;
    const { holder } = await this.read();
    this.#lost = new MigrationLockLostError(this.#locks.dbName, holder);
    throw this.#lost;
  }

  /** Runs `transaction` after those given before it: of two open at once, one
   *  would be refused the lock and start again. */
  inTurn<T>(transaction: () => Promise<T>): Promise<T> {
    const turn = this.#turn.then(transaction);
    this.#turn = turn.catch(() => {});
    return turn;
  }

  /** Counts `write` among those the release waits for. */
  async track<T>(write: () => Promise<T>): Promise<T> {
    const running = write();
    this.#writing.add(running);
    try {
      return await running;
    } finally {
      this.#writing.delete(running);
    }
  }

  /** Lets no further write in and waits for the others: when one of several
   *  parallel writes fails, the run ends while the rest are still running. */
  async drain(): Promise<void> {
    this.#closed = true;
    await Promise.allSettled(this.#writing);
  }

  /** Frees the database, unless someone else has the lease by now. A run that
   *  fails leaves behind the migration it was in the middle of. */
  async release(succeeded: boolean): Promise<void> {
    const left = succeeded
      ? keeping({ $ne: ["$$record.run", this.#owner] })
      : APPLYING;
    await within(
      this.#locks.updateOne({ _id: LOCK_ID, owner: this.#owner }, [
        { $replaceWith: { _id: LOCK_ID, applying: orRemoved(left) } },
      ]),
      CONFIRMATION_MS,
    );
  }
}

/** `value`, or an error in a command the server starts after `expiresAt`. */
function ifSentBefore(expiresAt: Date, value: unknown): m.Document {
  return {
    $cond: [
      { $lt: ["$$NOW", expiresAt] },
      value,
      // Read from the document, so that it is not computed beforehand.
      { $toInt: { $concat: [FENCED, { $type: "$_id" }] } },
    ],
  };
}

function isFenced(error: unknown): boolean {
  if (error instanceof m.MongoBulkWriteError) {
    const errors = [error.writeErrors].flat();
    return errors.some(({ errmsg }) => errmsg?.includes(FENCED));
  }
  const { code, message } = (error ?? {}) as {
    code?: unknown;
    message?: unknown;
  };
  return (
    code === CONVERSION_FAILURE &&
    typeof message === "string" &&
    message.includes(FENCED)
  );
}

/** Whether the server applied nothing of what `error` reports: a bulk the
 *  driver sent as several commands may have got through in part. */
function appliedNothing(error: unknown): boolean {
  return (
    !(error instanceof m.MongoBulkWriteError) ||
    error.insertedCount +
      error.matchedCount +
      error.deletedCount +
      error.upsertedCount ===
      0
  );
}

/** Where a write to documents takes its options. */
const DOCUMENT_WRITES: Readonly<Record<string, number>> = {
  insertOne: 1,
  insertMany: 1,
  bulkWrite: 1,
  updateOne: 2,
  updateMany: 2,
  replaceOne: 2,
  findOneAndUpdate: 2,
  findOneAndReplace: 2,
  deleteOne: 1,
  deleteMany: 1,
  findOneAndDelete: 1,
};

const SCHEMA_WRITES: ReadonlySet<string> = new Set([
  "drop",
  "rename",
  "createIndex",
  "createIndexes",
  "dropIndex",
  "dropIndexes",
]);

const DATABASE_WRITES: ReadonlySet<string> = new Set([
  "command",
  "createCollection",
  "createIndex",
  "dropCollection",
  "dropDatabase",
  "renameCollection",
]);

type Statement = { filter?: unknown; update?: unknown; upsert?: boolean };
type BulkOperation = Record<string, Statement>;

/** Whether `statement` can carry the expiry. An insert has nowhere to put it,
 *  and MongoDB takes no $expr in the filter of an upsert. */
function takesExpiry(statement: Statement): boolean {
  return (
    Array.isArray(statement.update) ||
    ("filter" in statement && !statement.upsert)
  );
}

function fencedStatement(statement: Statement, expiresAt: Date): Statement {
  if (!takesExpiry(statement)) return statement;
  // A pipeline can check by itself, which leaves the filter to the `_id`
  // index alone: under a condition of ours, each statement is planned.
  if (Array.isArray(statement.update)) {
    const check = { $replaceWith: ifSentBefore(expiresAt, "$$ROOT") };
    return { ...statement, update: [check, ...statement.update] };
  }
  const inTime = { $expr: ifSentBefore(expiresAt, true) };
  return { ...statement, filter: { $and: [statement.filter ?? {}, inTime] } };
}

interface DocumentWrite {
  /** How many documents it may write one by one. */
  readonly statements: number;
  readonly takesExpiry: boolean;
  /** Its arguments, carrying the expiry where they can. */
  readonly fenced: (expiresAt: Date) => unknown[];
}

function documentWrite(method: string, args: unknown[]): DocumentWrite {
  const [first, ...rest] = args;
  if (method === "insertOne" || method === "insertMany") {
    const statements = Array.isArray(first) ? first.length : 1;
    return { statements, takesExpiry: false, fenced: () => args };
  }
  if (method === "bulkWrite") {
    const operations = first as BulkOperation[];
    return {
      statements: operations.length,
      takesExpiry: operations.flatMap(Object.values).every(takesExpiry),
      fenced: (expiresAt) => [
        operations.map((operation) =>
          Object.fromEntries(
            Object.entries(operation).map(([kind, statement]) => [
              kind,
              fencedStatement(statement, expiresAt),
            ]),
          ),
        ),
        ...rest,
      ],
    };
  }
  const position = DOCUMENT_WRITES[method];
  const { upsert } = (args[position] ?? {}) as { upsert?: boolean };
  const statement: Statement = { filter: first, upsert };
  if (position === 2) statement.update = args[1];
  return {
    statements: 1,
    takesExpiry: takesExpiry(statement),
    fenced: (expiresAt) => {
      const { filter, update } = fencedStatement(statement, expiresAt);
      return position === 2
        ? [filter, update, ...args.slice(2)]
        : [filter, ...rest];
    },
  };
}

type Method = (...args: unknown[]) => unknown;

/** `target` with its methods bound to it, and those `guard` picks replaced. */
function guarding<T extends object>(
  target: T,
  guard: (property: string, original: Method) => unknown,
): T {
  return new Proxy(target, {
    get(object, property) {
      const value = Reflect.get(object, property, object);
      if (typeof property !== "string") return value;
      const original: Method =
        typeof value === "function" ? value.bind(object) : () => value;
      return (
        guard(property, original) ??
        (typeof value === "function" ? original : value)
      );
    },
  });
}

/** `db`, whose writes stop as soon as `lease` is lost. */
function lockedDatabase(db: Db, lease: MigrationLease): Db {
  const sendFenced = async (
    original: Method,
    fenced: DocumentWrite["fenced"],
  ) => {
    for (let sent = 1; ; sent++) {
      const until = await lease.ensure();
      try {
        return await original(...fenced(until));
      } catch (error) {
        if (!isFenced(error)) throw error;
        if (!appliedNothing(error) || sent === MAX_LATE_SENDS) {
          throw new Error(
            `A write reached the server after the lease it was sent under, ${sent} time(s) in a row: the connection is too slow for it`,
            { cause: error },
          );
        }
        await lease.renew();
      }
    }
  };

  /** Sends what carries no expiry in a transaction that holds the lock. */
  const sendHolding = async (
    collection: m.Collection,
    original: Method,
    args: unknown[],
    position: number,
  ) => {
    const { writeConcern = collection.writeConcern, ...options } = (args[
      position
    ] ?? {}) as m.InsertOneOptions;
    await lease.ensure();
    return await lease.inTurn(() =>
      db.client.withSession((session) =>
        session.withTransaction(
          async () => {
            await lease.holdIn(session);
            return await original(
              ...args.slice(0, position),
              ...Array(Math.max(position - args.length, 0)).fill(undefined),
              { ...options, session },
            );
          },
          {
            readPreference: PRIMARY,
            readConcern: { level: "local" },
            writeConcern,
          },
        ),
      ),
    );
  };

  const writeDocuments =
    (collection: m.Collection, method: string, original: Method) =>
    (...args: unknown[]) =>
      lease.track(async () => {
        const position = DOCUMENT_WRITES[method];
        const { session } = (args[position] ?? {}) as { session?: unknown };
        if (session instanceof m.ClientSession && session.inTransaction()) {
          await lease.holdIn(session);
          return await original(...args);
        }
        const write = documentWrite(method, args);
        // Made from within a transaction it is no part of, which holds the
        // lock: one of its own would wait for that one, which waits for it.
        const { getSession } = getSessionContext(db.client);
        const enclosed = getSession()?.inTransaction() === true;
        if (
          !write.takesExpiry &&
          !enclosed &&
          write.statements <= LARGEST_TRANSACTION &&
          (await checkTransactionEnabled(db.client, db))
        ) {
          try {
            return await sendHolding(collection, original, args, position);
          } catch (error) {
            const { code } = (error ?? {}) as { code?: unknown };
            if (code !== OPERATION_NOT_SUPPORTED_IN_TRANSACTION) throw error;
          }
        }
        return await sendFenced(original, write.fenced);
      });

  const writeSchema =
    (method: string, original: Method) =>
    (...args: unknown[]) =>
      lease.track(async () => {
        await (/^(drop|rename)/.test(method)
          ? lease.confirm()
          : lease.ensure());
        return await original(...args);
      });

  const lockedCollection = (collection: m.Collection) =>
    guarding(collection, (property, original) => {
      if (SCHEMA_WRITES.has(property)) return writeSchema(property, original);
      return Object.hasOwn(DOCUMENT_WRITES, property)
        ? writeDocuments(collection, property, original)
        : undefined;
    });

  return guarding(db, (property, original) => {
    if (property === "collection") {
      return (...args: unknown[]) =>
        lockedCollection(original(...args) as m.Collection);
    }
    return DATABASE_WRITES.has(property)
      ? writeSchema(property, original)
      : undefined;
  });
}

const leases = new WeakMap<object, MigrationLease>();

/** Tells the runs waiting for this one what it is in the middle of. Does
 *  nothing on a `Db` that {@link withMigrationLock} did not hand out. */
export async function recordApplying(
  db: Db,
  migration: ApplyingMigration,
): Promise<void> {
  await leases.get(db)?.applying(migration);
}

/** Forgets, of the migrations earlier runs were interrupted in, those that
 *  `stillMatters` says no to. Only the caller knows the chain. */
export async function forgetInterrupted(
  db: Db,
  stillMatters: (migration: ApplyingMigration) => boolean,
): Promise<void> {
  await leases.get(db)?.forget(stillMatters);
}

/** For work that holds the event loop between two writes: renews the lock of a
 *  `Db` that {@link withMigrationLock} handed out once half of its lease is
 *  gone, and waits for it. A timer alone gets no turn to do it. */
export async function keepMigrationLock(db: Db): Promise<void> {
  await leases.get(db)?.ensure();
}

/** Runs `transaction` once the others of this run are over: they all write to
 *  the lock, and side by side they would refuse each other. */
export function inLockTurn<T>(
  db: Db,
  transaction: () => Promise<T>,
): Promise<T> {
  const lease = leases.get(db);
  return lease ? lease.inTurn(transaction) : transaction();
}

/** Whether the history says that the run which left `applying` did not finish
 *  it: it stopped before recording it. */
async function isUnfinished(
  db: Db,
  { migration, direction, instance }: ApplyingRecord,
): Promise<boolean> {
  const applied = instance
    ? await getMultiModelAppliedMigrationIds(db, instance)
    : await getAppliedMigrationIds(db);
  return applied.includes(migration) !== (direction === "up");
}

/**
 * Runs `work` as the only run migrating `db`, and resolves to its result.
 *
 * `work` must read the migration history itself, and do everything through the
 * `Db` it is given: that one stops writing when the lease is lost.
 *
 * @example
 * ```typescript
 * await withMigrationLock(db, "deploy", async (locked) => {
 *   if (await alreadyApplied(locked, migration.id)) return;
 *   await createMongodbApplier(locked, migration).applyMigration(operations, "up");
 * });
 * ```
 *
 * @throws {MigrationLockedError} when another run still holds it after `waitMs`
 * @throws {MigrationInterruptedError} when the run it waited for stopped in the
 *   middle of a migration
 * @throws {MigrationLockLostError} when another run took over while this one was
 *   paused
 */
export async function withMigrationLock<T>(
  db: Db,
  command: string,
  work: (db: Db) => Promise<T>,
  options: MigrationLockOptions = {},
): Promise<T> {
  const { waitMs = DEFAULT_WAIT_MS, leaseMs = DEFAULT_LEASE_MS } = options;
  const lease = new MigrationLease(db, leaseMs);
  const waited = stopwatch();
  let announced: string | undefined;
  /** The runs whose interruption is not news to this one: they left it before
   *  it began to wait, and it did not wait for them. */
  let earlier: ReadonlySet<string> | undefined;
  while (true) {
    const state = await lease.read();
    const { holder, applying = [] } = state;
    earlier ??= new Set(
      applying.map(({ run }) => run).filter((run) => run !== state.owner),
    );
    if (state.free) {
      const interrupted: ApplyingRecord[] = [];
      for (const record of applying) {
        if (await isUnfinished(db, record)) interrupted.push(record);
      }
      const during = interrupted.find(({ run }) => !earlier?.has(run));
      if (during && announced) {
        throw new MigrationInterruptedError(
          db.databaseName,
          during,
          state.owner === during.run,
        );
      }
      if (await lease.acquire(command, state)) {
        for (const record of interrupted) {
          log.warn(
            `Database "${db.databaseName}": ${describeInterrupted(record)}. ${adviseInterrupted(record, state.owner === record.run)}`,
          );
        }
        if (holder && !interrupted.some(({ run }) => run === state.owner)) {
          log.warn(
            `${describe(holder)} stopped without releasing the migration lock of "${db.databaseName}"`,
          );
        }
        break;
      }
    } else if (holder) {
      if (waited() >= waitMs) {
        throw new MigrationLockedError(db.databaseName, holder, waitMs);
      }
      const seen = describe(holder);
      if (seen !== announced) {
        console.log(
          `Waiting for ${seen} to finish migrating "${db.databaseName}", for ${Math.round(waitMs / 1000)} s at most. If it is dead, its lock frees itself within ${Math.ceil((leaseMs * 4) / 3000)} s...`,
        );
        announced = seen;
      }
    }
    if (waited() >= waitMs + CONFIRMATION_MS * 2) {
      // Its lease is over, but a transaction it left open still holds the lock.
      if (holder) {
        throw new MigrationLockedError(db.databaseName, holder, waited());
      }
      throw new Error(
        `The server did not grant the migration lock of "${db.databaseName}" within ${Math.round(waited() / 1000)} s, and names no holder: check that its primary accepts writes`,
      );
    }
    await wait(Math.min(POLL_MS, Math.max(waitMs - waited(), 10)));
  }
  const heartbeat = setInterval(() => {
    lease.renew().catch((error) => {
      // The next write renews again, or stops the run.
      log.debug("the migration lock was not renewed:", error);
    });
  }, leaseMs / 3);
  const locked = lockedDatabase(db, lease);
  leases.set(locked, lease);
  let succeeded = false;
  try {
    const result = await work(locked);
    succeeded = true;
    return result;
  } finally {
    await lease.drain();
    clearInterval(heartbeat);
    await lease.release(succeeded).catch((error) => {
      log.warn("the migration lock was not released, it will expire:", error);
    });
  }
}

const SECONDS = 1000;

/** `--lock-timeout`, in seconds, over what a programmatic caller passed. */
export function migrationLockOptions(options: {
  readonly lock?: MigrationLockOptions;
}): MigrationLockOptions {
  const raw = (options as Record<string, unknown>)["lock-timeout"];
  if (raw === undefined) return options.lock ?? {};
  const seconds = Number(raw);
  if (raw === "" || !Number.isFinite(seconds) || seconds < 0) {
    throw new Error(
      `--lock-timeout takes a number of seconds, got "${String(raw)}"`,
    );
  }
  return { ...options.lock, waitMs: seconds * SECONDS };
}
