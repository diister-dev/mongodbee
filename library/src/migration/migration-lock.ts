/**
 * The lease that keeps two runs from migrating one database at once.
 *
 * One document holds it: who, since when, until when. Every date in it is the
 * server's (`$$NOW`), so the machines' clocks never matter. The holder renews
 * it while it lives; a holder that dies stops renewing, and the lease runs out
 * by itself.
 *
 * A process can also freeze, lose the lease, then wake up in the middle of a
 * write. So the holder works on a `Db` that checks, before every command that
 * writes, that the lease is still its own; and every update and delete carries
 * the expiry it was sent under, which the server compares with its own clock
 * when it starts the command. Between that expiry and the moment another run
 * may take over, a grace period lets the commands already started finish.
 *
 * @module
 */

import { hostname } from "node:os";
import process from "node:process";
import * as m from "mongodb";
import type { Db } from "../mongodb.ts";
import { PRIMARY } from "../read-preference.ts";
import { createLogger } from "../utils/logger.ts";

const log = createLogger("migration-lock");

/** Holds the lease, next to the migration history. */
export const MIGRATION_LOCK_COLLECTION = "__dbee_migration_lock__";

const LOCK_ID = "migration";
const DEFAULT_WAIT_MS = 5 * 60_000;
const DEFAULT_LEASE_MS = 30_000;
const POLL_MS = 500;
const DUPLICATE_KEY = 11000;
const CONVERSION_FAILURE = 241;
const FENCED = "mongodbee-lease-over-";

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

type LockDocument = {
  _id: string;
  owner?: string;
  holder?: MigrationLockHolder;
  expiresAt?: Date;
};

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
        "If that process is dead, its lock frees itself within a minute: there is nothing to delete.",
    );
    this.name = "MigrationLockedError";
    this.holder = holder;
  }
}

/** This run no longer holds the lease: it stopped before its next write. */
export class MigrationLockLostError extends Error {
  constructor(database: string, holder?: MigrationLockHolder) {
    super(
      `This run lost the migration lock of database "${database}"${holder ? ` to ${describe(holder)}` : ""}: it was paused, or cut off from the server, for longer than its lease. ` +
        "It stopped before its next write. Check what the other run did, then run the command again.",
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

  constructor(db: Db, leaseMs: number) {
    this.#locks = db.collection<LockDocument>(MIGRATION_LOCK_COLLECTION, {
      readPreference: PRIMARY,
      writeConcern: { w: "majority" },
    });
    this.#leaseMs = leaseMs;
  }

  #hold(elapsed: () => number, { expiresAt }: LockDocument): void {
    this.#expiresAt = expiresAt ?? new Date(0);
    this.#remaining = () => this.#leaseMs - elapsed();
  }

  /** Takes the lease if nobody has it, and resolves to who has it now. */
  async tryAcquire(
    command: string,
  ): Promise<
    | { readonly held: true; readonly abandonedBy?: MigrationLockHolder }
    | { readonly held: false; readonly holder?: MigrationLockHolder }
  > {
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
    };
    const freeAt = { $add: ["$expiresAt", Math.ceil(this.#leaseMs / 3)] };
    let before: LockDocument | null;
    try {
      before = await this.#locks.findOneAndUpdate(
        { _id: LOCK_ID },
        [
          {
            $replaceWith: {
              $cond: [{ $gt: [freeAt, "$$NOW"] }, "$$ROOT", mine],
            },
          },
        ],
        { upsert: true, returnDocument: "before" },
      );
    } catch (error) {
      if ((error as { code?: unknown } | null)?.code === DUPLICATE_KEY) {
        return { held: false };
      }
      throw error;
    }
    const now = await this.#locks.findOne({ _id: LOCK_ID });
    if (now?.owner !== this.#owner) {
      return { held: false, holder: now?.holder };
    }
    this.#hold(elapsed, now);
    return { held: true, abandonedBy: before?.holder };
  }

  /** Extends the lease. Late is fine as long as nobody took it over. */
  renew(): Promise<void> {
    this.#renewal ??= this.#extend().finally(() => {
      this.#renewal = undefined;
    });
    return this.#renewal;
  }

  async #extend(): Promise<void> {
    const elapsed = stopwatch();
    const renewed = await this.#locks.findOneAndUpdate(
      { _id: LOCK_ID, owner: this.#owner },
      [{ $set: { expiresAt: { $add: ["$$NOW", this.#leaseMs] } } }],
      { returnDocument: "after" },
    );
    if (renewed) {
      this.#hold(elapsed, renewed);
      return;
    }
    const other = await this.#locks.findOne({ _id: LOCK_ID });
    this.#lost = new MigrationLockLostError(this.#locks.dbName, other?.holder);
    throw this.#lost;
  }

  /** Resolves once the lease has at least half its time left, to the expiry
   *  the next command goes under. */
  async ensure(): Promise<Date> {
    if (this.#lost) throw this.#lost;
    if (this.#closed) {
      throw new Error(
        `A write on "${this.#locks.dbName}" came after its run had released the migration lock: await every operation of the run`,
      );
    }
    while (this.#remaining() < this.#leaseMs / 2) await this.renew();
    return this.#expiresAt;
  }

  /** A write reached the server after its expiry: this run stops for good,
   *  even if nobody took the lease meanwhile. */
  outlived(): MigrationLockLostError {
    this.#lost ??= new MigrationLockLostError(this.#locks.dbName);
    return this.#lost;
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

  /** Frees the database, unless someone else has the lease by now. */
  async release(): Promise<void> {
    await this.#locks.updateOne(
      { _id: LOCK_ID, owner: this.#owner },
      {
        $unset: { owner: "", holder: "", expiresAt: "" },
      },
    );
  }
}

/** Refuses, with an error, a command the server starts after `expiresAt`. */
function sentBefore(expiresAt: Date): m.Document {
  return {
    $expr: {
      $cond: [
        { $lt: ["$$NOW", expiresAt] },
        true,
        // Read from the document, so that it is not computed beforehand.
        { $toInt: { $concat: [FENCED, { $type: "$_id" }] } },
      ],
    },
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

type Options = { upsert?: boolean } | undefined;

const fenced = (filter: unknown, expiresAt: Date, options: Options) =>
  // MongoDB takes no $expr in the filter of an upsert.
  options?.upsert ? filter : { $and: [filter ?? {}, sentBefore(expiresAt)] };

/** Where a write takes its options, for those whose first argument is a filter. */
const FILTERED_WRITES: Readonly<Record<string, number>> = {
  updateOne: 2,
  updateMany: 2,
  replaceOne: 2,
  findOneAndUpdate: 2,
  findOneAndReplace: 2,
  deleteOne: 1,
  deleteMany: 1,
  findOneAndDelete: 1,
};

const OTHER_WRITES: ReadonlySet<string> = new Set([
  "insertOne",
  "insertMany",
  "bulkWrite",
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

type BulkOperation = Record<string, { filter?: unknown } & Options>;

function fencedBulk(operations: unknown, expiresAt: Date): unknown {
  return (operations as BulkOperation[]).map((operation) =>
    Object.fromEntries(
      Object.entries(operation).map(([kind, body]) => [
        kind,
        "filter" in body
          ? { ...body, filter: fenced(body.filter, expiresAt, body) }
          : body,
      ]),
    ),
  );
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
  const write =
    (original: Method, prepare: (args: unknown[], until: Date) => unknown[]) =>
    (...args: unknown[]) =>
      lease.track(async () => {
        const until = await lease.ensure();
        try {
          return await original(...prepare(args, until));
        } catch (error) {
          throw isFenced(error) ? lease.outlived() : error;
        }
      });
  const asGiven = (args: unknown[]) => args;

  const lockedCollection = (collection: object) =>
    guarding(collection, (property, original) => {
      if (property === "bulkWrite") {
        return write(original, ([operations, ...rest], until) => [
          fencedBulk(operations, until),
          ...rest,
        ]);
      }
      if (OTHER_WRITES.has(property)) return write(original, asGiven);
      const options = FILTERED_WRITES[property];
      if (options === undefined) return undefined;
      return write(original, ([filter, ...rest], until) => [
        fenced(filter, until, rest[options - 1] as Options),
        ...rest,
      ]);
    });

  return guarding(db, (property, original) => {
    if (property === "collection") {
      return (...args: unknown[]) =>
        lockedCollection(original(...args) as object);
    }
    if (DATABASE_WRITES.has(property)) return write(original, asGiven);
    return undefined;
  });
}

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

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
 * @throws {MigrationLockLostError} when this run was paused past its lease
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
  while (true) {
    const outcome = await lease.tryAcquire(command);
    if (outcome.held) {
      if (outcome.abandonedBy) {
        log.warn(
          `${describe(outcome.abandonedBy)} stopped without releasing the migration lock of "${db.databaseName}". ` +
            "If it died while applying a migration, that migration may be half-applied, and it runs again from its first operation: check its data.",
        );
      }
      break;
    }
    const { holder } = outcome;
    if (holder) {
      if (waited() >= waitMs) {
        throw new MigrationLockedError(db.databaseName, holder, waitMs);
      }
      const seen = describe(holder);
      if (seen !== announced) {
        console.log(
          `Waiting for ${seen} to finish migrating "${db.databaseName}"...`,
        );
        announced = seen;
      }
    }
    await wait(Math.min(POLL_MS, Math.max(waitMs - waited(), 10)));
  }
  const heartbeat = setInterval(() => {
    lease.renew().catch((error) => {
      // The next write renews again, or stops the run.
      log.debug("the migration lock was not renewed:", error);
    });
  }, leaseMs / 3);
  try {
    return await work(lockedDatabase(db, lease));
  } finally {
    await lease.drain();
    clearInterval(heartbeat);
    await lease.release().catch((error) => {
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
