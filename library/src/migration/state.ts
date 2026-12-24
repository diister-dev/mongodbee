/**
 * The ledger: what ran on this database, one document per operation, appended
 * to `__dbee_migration__` and never rewritten into a state. The state of a
 * migration is read from its operations; the instances of a multi-model keep
 * the same kind of list in their own collection and share the same reading.
 *
 * @module
 */

import { type Collection, ObjectId } from "mongodb";
import type { Db } from "../mongodb.ts";
import { primaryCollection } from "../read-preference.ts";
import type { InFlightStep, MigrationStep } from "./steps.ts";
import { getCurrentVersion } from "./utils/package-info.ts";

export type MigrationOperationType = "applied" | "reverted" | "failed";

export type MigrationStatus = "pending" | MigrationOperationType;

export type MigrationOperation = {
  _id?: unknown;
  migrationId: string;
  migrationName: string;
  operation: MigrationOperationType;
  /** The server's clock, the one every writer shares. */
  executedAt: Date;
  /** Milliseconds */
  duration?: number;
  error?: string;
  status: "success" | "failure";
  /** Version of MongoDBee that executed this operation */
  mongodbeeVersion: string;

  /**
   * Set when the migration was declared already applied rather than executed
   * here, which is how an existing database is adopted into the chain.
   *
   * The status stays "applied" because the schema really is at that point, and
   * every consumer that asks "what is left to run" must agree. What differs is
   * the provenance, and folding it into the status would leave no way to tell
   * an operator that these operations were never actually run against this
   * database.
   */
  adopted?: boolean;

  steps?: MigrationStep[];

  inFlight?: InFlightStep;
};

/** Where a migration stands, read from its operations. */
export type MigrationStateRecord = {
  id: string;
  name: string;
  status: MigrationStatus;
  /** Last time it was applied */
  appliedAt?: Date;
  /** Last time it was reverted */
  revertedAt?: Date;
  /** Error of its last failure */
  error?: string;
  /** Duration of its last operation, in milliseconds */
  duration?: number;
};

export const MIGRATION_OPERATIONS_COLLECTION = "__dbee_migration__";

export function getMigrationOperationsCollection(
  db: Db,
): Collection<MigrationOperation> {
  return primaryCollection(db, MIGRATION_OPERATIONS_COLLECTION);
}

/** An operation of any ledger: the database's or an instance's. */
export interface BaseMigrationOperation {
  /** ID of the migration */
  id: string;
  operation: MigrationOperationType;
  status: "success" | "failure";
  appliedAt: Date;
}

/**
 * The state of a migration, from its operations oldest first: what the last
 * successful one did, "failed" when none succeeded, "pending" without any.
 *
 * @example
 * ```typescript
 * calculateMigrationStateFromHistory([
 *   { operation: "applied", status: "success", ... },
 *   { operation: "reverted", status: "success", ... },
 * ]); // "reverted"
 * ```
 */
export function calculateMigrationStateFromHistory(
  operations: readonly Pick<BaseMigrationOperation, "operation" | "status">[],
): MigrationStatus {
  const last = operations.findLast(({ status }) => status === "success");
  return last?.operation ?? (operations.length > 0 ? "failed" : "pending");
}

function groupById<T>(
  operations: readonly T[],
  idOf: (operation: T) => string,
): Map<string, T[]> {
  const byId = new Map<string, T[]>();
  for (const operation of operations) {
    const id = idOf(operation);
    const known = byId.get(id);
    if (known) known.push(operation);
    else byId.set(id, [operation]);
  }
  return byId;
}

/** The state of every migration `operations` name, with its last operation. */
export function groupOperationsByMigrationId<T extends BaseMigrationOperation>(
  operations: T[],
): Map<string, { status: MigrationStatus; lastOperation: T }> {
  return new Map(
    [...groupById(operations, ({ id }) => id)].map(([id, own]) => [
      id,
      {
        status: calculateMigrationStateFromHistory(own),
        lastOperation: own[own.length - 1],
      },
    ]),
  );
}

/** The migrations `operations` leave applied. */
export function getAppliedMigrationIdsFromHistory(
  operations: BaseMigrationOperation[],
): string[] {
  return [...groupOperationsByMigrationId(operations)]
    .filter(([, { status }]) => status === "applied")
    .map(([id]) => id);
}

/** Every operation recorded on the database, oldest first. */
export async function getAllOperations(db: Db): Promise<MigrationOperation[]> {
  return await getMigrationOperationsCollection(db)
    .find({})
    .sort({ executedAt: 1, _id: 1 })
    .toArray();
}

/** The operations of one migration, oldest first. */
export async function getMigrationHistory(
  db: Db,
  migrationId: string,
): Promise<MigrationOperation[]> {
  return await getMigrationOperationsCollection(db)
    .find({ migrationId })
    .sort({ executedAt: 1, _id: 1 })
    .toArray();
}

async function operationsByMigration(
  db: Db,
): Promise<[id: string, operations: MigrationOperation[]][]> {
  return [
    ...groupById(await getAllOperations(db), ({ migrationId }) => migrationId),
  ];
}

function stateOf(
  id: string,
  operations: readonly MigrationOperation[],
): MigrationStateRecord {
  const last = operations[operations.length - 1];
  const lastSuccessful = (type: MigrationOperationType) =>
    operations.findLast(
      ({ operation, status }) => operation === type && status === "success",
    );
  return {
    id,
    name: last.migrationName || id,
    status: calculateMigrationStateFromHistory(operations),
    appliedAt: lastSuccessful("applied")?.executedAt,
    revertedAt: lastSuccessful("reverted")?.executedAt,
    duration: last.duration,
    error: operations.findLast(({ operation }) => operation === "failed")
      ?.error,
  };
}

/** The state of every migration the ledger names, by date of application. */
export async function getAllMigrationStates(
  db: Db,
): Promise<MigrationStateRecord[]> {
  const dateOf = ({ appliedAt, revertedAt }: MigrationStateRecord) =>
    (appliedAt ?? revertedAt)?.getTime() ?? 0;
  return (await operationsByMigration(db))
    .map(([id, operations]) => stateOf(id, operations))
    .sort((a, b) => dateOf(a) - dateOf(b));
}

export async function getAppliedMigrationIds(db: Db): Promise<string[]> {
  return (await operationsByMigration(db))
    .filter(
      ([, operations]) =>
        calculateMigrationStateFromHistory(operations) === "applied",
    )
    .map(([id]) => id);
}

/** The migration a rollback would revert, or null when none is applied. */
export async function getLastAppliedMigration(
  db: Db,
): Promise<MigrationStateRecord | null> {
  // One `migrate` run applies several migrations within the same millisecond.
  // Their ids carry the chain order, and break the tie.
  const [last] = (await operationsByMigration(db))
    .map(([id, operations]) => ({
      state: stateOf(id, operations),
      executedAt: operations[operations.length - 1].executedAt.getTime(),
    }))
    .filter(({ state }) => state.status === "applied")
    .sort(
      (a, b) =>
        b.executedAt - a.executedAt || b.state.id.localeCompare(a.state.id),
    );
  return last?.state ?? null;
}

async function recordOperation(
  db: Db,
  operation: Pick<
    MigrationOperation,
    | "migrationId"
    | "migrationName"
    | "operation"
    | "duration"
    | "error"
    | "adopted"
  > & { steps?: readonly MigrationStep[] },
): Promise<void> {
  // The order of the fields is the stored one, the same in every version.
  const record = {
    migrationId: operation.migrationId,
    migrationName: operation.migrationName,
    operation: operation.operation,
    duration: operation.duration,
    error: operation.error,
    status: operation.error ? "failure" : "success",
    mongodbeeVersion: getCurrentVersion(),
    adopted: operation.adopted,
    steps: operation.steps,
  };
  const literals = Object.fromEntries(
    Object.entries(record)
      .filter(([, value]) => value !== undefined)
      .map(([field, value]) => [field, { $literal: value }]),
  );

  // executedAt orders the history that rollback reads, so it comes from the
  // one clock every writer shares, the server's, never the caller's machine.
  await getMigrationOperationsCollection(db).updateOne(
    { _id: new ObjectId() },
    [{ $set: { ...literals, executedAt: "$$NOW" } }],
    { upsert: true },
  );
}

export async function markMigrationAsApplied(
  db: Db,
  migrationId: string,
  migrationName: string,
  duration?: number,
  steps?: readonly MigrationStep[],
): Promise<void> {
  await recordOperation(db, {
    migrationId,
    migrationName,
    operation: "applied",
    duration,
    steps,
  });
}

/**
 * Records a migration as applied WITHOUT it having been executed here.
 *
 * The operation an existing database needs when it is brought under migration
 * control: its schema already sits at some point of the chain, and replaying
 * the chain from the start against it would fail or corrupt it.
 */
export async function markMigrationAsAdopted(
  db: Db,
  migrationId: string,
  migrationName: string,
): Promise<void> {
  await recordOperation(db, {
    migrationId,
    migrationName,
    operation: "applied",
    adopted: true,
  });
}

export async function markMigrationAsFailed(
  db: Db,
  migrationId: string,
  migrationName: string,
  error: string,
): Promise<void> {
  await recordOperation(db, {
    migrationId,
    migrationName,
    operation: "failed",
    error,
  });
}

/** `migrationName` defaults to the one of the migration's last operation. */
export async function markMigrationAsReverted(
  db: Db,
  migrationId: string,
  migrationName?: string,
  duration?: number,
): Promise<void> {
  await recordOperation(db, {
    migrationId,
    migrationName:
      migrationName ||
      (await getMigrationHistory(db, migrationId)).at(-1)?.migrationName ||
      migrationId,
    operation: "reverted",
    duration,
  });
}
