/**
 * @fileoverview Migration history tracking system (Event Sourcing)
 *
 * This module implements an event sourcing approach for tracking migration operations.
 * Instead of updating a single state record, we append operation records to get a complete
 * audit trail of all migration operations.
 *
 * @module
 */

import { type Collection, ObjectId } from "mongodb";
import type { Db } from "../mongodb.ts";
import { getCurrentVersion } from "./utils/package-info.ts";
import { calculateMigrationStateFromHistory } from "./migration-history.ts";
import { primaryCollection } from "../read-preference.ts";
import type { InFlightStep, MigrationStep } from "./steps.ts";

/**
 * Type of migration operation
 */
export type MigrationOperationType = "applied" | "reverted" | "failed";

/**
 * Status of operation execution
 */
export type OperationStatus = "success" | "failure";

/**
 * Record of a migration operation (event sourcing)
 */
export type MigrationOperation = {
  /** Unique ID for this operation record */
  _id?: unknown;

  /** ID of the migration */
  migrationId: string;

  /** Name of the migration */
  migrationName: string;

  /** Type of operation performed */
  operation: MigrationOperationType;

  /** When the operation was executed */
  executedAt: Date;

  /** Duration of operation in milliseconds */
  duration?: number;

  /** Error message if operation failed */
  error?: string;

  /** Status of the operation */
  status: OperationStatus;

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

/**
 * Name of the collection used to track migration operations
 */
export const MIGRATION_OPERATIONS_COLLECTION = "__dbee_migration__";

/**
 * Gets the migration operations collection
 */
export function getMigrationOperationsCollection(
  db: Db,
): Collection<MigrationOperation> {
  return primaryCollection(db, MIGRATION_OPERATIONS_COLLECTION);
}

/**
 * Records a migration operation in the history
 *
 * @param db - Database instance
 * @param migrationId - ID of the migration
 * @param migrationName - Name of the migration
 * @param operation - Type of operation (applied, reverted, failed)
 * @param duration - Duration in milliseconds
 * @param error - Error message if operation failed
 * @param options - Extra provenance carried by the record
 */
export async function recordOperation(
  db: Db,
  migrationId: string,
  migrationName: string,
  operation: MigrationOperationType,
  duration?: number,
  error?: string,
  options?: { adopted?: boolean; steps?: readonly MigrationStep[] },
): Promise<void> {
  const collection = getMigrationOperationsCollection(db);
  const mongodbeeVersion = getCurrentVersion();

  const record: Omit<MigrationOperation, "executedAt"> = {
    migrationId,
    migrationName,
    operation,
    duration,
    error,
    status: error ? "failure" : "success",
    mongodbeeVersion,
    ...(options?.adopted ? { adopted: true } : {}),
    ...(options?.steps ? { steps: [...options.steps] } : {}),
  };
  const literals = Object.fromEntries(
    Object.entries(record)
      .filter(([, value]) => value !== undefined)
      .map(([field, value]) => [field, { $literal: value }]),
  );

  // executedAt orders the history that rollback reads, so it comes from the
  // one clock every writer shares, the server's, never the caller's machine.
  await collection.updateOne(
    { _id: new ObjectId() },
    [{ $set: { ...literals, executedAt: "$$NOW" } }],
    { upsert: true },
  );
}

/**
 * Gets the complete history of operations for a specific migration
 *
 * @param db - Database instance
 * @param migrationId - ID of the migration
 * @returns Array of operations ordered by execution time
 */
export async function getMigrationHistory(
  db: Db,
  migrationId: string,
): Promise<MigrationOperation[]> {
  const collection = getMigrationOperationsCollection(db);

  return await collection
    .find({ migrationId })
    .sort({ executedAt: 1, _id: 1 })
    .toArray();
}

/**
 * Gets the last operation for a specific migration
 *
 * @param db - Database instance
 * @param migrationId - ID of the migration
 * @returns The last operation or null if none exists
 */
export async function getLastOperation(
  db: Db,
  migrationId: string,
): Promise<MigrationOperation | null> {
  const collection = getMigrationOperationsCollection(db);

  const results = await collection
    .find({ migrationId })
    .sort({ executedAt: -1, _id: -1 })
    .limit(1)
    .toArray();

  return results[0] ?? null;
}

/**
 * Gets the complete history of all migration operations
 *
 * @param db - Database instance
 * @returns Array of all operations ordered by execution time
 */
export async function getAllOperations(db: Db): Promise<MigrationOperation[]> {
  const collection = getMigrationOperationsCollection(db);

  return await collection.find({}).sort({ executedAt: 1, _id: 1 }).toArray();
}

/**
 * Calculates the current state of a migration from its history
 *
 * Uses the generic event sourcing logic from migration-history.ts
 *
 * @param operations - Array of operations for a migration
 * @returns Current status ('pending', 'applied', 'failed', 'reverted')
 */
export function calculateMigrationState(
  operations: MigrationOperation[],
): "pending" | "applied" | "failed" | "reverted" {
  // Map MigrationOperation to BaseMigrationOperation format
  const baseOps = operations.map((op) => ({
    id: op.migrationId,
    operation: op.operation,
    status: op.status,
    appliedAt: op.executedAt,
  }));

  return calculateMigrationStateFromHistory(baseOps);
}

/**
 * Gets the current state of all migrations
 *
 * @param db - Database instance
 * @returns Map of migration ID to current state
 */
export async function getCurrentState(db: Db): Promise<
  Map<
    string,
    {
      status: "pending" | "applied" | "failed" | "reverted";
      lastOperation?: MigrationOperation;
    }
  >
> {
  const allOperations = await getAllOperations(db);

  // Group operations by migration ID
  const byMigration = new Map<string, MigrationOperation[]>();

  for (const op of allOperations) {
    const existing = byMigration.get(op.migrationId) || [];
    existing.push(op);
    byMigration.set(op.migrationId, existing);
  }

  // Calculate state for each migration
  const states = new Map();

  for (const [migrationId, operations] of byMigration.entries()) {
    const status = calculateMigrationState(operations);
    const lastOp = operations[operations.length - 1];

    states.set(migrationId, {
      status,
      lastOperation: lastOp,
    });
  }

  return states;
}

/**
 * Gets IDs of migrations that are currently applied
 *
 * @param db - Database instance
 * @returns Array of migration IDs that are in 'applied' state
 */
export async function getAppliedMigrationIds(db: Db): Promise<string[]> {
  const states = await getCurrentState(db);
  const applied: string[] = [];

  for (const [migrationId, state] of states.entries()) {
    if (state.status === "applied") {
      applied.push(migrationId);
    }
  }

  return applied;
}

/**
 * Gets the last successfully applied migration
 *
 * @param db - Database instance
 * @returns The last applied migration operation or null
 */
export async function getLastAppliedMigration(
  db: Db,
): Promise<MigrationOperation | null> {
  const currentState = await getCurrentState(db);

  // Find all migrations that are currently applied
  const appliedMigrations: MigrationOperation[] = [];

  for (const [_migrationId, state] of currentState.entries()) {
    if (state.status === "applied" && state.lastOperation) {
      appliedMigrations.push(state.lastOperation);
    }
  }

  // Sort by execution time and return the most recent
  if (appliedMigrations.length === 0) {
    return null;
  }

  // Newest execution first. One `migrate` run applies several migrations
  // within the same millisecond, and a tie on executedAt used to leave them
  // in Map order — so rollback could revert the earlier one. Their ids carry
  // the chain order, and break the tie.
  appliedMigrations.sort(
    (a, b) =>
      b.executedAt.getTime() - a.executedAt.getTime() ||
      b.migrationId.localeCompare(a.migrationId),
  );
  return appliedMigrations[0];
}

/**
 * Clears all migration operations (dangerous, use with caution)
 *
 * @param db - Database instance
 */
export async function clearAllOperations(db: Db): Promise<void> {
  const collection = getMigrationOperationsCollection(db);
  await collection.deleteMany({});
}
