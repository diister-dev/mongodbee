/**
 * Rollback command for MongoDBee Migration CLI
 *
 * Rolls back the last applied migration
 *
 * @module
 */

import process from "node:process";
import { blue, bold, dim, green, red, yellow } from "../../../utils/colors.ts";
import type { MongoClient } from "../../../mongodb.ts";
import { createMigrationClient } from "../utils/client.ts";
import * as path from "node:path";

import { loadConfig } from "../../config/loader.ts";
import { buildMigrationChain, loadAllMigrations } from "../../discovery.ts";
import {
  getLastAppliedMigration,
  markMigrationAsReverted,
} from "../../state.ts";
import { createMongodbApplier } from "../../appliers/mongodb.ts";
import { createProgressReporter } from "../utils/progress.ts";
import {
  getIrreversibleOperations,
  getLossyOperations,
  migrationBuilder,
} from "../../builder.ts";
import { confirm } from "../utils/confirm.ts";
import { repairSuspendedValidators } from "../utils/validator-repair.ts";
import { ensureMigrationPrivileges } from "../utils/privileges.ts";
import {
  acceptDriftHint,
  acceptDriftIds,
  acceptedSteps,
  appliedMigrationSteps,
  describeInFlight,
  inFlightWaysOut,
  recordOnlyWayOut,
  describeDrift,
  operationLabel,
  replaceRecordedSteps,
} from "../../steps.ts";
import {
  type MigrationLockOptions,
  migrationLockOptions,
  withMigrationLock,
} from "../../migration-lock.ts";
import type { Db } from "../../../mongodb.ts";
import type { MigrationDefinition, MigrationRule } from "../../types.ts";

async function operationsToUndo(
  db: Db,
  migration: MigrationDefinition,
  operations: MigrationRule[],
  acceptDrift: readonly string[],
): Promise<MigrationRule[]> {
  const [applied] = await appliedMigrationSteps(db, [migration]);
  if (applied?.inFlight) {
    throw new Error(
      `${describeInFlight(migration, applied.inFlight)}. Nothing was rolled back: undoing only the recorded operations would leave its effects in place. ${
        applied.current[applied.inFlight.index]?.signature ===
        applied.inFlight.signature
          ? inFlightWaysOut(migration.id)
          : recordOnlyWayOut(migration.id)
      }; then roll back.`,
    );
  }
  const drift = applied?.drift;
  switch (drift?.kind) {
    case "changed": {
      if (!acceptDrift.includes(migration.id)) {
        throw new Error(
          `${describeDrift(migration, drift)}. Nothing was rolled back: undoing its current operations would undo what never ran. ` +
            `Restore the operations it was applied with, then roll back. ${acceptDriftHint("rollback", migration.id)}`,
        );
      }
      const steps = acceptedSteps(drift, applied.current);
      console.log(
        yellow(
          bold(
            `mongodbee: --accept-drift ${migration.id}: recording its first ${steps.length} current operation(s) as the ones that ran and undoing them (${describeDrift(migration, drift)}).`,
          ),
        ),
      );
      await replaceRecordedSteps(db, migration.id, drift.applied.length, steps);
      return operations.slice(0, steps.length);
    }
    case "extended":
      console.log(
        yellow(
          `⚠ ${describeDrift(migration, drift)}; only the ${drift.applied.length} applied operation(s) are undone.`,
        ),
      );
      return operations.slice(0, drift.applied.length);
    case "unrecorded":
      console.log(
        yellow(
          `⚠ ${describeDrift(migration, drift)}: all ${operations.length} of its current operations are undone.`,
        ),
      );
      return operations;
    default:
      return operations;
  }
}

export interface RollbackCommandOptions {
  configPath?: string;
  force?: boolean;
  cwd?: string;
  /**
   * Render the live progress line. Defaults to whether stdout is a TTY, same
   * tri-state as `migrate`: `--progress` forces it on, `--no-progress` off.
   */
  progress?: boolean;
  /**
   * Skip the pre-flight check of the account's privileges (`connectionStatus`).
   * A rollback needs the same DDL actions as a migration (`collMod`, ...).
   */
  skipPrivilegeCheck?: boolean;
  acceptDrift?: readonly string[];
  /** How long to wait for another run, and how long this one may go silent. */
  lock?: MigrationLockOptions;
}

/**
 * Rolls back the last applied migration
 */
export async function rollbackCommand(
  options: RollbackCommandOptions = {},
): Promise<void> {
  console.log(bold(blue("🐝 Rolling back migration...")));
  console.log();

  let client: MongoClient | undefined;

  try {
    // Load configuration
    const cwd = options.cwd || process.cwd();
    const config = await loadConfig({ configPath: options.configPath, cwd });

    const migrationsDir = path.resolve(
      cwd,
      config.paths?.migrations || "./migrations",
    );
    const connectionUri =
      config.database?.connection?.uri || "mongodb://localhost:27017";
    const dbName = config.database?.name || "myapp";

    console.log(dim(`Migrations directory: ${migrationsDir}`));
    console.log(dim(`Database: ${dbName}`));
    console.log();

    // Connect to database
    client = createMigrationClient(connectionUri, config);
    await client.connect();

    const db = client.db(dbName);

    // Pre-flight: a rollback disables and restores validators exactly like a
    // migration does, so refuse it up-front when the account lacks the DDL
    // actions rather than half-way through.
    await ensureMigrationPrivileges(db, {
      skip:
        options.skipPrivilegeCheck ??
        (options as Record<string, unknown>)["skip-privilege-check"] === true,
    });
    console.log();

    // Load migrations to find the one to rollback
    const migrationsWithFiles = await loadAllMigrations(migrationsDir);
    const allMigrations = buildMigrationChain(migrationsWithFiles);

    await withMigrationLock(
      db,
      "rollback",
      (locked) => rollbackLastApplied(locked, allMigrations, options),
      migrationLockOptions(options),
    );
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.error(red(bold("Error:")), message);
    throw error;
  } finally {
    if (client) {
      await client.close(true);
    }
  }
}

async function rollbackLastApplied(
  db: Db,
  allMigrations: MigrationDefinition[],
  options: RollbackCommandOptions,
): Promise<void> {
  // Validators an interrupted run left off are restored first, loudly.
  await repairSuspendedValidators(db, allMigrations);

  // Get last applied migration
  const lastApplied = await getLastAppliedMigration(db);

  if (!lastApplied) {
    console.log(yellow("No migrations to rollback."));
    return;
  }

  const migrationToRollback = allMigrations.find(
    (m) => m.id === lastApplied.id,
  );

  if (!migrationToRollback) {
    throw new Error(
      `Migration ${lastApplied.id} is marked as applied but not found in filesystem`,
    );
  }

  console.log(
    bold(`Last applied migration: ${blue(migrationToRollback.name)}`),
  );
  console.log(dim(`  ID: ${migrationToRollback.id}`));
  console.log(dim(`  Applied at: ${lastApplied.appliedAt?.toISOString()}`));
  console.log();

  // Check if migration is reversible
  const builder = migrationBuilder({ schemas: migrationToRollback.schemas });
  const state = migrationToRollback.migrate(builder);
  const operations = await operationsToUndo(
    db,
    migrationToRollback,
    state.operations,
    acceptDriftIds(
      options.acceptDrift ??
        (options as Record<string, unknown>)["accept-drift"],
    ),
  );

  // Irreversible operations cannot be rolled back at all — refuse up-front
  // (the applier would throw anyway, before mutating anything). `force`
  // does not override this: there is no valid down() to run.
  const irreversibleOps = getIrreversibleOperations(operations);
  if (irreversibleOps.length > 0) {
    console.log(
      red("✗  This migration is IRREVERSIBLE and cannot be rolled back."),
    );
    console.log(red("   Irreversible operation(s):"));
    for (const op of irreversibleOps) {
      console.log(red(`   - ${operationLabel(op)}`));
    }
    console.log();
    console.log(
      dim(
        "To move forward instead, write a new migration that performs the " +
          "inverse change explicitly.",
      ),
    );
    return;
  }

  // Lossy transforms CAN be rolled back, but won't restore the exact
  // original data — confirm before proceeding.
  const lossyOps = getLossyOperations(operations);
  if (lossyOps.length > 0) {
    console.log(yellow("⚠  This migration contains LOSSY transformations:"));
    for (const op of lossyOps) {
      console.log(yellow(`   - ${operationLabel(op)}`));
    }
    console.log(yellow("   Rolling back will result in DATA LOSS."));
    console.log();

    if (!options.force) {
      const confirmed = await confirm(
        "Are you sure you want to rollback this migration?",
      );

      if (!confirmed) {
        console.log(yellow("Rollback cancelled."));
        return;
      }
    }
  }

  // Apply reverse operations
  console.log(bold("Rolling back operations..."));

  try {
    // Create applier with migration context
    // A rollback rewrites a real database and can run for minutes on a
    // large collection; the applier emits the events, they just need a sink.
    const progress = createProgressReporter({
      enabled: options.progress ?? process.stdout.isTTY,
    });

    const applier = createMongodbApplier(db, migrationToRollback, {
      currentMigrationId: migrationToRollback.id,
      onProgress: progress.onProgress,
    });

    // Reverse operations and synchronize with parent schemas.
    // applyMigration('down') undoes operations in LIFO order internally,
    // so we pass them in natural (forward) order. This handles:
    // - Collections
    // - Multi-collections
    // - Multi-model instances (with automatic history recording)
    // `finally` closes the progress line so the next log starts on a clean row.
    try {
      await applier.applyMigration(operations, "down");
    } finally {
      progress.finish();
    }

    // Mark as reverted in global history
    await markMigrationAsReverted(db, migrationToRollback.id);

    console.log();
    console.log(green(bold("✓ Migration rolled back successfully!")));
    console.log();
    console.log(
      dim("  Note: The migration file still exists in the filesystem."),
    );
    console.log(dim("  To re-apply it, run `mongodbee migrate`."));
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Failed to rollback migration: ${message}`);
  }
}
