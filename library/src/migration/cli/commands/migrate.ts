/**
 * Migrate command for MongoDBee Migration CLI
 *
 * Applies pending migrations to the database
 *
 * @module
 */

import process from "node:process";
import { blue, bold, dim, green, red, yellow } from "../../../utils/colors.ts";
import type { MongoClient } from "../../../mongodb.ts";
import { createMigrationClient } from "../utils/client.ts";
import * as path from "node:path";

import { loadConfig } from "../../config/loader.ts";
import {
  buildMigrationChain,
  getPendingMigrations,
  loadAllMigrations,
} from "../../discovery.ts";
import {
  getAppliedMigrationIds,
  markMigrationAsApplied,
  markMigrationAsFailed,
} from "../../state.ts";
import { createMongodbApplier } from "../../appliers/mongodb.ts";
import { validateMigrationChainWithProjectSchema } from "../../schema-validation.ts";
import { validateMigrationsWithSimulation } from "../utils/validate-migrations.ts";
import type { SimulationPowerLevel } from "../../validators/simulation.ts";
import { migrationBuilder } from "../../builder.ts";
import { confirm } from "../utils/confirm.ts";
import { repairSuspendedValidators } from "../utils/validator-repair.ts";
import { parseDocsPerCollection, parseRetention } from "./check.ts";
import { ensureMigrationPrivileges } from "../utils/privileges.ts";
import { resolveMigrationRef } from "../utils/resolve-ref.ts";
import { createProgressReporter } from "../utils/progress.ts";
import {
  detectInstancesNeedingCatchUp,
  filterOperationsForModelType,
  getMigrationsForCatchUp,
} from "../../catch-up.ts";
import { recordMultiCollectionMigration } from "../../multicollection-registry.ts";
import {
  acceptDriftHint,
  acceptDriftIds,
  acceptedSteps,
  type AppliedMigrationSteps,
  appendAppliedStep,
  type MigrationStep,
  replaceRecordedSteps,
  appliedMigrationSteps,
  describeDrift,
  describeInFlight,
  inFlightWaysOut,
  isRerunnable,
  markStepInFlight,
  operationLabel,
  operationsOf,
  recordAssumedSteps,
  recordOnlyWayOut,
  stepsOf,
} from "../../steps.ts";
import type { Db } from "../../../mongodb.ts";
import type { MigrationDefinition } from "../../types.ts";

type Extension = {
  readonly migration: MigrationDefinition;
  readonly applied: number;
};

type Acceptance = {
  readonly migration: MigrationDefinition;
  readonly read: number;
  readonly steps: readonly MigrationStep[];
  readonly description: string;
};

type StepPlan = {
  readonly extensions: Extension[];
  readonly acceptances: Acceptance[];
};

function planSteps(
  appliedSteps: readonly AppliedMigrationSteps[],
  acceptDrift: readonly string[],
): StepPlan {
  const accepted = new Set(acceptDrift);
  const refused = appliedSteps.filter(
    ({ migration, drift }) =>
      drift.kind === "changed" && !accepted.has(migration.id),
  );
  if (refused.length > 0) {
    throw new Error(
      `${refused.map(({ migration, drift }) => describeDrift(migration, drift)).join("; ")}. ` +
        "Nothing was applied: restore the operations it was applied with, or roll it back with the version that applied it. " +
        refused
          .map(({ migration }) => acceptDriftHint("migrate", migration.id))
          .join(". "),
    );
  }
  const extensions: Extension[] = [];
  const acceptances: Acceptance[] = [];
  appliedSteps.forEach(({ migration, current, drift }, index) => {
    let applied: number;
    if (drift.kind === "extended") {
      applied = drift.applied.length;
    } else if (drift.kind === "changed") {
      const steps = acceptedSteps(drift, current);
      acceptances.push({
        migration,
        read: drift.applied.length,
        steps,
        description: describeDrift(migration, drift),
      });
      if (steps.length === current.length) return;
      applied = steps.length;
    } else {
      return;
    }
    const appliedAfter = appliedSteps.slice(index + 1);
    if (appliedAfter.length > 0) {
      throw new Error(
        `${migration.name} (${migration.id}) has operations added since it was applied, and ${appliedAfter
          .map((later) => later.migration.id)
          .join(
            ", ",
          )} ${appliedAfter.length === 1 ? "is" : "are"} applied after it. ` +
          "Nothing was applied: roll back down to it, then migrate.",
      );
    }
    extensions.push({ migration, applied });
  });
  return { extensions, acceptances };
}

async function acceptDrift(
  db: Db,
  plan: StepPlan,
  acceptDrift: readonly string[],
  dryRun: boolean | undefined,
): Promise<void> {
  const acceptedIds = new Set(plan.acceptances.map((a) => a.migration.id));
  for (const id of acceptDrift.filter((id) => !acceptedIds.has(id))) {
    console.log(
      yellow(
        `--accept-drift ${id}: nothing to accept, its recorded operations match`,
      ),
    );
  }
  for (const acceptance of plan.acceptances) {
    console.log(
      yellow(
        bold(
          `mongodbee: --accept-drift ${acceptance.migration.id}: ${dryRun ? "would record" : "recording"} its first ${acceptance.steps.length} current operation(s) as the ones that ran, without running them (${acceptance.description}).`,
        ),
      ),
    );
    if (dryRun) continue;
    await replaceRecordedSteps(
      db,
      acceptance.migration.id,
      acceptance.read,
      acceptance.steps,
    );
  }
}

async function recordUnrecordedSteps(
  db: Db,
  appliedSteps: readonly AppliedMigrationSteps[],
  dryRun: boolean | undefined,
): Promise<void> {
  const unrecorded = appliedSteps.filter(
    ({ drift }) => drift.kind === "unrecorded",
  );
  if (unrecorded.length === 0) return;
  console.log(
    yellow(
      bold(
        `mongodbee: ${dryRun ? "will record" : "recording"} the steps of ${unrecorded.length} migration(s) applied before step tracking ` +
          `(${unrecorded.map(({ migration }) => migration.id).join(", ")}). ` +
          "Steps added to them before this run are assumed applied; if unsure, roll back to before them and migrate again.",
      ),
    ),
  );
  if (dryRun) return;
  for (const { migration, current } of unrecorded) {
    await recordAssumedSteps(db, migration.id, current);
  }
}

async function resolveInFlight(
  db: Db,
  appliedSteps: readonly AppliedMigrationSteps[],
  recordIds: readonly string[],
  rerunIds: readonly string[],
  dryRun: boolean | undefined,
): Promise<void> {
  const inFlightIds = new Set(
    appliedSteps.flatMap(({ migration, inFlight }) =>
      inFlight ? [migration.id] : [],
    ),
  );
  const unmatched = [
    ...recordIds
      .filter((id) => !inFlightIds.has(id))
      .map((id) => `--record-in-flight ${id}`),
    ...rerunIds
      .filter((id) => !inFlightIds.has(id))
      .map((id) => `--rerun-in-flight ${id}`),
  ];
  if (unmatched.length > 0) {
    const inFlightNow = appliedSteps.flatMap(({ migration, inFlight }) =>
      inFlight
        ? [
            `${migration.id} (operation #${inFlight.index + 1} "${inFlight.label}")`,
          ]
        : [],
    );
    throw new Error(
      `${unmatched.join(", ")}: no operation of that migration is in flight. Nothing was applied. ` +
        (inFlightNow.length > 0
          ? `In flight: ${inFlightNow.join(", ")}.`
          : "No operation is in flight in this database."),
    );
  }
  const refusals: string[] = [];
  for (const { migration, current, inFlight } of appliedSteps) {
    if (!inFlight) continue;
    const described = describeInFlight(migration, inFlight);
    const record = recordIds.includes(migration.id);
    const rerun = rerunIds.includes(migration.id);
    if (record && rerun) {
      throw new Error(
        `${described}. Nothing was applied: --record-in-flight and --rerun-in-flight both name ${migration.id}; choose one.`,
      );
    }
    const step = current[inFlight.index];
    if (step?.signature !== inFlight.signature) {
      const marked = { signature: inFlight.signature, label: inFlight.label };
      if (record) {
        console.log(
          yellow(
            bold(
              `mongodbee: --record-in-flight ${migration.id}: ${dryRun ? "would record" : "recording"} operation #${inFlight.index + 1} "${inFlight.label}" as applied, without running it, although its file no longer holds it there.`,
            ),
          ),
        );
        if (!dryRun) {
          await appendAppliedStep(db, migration.id, inFlight.index, marked);
        }
        continue;
      }
      refusals.push(
        `${described}. Operation #${inFlight.index + 1} of its file is now ${step ? `"${step.label}"` : "absent"}, so it cannot be run again. Nothing was applied. ${recordOnlyWayOut(migration.id)}`,
      );
      continue;
    }
    if (record) {
      console.log(
        yellow(
          bold(
            `mongodbee: --record-in-flight ${migration.id}: ${dryRun ? "would record" : "recording"} operation #${inFlight.index + 1} "${inFlight.label}" as applied, without running it.`,
          ),
        ),
      );
      if (!dryRun) {
        await appendAppliedStep(db, migration.id, inFlight.index, step);
      }
      continue;
    }
    if (rerun) {
      console.log(
        yellow(
          bold(
            `mongodbee: --rerun-in-flight ${migration.id}: running operation #${inFlight.index + 1} "${inFlight.label}" again.`,
          ),
        ),
      );
      continue;
    }
    const operation = operationsOf(migration)[inFlight.index];
    if (isRerunnable(operation)) {
      console.log(
        yellow(
          `${described}. Running it again: a ${operation.type} writes each document under a fixed _id, so a second run leaves one copy.`,
        ),
      );
      continue;
    }
    refusals.push(
      `${described}, and a ${operation.type} is not safe to run twice. Nothing was applied. ${inFlightWaysOut(migration.id)}`,
    );
  }
  if (refusals.length > 0) throw new Error(refusals.join(". "));
}

interface CliArgs {
  config?: string;
  "dry-run"?: boolean;
  force?: boolean;
  verbose?: boolean;
  "auto-sync"?: boolean;
  mode?: string;
  last?: number;
  target?: string;
  "skip-privilege-check"?: boolean;
  docs?: unknown;
  retention?: unknown;
  [key: string]: unknown;
}

export interface MigrateCommandOptions {
  configPath?: string;
  dryRun?: boolean;
  cwd?: string;
  force?: boolean;
  verbose?: boolean;
  /** Automatically catch up orphaned multi-model instances without confirmation */
  autoSync?: boolean;
  /**
   * Simulation mode controlling validation complexity
   * - `quick`: Fast validation with minimal mock data
   * - `normal`: Balanced validation (default)
   * - `hard`: Comprehensive validation with extensive mock data
   */
  mode?: string;
  /**
   * Only validate the last N migrations
   */
  last?: number;
  /**
   * Stop after applying this migration, leaving the rest pending.
   * Accepts an id, a name, or an unambiguous substring of either.
   */
  target?: string;
  /**
   * Render a live progress line during each migration's execution.
   * Defaults to auto-detection (on when stdout is a TTY).
   */
  progress?: boolean;
  /**
   * Skip the pre-flight check of the account's privileges (`connectionStatus`).
   * The check refuses to start when the account lacks an action a migration
   * needs — typically `collMod`, granted by `dbAdmin` but not by `readWrite`.
   */
  skipPrivilegeCheck?: boolean;
  acceptDrift?: readonly string[];
  recordInFlight?: readonly string[];
  rerunInFlight?: readonly string[];
  /**
   * Mock documents per collection during the simulation, 1 to 5000,
   * overriding the mode's preset. Same rules as `check --docs`.
   */
  docs?: number;
  /**
   * Share of each migration's documents carried into the next one during the
   * simulation, 0 to 1. Same rules as `check --retention`.
   */
  retention?: number;
  /** Connection string overriding the configured one (programmatic callers). */
  connectionUri?: string;
  /** Database name overriding the configured one (programmatic callers). */
  databaseName?: string;
}

/**
 * Parse and validate the simulation mode option
 */
function parseSimulationMode(mode?: string): SimulationPowerLevel {
  if (!mode) return "normal";
  const normalized = mode.toLowerCase();
  if (
    normalized === "quick" ||
    normalized === "normal" ||
    normalized === "hard"
  ) {
    return normalized;
  }
  console.log(yellow(`⚠ Unknown mode "${mode}", using "normal" instead`));
  return "normal";
}

/**
 * Apply pending migrations
 */
export async function migrateCommand(
  options: MigrateCommandOptions = {},
): Promise<void> {
  console.log(bold(blue("🐝 Applying migrations...")));
  console.log();

  let client: MongoClient | undefined;

  try {
    // Map CLI args to options (handle kebab-case to camelCase)
    const cliArgs = options as unknown as CliArgs;
    const opts: MigrateCommandOptions = {
      configPath: options.configPath || cliArgs.config,
      dryRun: options.dryRun || cliArgs["dry-run"],
      cwd: options.cwd,
      force: options.force,
      verbose: options.verbose,
      autoSync: options.autoSync || cliArgs["auto-sync"],
      mode: options.mode || cliArgs.mode,
      last: options.last || cliArgs.last,
      target: options.target || cliArgs.target,
      skipPrivilegeCheck:
        options.skipPrivilegeCheck || cliArgs["skip-privilege-check"],
    };

    // Parsed before anything connects: a bad value fails at once, not after
    // the pre-flight work.
    const docsPerCollection = parseDocsPerCollection(cliArgs.docs);
    const stateRetentionRatio = parseRetention(cliArgs.retention);

    // Load configuration
    const cwd = opts.cwd || process.cwd();
    const config = await loadConfig({ configPath: opts.configPath, cwd });

    const migrationsDir = path.resolve(
      cwd,
      config.paths?.migrations || "./migrations",
    );
    const connectionUri =
      options.connectionUri ||
      config.database?.connection?.uri ||
      "mongodb://localhost:27017";
    const dbName = options.databaseName || config.database?.name || "myapp";

    console.log(dim(`Migrations directory: ${migrationsDir}`));
    console.log(dim(`Database: ${dbName}`));
    console.log();

    client = createMigrationClient(connectionUri, config);
    await client.connect();

    const db = client.db(dbName);

    // Pre-flight: refuse to start when the account cannot finish. Every
    // migration disables and restores validators with `collMod`, an action
    // `readWrite` does NOT grant — without this check the failure surfaces
    // half-way through, after documents were rewritten.
    await ensureMigrationPrivileges(db, {
      skip: opts.skipPrivilegeCheck,
      dryRun: opts.dryRun,
    });

    // Discover and load migrations
    const migrationsWithFiles = await loadAllMigrations(migrationsDir);

    if (migrationsWithFiles.length === 0) {
      console.log(yellow("⚠ No migrations found"));
      console.log();
      return;
    }

    const allMigrations = buildMigrationChain(migrationsWithFiles);

    console.log(dim(`Found ${allMigrations.length} migration(s)`));
    console.log();

    // Validate that last migration matches project schema
    const schemaPath = path.resolve(
      cwd,
      config.paths?.schemas || "./schemas.ts",
    );

    console.log(bold("📋 Validating schema consistency..."));
    const schemaValidation = await validateMigrationChainWithProjectSchema(
      allMigrations,
      schemaPath,
    );

    if (schemaValidation.warnings.length > 0) {
      console.log(yellow("\n  Warnings:"));
      for (const warning of schemaValidation.warnings) {
        console.log(yellow(`    ⚠ ${warning}`));
      }
    }

    if (!schemaValidation.valid) {
      console.log(red("\n  ✗ Schema validation failed"));
      for (const error of schemaValidation.errors) {
        console.log(red(`    ${error}`));
      }
      console.log();
      throw new Error("Schema validation failed");
    }

    console.log(green("  ✓ Schema consistency validated"));
    console.log();

    // A previous run that died with validators off is repaired first, and
    // said out loud, before anything else touches the database.
    if (!opts.dryRun) {
      await repairSuspendedValidators(db, allMigrations);
    }

    // Get applied migrations
    const appliedIds = await getAppliedMigrationIds(db);
    console.log(dim(`Applied migrations: ${appliedIds.length}`));

    await resolveInFlight(
      db,
      await appliedMigrationSteps(db, allMigrations),
      acceptDriftIds(options.recordInFlight ?? cliArgs["record-in-flight"]),
      acceptDriftIds(options.rerunInFlight ?? cliArgs["rerun-in-flight"]),
      opts.dryRun,
    );
    const appliedSteps = await appliedMigrationSteps(db, allMigrations);
    const acceptDriftList = acceptDriftIds(
      options.acceptDrift ?? cliArgs["accept-drift"],
    );
    const plan = planSteps(appliedSteps, acceptDriftList);
    const extensions = plan.extensions;
    await recordUnrecordedSteps(db, appliedSteps, opts.dryRun);
    await acceptDrift(db, plan, acceptDriftList, opts.dryRun);

    const appliedStepCount = new Map(
      extensions.map((extension) => [
        extension.migration.id,
        extension.applied,
      ]),
    );
    const pendingIdsBeforeExtensions = new Set(
      getPendingMigrations(allMigrations, appliedIds).map((m) => m.id),
    );
    let pendingMigrations = allMigrations.filter(
      (m) => pendingIdsBeforeExtensions.has(m.id) || appliedStepCount.has(m.id),
    );

    // `--target` stops the run part-way through the pending chain. Only ever a
    // PREFIX of it: applying a migration while an earlier one stays pending
    // would leave the database in a state that matches no point of the chain,
    // and nothing downstream could describe where it stands. Validation is
    // deliberately left untouched, so the deferred migrations are still
    // simulated before anything is written.
    let deferredCount = 0;
    if (opts.target) {
      const target = resolveMigrationRef(allMigrations, opts.target);
      const targetIndex = pendingMigrations.findIndex(
        (m) => m.id === target.id,
      );
      if (targetIndex === -1) {
        throw new Error(
          `Migration ${target.id} (${target.name}) is not pending, it is already applied. ` +
            `Nothing to do for --target ${opts.target}.`,
        );
      }
      deferredCount = pendingMigrations.length - (targetIndex + 1);
      pendingMigrations = pendingMigrations.slice(0, targetIndex + 1);
    }

    if (pendingMigrations.length === 0) {
      console.log(green("✓ No pending migrations. Database is up to date."));

      // Even if no pending migrations, check for instances needing catch-up
      console.log();
      console.log(
        bold(blue("🔍 Checking for multi-model instances needing catch-up...")),
      );
      const catchUpSummary = await detectInstancesNeedingCatchUp(
        db,
        allMigrations,
      );

      if (catchUpSummary.totalInstances > 0) {
        console.log(
          yellow(
            `⚠  Found ${catchUpSummary.totalInstances} instance(s) needing catch-up`,
          ),
        );
        console.log();

        // Display details
        for (const [modelType, instances] of catchUpSummary.instancesByModel) {
          console.log(yellow(`  Model type: ${modelType}`));
          for (const instance of instances) {
            console.log(yellow(`    • ${instance.collectionName}`));
            console.log(
              dim(
                `      Missing ${instance.missingMigrationIds.length} migration(s)`,
              ),
            );
            if (instance.isOrphaned) {
              console.log(
                dim(`      Status: Orphaned (no migration tracking)`),
              );
            }
          }
        }
        console.log();

        // Execute catch-up if auto-sync or force
        if (opts.autoSync || opts.force) {
          console.log(bold(blue("\n📦 Catching up multi-model instances...")));
          console.log();

          for (const [
            modelType,
            instances,
          ] of catchUpSummary.instancesByModel) {
            for (const instance of instances) {
              console.log(
                bold(
                  `Catching up: ${blue(instance.collectionName)} ${dim(
                    `(${modelType})`,
                  )}`,
                ),
              );

              const migrationsToApply = getMigrationsForCatchUp(
                allMigrations,
                instance.missingMigrationIds,
              );

              for (const migration of migrationsToApply) {
                console.log(
                  dim(`  Applying: ${migration.name} (${migration.id})`),
                );

                const startTime = Date.now();

                try {
                  const builder = migrationBuilder({
                    schemas: migration.schemas,
                  });
                  const migrator = migration.migrate(builder);

                  // Filter operations for this specific model type
                  const filteredOps = filterOperationsForModelType(
                    migrator.operations,
                    modelType,
                  );

                  if (filteredOps.length === 0) {
                    console.log(dim(`    No relevant operations, skipping`));

                    const duration = Date.now() - startTime;

                    // Still record as applied to maintain consistency
                    await recordMultiCollectionMigration(
                      db,
                      instance.collectionName,
                      migration.id,
                      "applied",
                      duration,
                    );
                    continue;
                  }

                  console.log(
                    dim(`    Applying ${filteredOps.length} operation(s)...`),
                  );

                  // Create applier for this migration
                  const applier = createMongodbApplier(db, migration, {
                    currentMigrationId: migration.id,
                    onlyInstance: instance.collectionName,
                  });

                  // Apply filtered operations
                  for (const op of filteredOps) {
                    await applier.applyOperation(op);
                  }

                  const duration = Date.now() - startTime;

                  // Record migration for this instance
                  await recordMultiCollectionMigration(
                    db,
                    instance.collectionName,
                    migration.id,
                    "applied",
                    duration,
                  );

                  console.log(
                    green(`    ✓ Applied successfully (${duration}ms)`),
                  );
                } catch (error) {
                  const duration = Date.now() - startTime;

                  // Record failure
                  await recordMultiCollectionMigration(
                    db,
                    instance.collectionName,
                    migration.id,
                    "failed",
                    duration,
                    error instanceof Error ? error.message : String(error),
                  );

                  console.error(
                    red(
                      `    ✗ Failed: ${
                        error instanceof Error ? error.message : String(error)
                      }`,
                    ),
                  );
                  throw error;
                }
              }

              console.log(
                green(`  ✓ Catch-up complete for ${instance.collectionName}`),
              );
              console.log();
            }
          }

          console.log(green(`✓ All instances caught up successfully`));
        } else {
          console.log(
            yellow(
              "  Run 'mongodbee migrate --auto-sync' to catch up these instances",
            ),
          );
        }
      } else {
        console.log(green("  ✓ All multi-model instances are up to date"));
      }

      return;
    }

    console.log(yellow(`⚡ Pending migrations: ${pendingMigrations.length}`));
    if (deferredCount > 0) {
      console.log(
        dim(
          `  --target ${opts.target}: ${deferredCount} later migration(s) stay pending`,
        ),
      );
    }
    console.log();

    // STEP 0: Check for multi-model instances needing catch-up
    console.log(
      bold(blue("🔍 Checking for multi-model instances needing catch-up...")),
    );
    const catchUpSummary = await detectInstancesNeedingCatchUp(
      db,
      allMigrations,
    );

    if (catchUpSummary.totalInstances > 0) {
      console.log(
        yellow(
          `\n⚠  Found ${catchUpSummary.totalInstances} instance(s) needing catch-up:`,
        ),
      );
      console.log();

      // Display details
      for (const [modelType, instances] of catchUpSummary.instancesByModel) {
        console.log(yellow(`  Model type: ${bold(modelType)}`));
        for (const instance of instances) {
          console.log(yellow(`    • ${instance.collectionName}`));
          console.log(
            dim(
              `      Missing: ${instance.missingMigrationIds.length} migration(s)`,
            ),
          );
          if (instance.isOrphaned) {
            console.log(
              red(
                `      ⚠ Orphaned (no migration tracking - will receive ALL migrations)`,
              ),
            );
          }
        }
      }

      console.log();
      console.log(
        dim(
          `  Total catch-up operations: ${catchUpSummary.totalMissingMigrations}`,
        ),
      );
      console.log();

      // Ask for confirmation unless --auto-sync or --force
      if (!opts.autoSync && !opts.force) {
        const confirmed = await confirm(
          "Do you want to catch up these instances before applying new migrations?",
          { skipFlag: "--auto-sync (or --force)" },
        );

        if (!confirmed) {
          console.log(
            yellow(
              "Catch-up cancelled. Continuing with pending migrations only...",
            ),
          );
          console.log(
            dim(
              "  Warning: Skipped instances may have schema inconsistencies!",
            ),
          );
          console.log();
        } else {
          // Apply catch-up
          console.log(bold(blue("\n📦 Catching up multi-model instances...")));
          console.log();

          for (const [
            modelType,
            instances,
          ] of catchUpSummary.instancesByModel) {
            for (const instance of instances) {
              console.log(
                bold(
                  `Catching up: ${blue(instance.collectionName)} ${dim(
                    `(${modelType})`,
                  )}`,
                ),
              );

              const migrationsToApply = getMigrationsForCatchUp(
                allMigrations,
                instance.missingMigrationIds,
              );

              for (const migration of migrationsToApply) {
                console.log(
                  dim(`  Applying: ${migration.name} (${migration.id})`),
                );

                const startTime = Date.now();

                try {
                  const builder = migrationBuilder({
                    schemas: migration.schemas,
                  });
                  const migrator = migration.migrate(builder);

                  // Filter operations for this specific model type
                  const filteredOps = filterOperationsForModelType(
                    migrator.operations,
                    modelType,
                  );

                  if (filteredOps.length === 0) {
                    console.log(dim(`    No relevant operations, skipping`));

                    const duration = Date.now() - startTime;

                    // Still record as applied to maintain consistency
                    await recordMultiCollectionMigration(
                      db,
                      instance.collectionName,
                      migration.id,
                      "applied",
                      duration,
                    );
                    continue;
                  }

                  console.log(
                    dim(`    Applying ${filteredOps.length} operation(s)...`),
                  );

                  // Create applier and apply only filtered operations
                  const applier = createMongodbApplier(db, migration, {
                    currentMigrationId: migration.id,
                    onlyInstance: instance.collectionName,
                  });

                  // Apply filtered operations
                  for (const op of filteredOps) {
                    await applier.applyOperation(op);
                  }

                  const duration = Date.now() - startTime;

                  // Record migration as applied for this instance
                  await recordMultiCollectionMigration(
                    db,
                    instance.collectionName,
                    migration.id,
                    "applied",
                    duration,
                  );

                  console.log(
                    green(`    ✓ Applied successfully (${duration}ms)`),
                  );
                } catch (error) {
                  const duration = Date.now() - startTime;
                  const errorMessage =
                    error instanceof Error ? error.message : String(error);

                  console.log(red(`    ✗ Failed: ${errorMessage}`));

                  // Record migration as failed for this instance
                  await recordMultiCollectionMigration(
                    db,
                    instance.collectionName,
                    migration.id,
                    "failed",
                    duration,
                    errorMessage,
                  );

                  throw new Error(
                    `Catch-up failed for ${instance.collectionName}: ${errorMessage}`,
                  );
                }
              }

              console.log(green(`  ✓ Caught up ${instance.collectionName}`));
              console.log();
            }
          }

          console.log(
            green(
              `✓ Caught up ${catchUpSummary.totalInstances} instance(s) successfully`,
            ),
          );
          console.log();
        }
      } else {
        // Auto-sync enabled or force flag - apply catch-up automatically
        if (opts.autoSync) {
          console.log(
            dim("  --auto-sync flag detected, catching up automatically..."),
          );
        } else {
          console.log(
            dim("  --force flag detected, catching up automatically..."),
          );
        }
        console.log();

        // Apply catch-up (same code as in the confirmed block)
        console.log(bold(blue("📦 Catching up multi-model instances...")));
        console.log();

        for (const [modelType, instances] of catchUpSummary.instancesByModel) {
          for (const instance of instances) {
            console.log(
              bold(
                `Catching up: ${blue(instance.collectionName)} ${dim(
                  `(${modelType})`,
                )}`,
              ),
            );

            const migrationsToApply = getMigrationsForCatchUp(
              allMigrations,
              instance.missingMigrationIds,
            );

            for (const migration of migrationsToApply) {
              console.log(
                dim(`  Applying: ${migration.name} (${migration.id})`),
              );

              const startTime = Date.now();

              try {
                const builder = migrationBuilder({
                  schemas: migration.schemas,
                });
                const migrator = migration.migrate(builder);

                // Filter operations for this specific model type
                const filteredOps = filterOperationsForModelType(
                  migrator.operations,
                  modelType,
                );

                if (filteredOps.length === 0) {
                  console.log(dim(`    No relevant operations, skipping`));

                  const duration = Date.now() - startTime;

                  // Still record as applied to maintain consistency
                  await recordMultiCollectionMigration(
                    db,
                    instance.collectionName,
                    migration.id,
                    "applied",
                    duration,
                  );
                  continue;
                }

                console.log(
                  dim(`    Applying ${filteredOps.length} operation(s)...`),
                );

                // Create applier and apply only filtered operations
                const applier = createMongodbApplier(db, migration, {
                  currentMigrationId: migration.id,
                  onlyInstance: instance.collectionName,
                });

                // Apply filtered operations
                for (const op of filteredOps) {
                  await applier.applyOperation(op);
                }

                const duration = Date.now() - startTime;

                // Record migration as applied for this instance
                await recordMultiCollectionMigration(
                  db,
                  instance.collectionName,
                  migration.id,
                  "applied",
                  duration,
                );

                console.log(
                  green(`    ✓ Applied successfully (${duration}ms)`),
                );
              } catch (error) {
                const duration = Date.now() - startTime;
                const errorMessage =
                  error instanceof Error ? error.message : String(error);

                console.log(red(`    ✗ Failed: ${errorMessage}`));

                // Record migration as failed for this instance
                await recordMultiCollectionMigration(
                  db,
                  instance.collectionName,
                  migration.id,
                  "failed",
                  duration,
                  errorMessage,
                );

                throw new Error(
                  `Catch-up failed for ${instance.collectionName}: ${errorMessage}`,
                );
              }
            }

            console.log(green(`  ✓ Caught up ${instance.collectionName}`));
            console.log();
          }
        }

        console.log(
          green(
            `✓ Caught up ${catchUpSummary.totalInstances} instance(s) successfully`,
          ),
        );
        console.log();
      }
    } else {
      console.log(green("  ✓ All multi-model instances are up to date"));
      console.log();
    }

    // STEP 1: Validate ALL pending migrations BEFORE applying any
    const powerLevel = parseSimulationMode(opts.mode);
    const requestedLastN = opts.last && opts.last > 0 ? opts.last : undefined;

    // Only the pending migrations are simulated: the applied ones already
    // passed this same validation when they were applied, and re-simulating
    // the whole chain to apply its head cost minutes (25 migrations: 135 s
    // for one pending). The window is seeded from the parent schemas of the
    // first pending migration (`validateMigrationsWithSimulation`'s windowed
    // path), and the schema consistency of the chain's LAST migration was
    // checked above, unconditionally.
    //
    // Measured from the EARLIEST pending migration, not from their count:
    // `getPendingMigrations` filters rather than slices, so a hole in the
    // history (a migration applied out of order) would leave a pending
    // migration outside a count-sized window. Deferred migrations (`--target`)
    // stay inside it: they are pending, and they are still simulated before
    // anything is written.
    //
    // `--last N` can only WIDEN the window (to re-validate applied ones too),
    // never shrink it below what is about to be applied.
    const pendingIds = new Set(pendingMigrations.map((m) => m.id));
    const firstPendingIndex = allMigrations.findIndex((m) =>
      pendingIds.has(m.id),
    );
    const pendingSpan = allMigrations.length - firstPendingIndex;
    const lastN = Math.max(requestedLastN ?? 0, pendingSpan);

    if (requestedLastN !== undefined && lastN !== requestedLastN) {
      console.log(
        dim(
          `  --last ${requestedLastN} widened to ${lastN}: every pending migration is validated before it is applied`,
        ),
      );
    }

    await validateMigrationsWithSimulation(allMigrations, {
      verbose: opts.verbose,
      powerLevel,
      lastN,
      docsPerCollection,
      stateRetentionRatio,
    });

    // STEP 2: Check for irreversible or lossy migrations
    const migrationsWithIssues: Array<{
      migration: (typeof pendingMigrations)[0];
      irreversible: boolean;
      lossyTransforms: string[];
    }> = [];

    for (const migration of pendingMigrations) {
      const builder = migrationBuilder({
        schemas: migration.schemas,
        parentSchemas: migration.parent?.schemas,
      });
      const state = migration.migrate(builder);

      const isIrreversible = state.hasProperty("irreversible");
      const isLossy = state.hasProperty("lossy");
      const lossyTransforms = isLossy
        ? state.operations
            .filter((op) => {
              if (op.type === "create_collection") return true;
              if (op.type === "create_multicollection") return true;
              if (op.type === "create_multimodel_instance") return true;
              if (op.type === "create_scoped_multicollection") return true;
              if (op.type === "create_timeseries_collection") return true;
              if (op.type === "update_indexes") return true;
              if (op.type === "rename_collection" && op.lossy) return true;
              if (op.type === "flow" && op.lossy) return true;
              if (op.type === "flow_to_scope" && op.lossy) return true;
              if (
                (op.type === "transform_collection" ||
                  op.type === "transform_multicollection_type" ||
                  op.type === "transform_multimodel_instance_type" ||
                  op.type === "transform_multimodel_instances_type" ||
                  op.type === "transform_scoped_multicollection_type") &&
                op.lossy
              ) {
                return true;
              }
              return false;
            })
            .map((op) => {
              if (op.type === "create_collection") {
                return `Create collection: ${op.collectionName}`;
              } else if (op.type === "create_multicollection") {
                return `Create multi-collection: ${op.collectionName}`;
              } else if (op.type === "create_multimodel_instance") {
                return `Create multi-model instance: ${op.collectionName}`;
              } else if (op.type === "create_scoped_multicollection") {
                return `Create scoped multi-collection: ${op.collectionName}`;
              } else if (op.type === "create_timeseries_collection") {
                return `Create time series collection: ${op.collectionName}`;
              } else if (op.type === "update_indexes") {
                return `Update indexes: ${op.collectionName}`;
              } else if (op.type === "rename_collection") {
                return `Rename collection: ${op.from} → ${op.to} (drops existing "${op.to}")`;
              } else if (op.type === "flow") {
                return `Flow documents into: ${op.into.collection}`;
              } else if (op.type === "flow_to_scope") {
                return `Flow documents into scoped collection: ${op.into.collection}`;
              } else if (op.type === "transform_collection") {
                return `Transform collection: ${op.collectionName}`;
              } else if (op.type === "transform_multicollection_type") {
                return `Transform multi-collection type: ${op.collectionName}.${op.documentType}`;
              } else if (op.type === "transform_multimodel_instance_type") {
                return `Transform multi-model instance type: ${op.collectionName}.${op.documentType}`;
              } else if (op.type === "transform_multimodel_instances_type") {
                return `Transform multi-model instances type: ${op.modelType}.${op.documentType}`;
              } else if (op.type === "transform_scoped_multicollection_type") {
                return `Transform scoped multi-collection type: ${op.collectionName}.${op.documentType}`;
              } else if (op.type === "seed_scoped_multicollection_type") {
                return `Seed scoped multi-collection type: ${op.collectionName}.${op.documentType}`;
              }
              return "";
            })
        : [];

      if (isIrreversible || isLossy) {
        migrationsWithIssues.push({
          migration,
          irreversible: isIrreversible,
          lossyTransforms,
        });
      }
    }

    // Separate irreversible from lossy
    const irreversibleMigrations = migrationsWithIssues.filter(
      (m) => m.irreversible,
    );
    const lossyOnlyMigrations = migrationsWithIssues.filter(
      (m) => !m.irreversible && m.lossyTransforms.length > 0,
    );

    // Show irreversible warnings and require confirmation
    if (irreversibleMigrations.length > 0 && !options.force) {
      console.log(
        red(
          "⚠  WARNING: Some migrations are IRREVERSIBLE (cannot be rolled back):",
        ),
      );
      console.log();

      for (const issue of irreversibleMigrations) {
        console.log(red(`  • ${issue.migration.name}`));
      }

      console.log();

      const confirmed = await confirm(
        "Do you want to proceed with these irreversible migrations?",
      );

      if (!confirmed) {
        console.log(yellow("Migration cancelled."));
        console.log(dim("  Tip: Use --force to skip this confirmation"));
        return;
      }

      console.log();
    }

    // Show lossy warnings (informational only, no confirmation needed for migrate)
    if (lossyOnlyMigrations.length > 0) {
      console.log(
        yellow(
          "ℹ  Note: Some migrations are LOSSY (rollback will result in data loss):",
        ),
      );
      console.log();

      for (const issue of lossyOnlyMigrations) {
        console.log(yellow(`  ${issue.migration.name}:`));
        for (const op of issue.lossyTransforms) {
          console.log(yellow(`    - ${op}`));
        }
      }

      console.log();
    }

    // STEP 3: Apply each pending migration
    console.log(bold(blue("📝 Applying migrations...")));
    console.log();

    for (const migration of pendingMigrations) {
      console.log(
        bold(`Applying: ${blue(migration.name)} ${dim(`(${migration.id})`)}`),
      );

      if (options.dryRun) {
        console.log(dim("  [DRY RUN] Skipping actual execution"));
        continue;
      }

      try {
        const startTime = Date.now();

        // Execute migration on real database
        const builder = migrationBuilder({ schemas: migration.schemas });
        const migrator = migration.migrate(builder);
        const alreadyApplied = appliedStepCount.get(migration.id) ?? 0;
        const operations = migrator.operations.slice(alreadyApplied);

        if (alreadyApplied > 0) {
          console.log(
            yellow(
              `  Applied earlier with ${alreadyApplied} operation(s); running the ${operations.length} added since: ` +
                operations.map(operationLabel).join(", "),
            ),
          );
        }

        if (options.verbose) {
          console.log(dim(`  📦 Operations: ${operations.length}`));
        }

        console.log(dim("  📝 Executing operations..."));

        // Live progress for long-running operations (transform/flow/...). The
        // applier emits onProgress events; the reporter draws an in-place line.
        const progress = createProgressReporter({
          enabled: options.progress ?? process.stdout.isTTY,
        });

        // Create applier with migration context
        const migrationApplier = createMongodbApplier(db, migration, {
          currentMigrationId: migration.id,
          onProgress: progress.onProgress,
        });

        // Apply all operations and synchronize schemas. `finally` closes the
        // progress line so a success/error log starts on a clean row.
        try {
          const addedSteps = stepsOf(operations);
          let recorded = alreadyApplied;
          await migrationApplier.applyMigration(
            operations,
            "up",
            alreadyApplied > 0
              ? {
                  beforeOperation: async () => {
                    await markStepInFlight(
                      db,
                      migration.id,
                      recorded,
                      addedSteps[recorded - alreadyApplied],
                    );
                  },
                  afterOperation: async () => {
                    await appendAppliedStep(
                      db,
                      migration.id,
                      recorded,
                      addedSteps[recorded - alreadyApplied],
                    );
                    recorded++;
                  },
                }
              : {},
          );
        } finally {
          progress.finish();
        }

        const duration = Date.now() - startTime;

        // Mark as applied
        await markMigrationAsApplied(
          db,
          migration.id,
          migration.name,
          duration,
          stepsOf(migrator.operations),
        );

        console.log(
          green(`  ✓ Applied successfully ${dim(`(${duration}ms)`)}`),
        );
      } catch (error) {
        console.error(error);
        const errorMessage =
          error instanceof Error ? error.message : String(error);
        console.error(red(`  ✗ Failed: ${errorMessage}`));

        // Mark as failed
        await markMigrationAsFailed(
          db,
          migration.id,
          migration.name,
          errorMessage,
        );

        throw new Error(`Migration ${migration.name} failed: ${errorMessage}`);
      }

      console.log();
    }

    console.log(green(bold("✓ All migrations applied successfully!")));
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
