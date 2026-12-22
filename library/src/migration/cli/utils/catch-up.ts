import type { Db } from "../../../mongodb.ts";
import { createMongodbApplier } from "../../appliers/mongodb.ts";
import { migrationBuilder } from "../../builder.ts";
import {
  type CatchUpSummary,
  filterOperationsForModelType,
  getMigrationsForCatchUp,
} from "../../catch-up.ts";
import { recordMultiCollectionMigration } from "../../multicollection-registry.ts";
import { getAppliedMigrationIds } from "../../state.ts";
import type { MigrationDefinition } from "../../types.ts";
import { blue, bold, dim, green, red } from "../../../utils/colors.ts";

/** Runs on each late instance the migrations it missed, records them, then
 *  gives its model the validator and indexes of the last applied migration. */
export async function catchUpInstances(
  db: Db,
  allMigrations: MigrationDefinition[],
  summary: CatchUpSummary,
): Promise<void> {
  for (const [modelType, instances] of summary.instancesByModel) {
    for (const { collectionName, missingMigrationIds } of instances) {
      console.log(
        bold(`Catching up: ${blue(collectionName)} ${dim(`(${modelType})`)}`),
      );
      for (const migration of getMigrationsForCatchUp(
        allMigrations,
        missingMigrationIds,
      )) {
        await catchUpMigration(db, migration, collectionName, modelType);
      }
      console.log(green(`  ✓ Caught up ${collectionName}`));
      console.log();
    }
  }
  const applied = new Set(await getAppliedMigrationIds(db));
  const head = allMigrations.findLast(({ id }) => applied.has(id));
  if (!head) return;
  for (const modelType of summary.instancesByModel.keys()) {
    await createMongodbApplier(db, head).synchronizeModel(modelType);
  }
}

async function catchUpMigration(
  db: Db,
  migration: MigrationDefinition,
  instance: string,
  modelType: string,
): Promise<void> {
  console.log(dim(`  Applying: ${migration.name} (${migration.id})`));
  const startTime = Date.now();
  const record = (status: "applied" | "failed", error?: string) =>
    recordMultiCollectionMigration(
      db,
      instance,
      migration.id,
      status,
      Date.now() - startTime,
      error,
    );
  try {
    const { operations } = migration.migrate(
      migrationBuilder({ schemas: migration.schemas }),
    );
    const relevant = filterOperationsForModelType(operations, modelType);
    if (relevant.length === 0) {
      console.log(dim("    No relevant operations, skipping"));
      await record("applied");
      return;
    }
    console.log(dim(`    Applying ${relevant.length} operation(s)...`));
    await createMongodbApplier(db, migration, {
      currentMigrationId: migration.id,
      onlyInstance: instance,
    }).catchUp(instance, relevant);
    await record("applied");
    console.log(
      green(`    ✓ Applied successfully (${Date.now() - startTime}ms)`),
    );
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.error(red(`    ✗ Failed: ${message}`));
    await record("failed", message);
    throw new Error(`Catch-up failed for ${instance}: ${message}`, {
      cause: error,
    });
  }
}
