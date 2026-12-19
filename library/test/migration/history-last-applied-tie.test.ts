import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import { ObjectId } from "mongodb";
import {
  getCurrentState,
  getLastAppliedMigration,
  getMigrationOperationsCollection,
  type MigrationOperation,
  recordOperation,
} from "../../src/migration/history.ts";

// One `migrate` run applies its migrations back to back, so several land on
// the same executedAt millisecond. The last applied one used to be whichever
// the state Map yielded first among the tie — and `rollback` reverts the last
// applied one. Ids carry the chain order and must break the tie.

const FIRST = "2026_09_10_2230_6Q3EA9AAAA@first";
const SECOND = "2026_09_10_2230_6Q3EAEBJN2@second";
const THIRD = "2026_09_10_2230_6Q3EARD78Q@third";

function applied(
  migrationId: string,
  executedAt: Date,
): Omit<MigrationOperation, "_id"> {
  return {
    migrationId,
    migrationName: migrationId.split("@")[1] ?? migrationId,
    operation: "applied",
    executedAt,
    status: "success",
    mongodbeeVersion: "test",
  };
}

test("getLastAppliedMigration: same-millisecond applies resolve to the latest id", async () => {
  await withDatabase("history-tie-same-ms", async (db) => {
    const at = new Date("2026-09-10T22:30:00.000Z");
    // Inserted latest-first so that insertion order alone would pick THIRD's
    // predecessor if the tie were left to the Map.
    await getMigrationOperationsCollection(db).insertMany([
      applied(THIRD, at),
      applied(FIRST, at),
      applied(SECOND, at),
    ]);

    const last = await getLastAppliedMigration(db);
    assertEquals(last?.migrationId, THIRD);
  });
});

test("getLastAppliedMigration: a later execution still wins over a later id", async () => {
  await withDatabase("history-tie-later-execution", async (db) => {
    // SECOND was rolled back and re-applied after THIRD: it is the one to
    // revert next, whatever its id says.
    await getMigrationOperationsCollection(db).insertMany([
      applied(THIRD, new Date("2026-09-10T22:30:00.000Z")),
      applied(SECOND, new Date("2026-09-10T22:31:00.000Z")),
    ]);

    const last = await getLastAppliedMigration(db);
    assertEquals(last?.migrationId, SECOND);
  });
});

test("getLastAppliedMigration: a migration applied from a machine whose clock is behind is still the last one", async () => {
  await withDatabase("history-clock-behind", async (db) => {
    await recordOperation(db, SECOND, "second", "applied");
    const RealDate = Date;
    const behind = RealDate.now() - 60 * 60 * 1000;
    class LateDate extends RealDate {
      constructor(...args: unknown[]) {
        if (args.length === 0) super(behind);
        // @ts-expect-error forwarding Date's overloads as they came
        else super(...args);
      }
    }
    globalThis.Date = LateDate as DateConstructor;
    try {
      await recordOperation(db, THIRD, "third", "applied");
    } finally {
      globalThis.Date = RealDate;
    }

    const last = await getLastAppliedMigration(db);
    assertEquals(last?.migrationId, THIRD);
  });
});

test("getCurrentState: two operations of one migration in the same millisecond are read in _id order, not storage order", async () => {
  await withDatabase("history-same-ms-one-migration", async (db) => {
    const at = new Date("2026-09-10T22:30:00.000Z");
    const appliedFirst = new ObjectId("66e0c8a80000000000000001");
    const revertedAfter = new ObjectId("66e0c8a80000000000000002");
    await getMigrationOperationsCollection(db).insertMany([
      { _id: revertedAfter, ...applied(THIRD, at), operation: "reverted" },
      { _id: appliedFirst, ...applied(THIRD, at) },
    ]);

    const state = (await getCurrentState(db)).get(THIRD);
    assertEquals(state?.status, "reverted");
  });
});
