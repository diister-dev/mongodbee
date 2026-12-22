import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import type { Db } from "../../src/mongodb.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { migrationBuilder } from "../../src/migration/builder.ts";
import type { MigrationDefinition } from "../../src/migration/types.ts";
import { discoverMultiCollectionInstances } from "../../src/migration/multicollection-registry.ts";
import { getValidatorSuspension } from "../../src/migration/validator-guard.ts";
import * as v from "../../src/schema.ts";

type Doc = Record<string, unknown>;

async function run(
  db: Db,
  migration: MigrationDefinition,
  direction: "up" | "down",
): Promise<void> {
  const { operations } = migration.migrate(
    migrationBuilder({
      schemas: migration.schemas,
      parentSchemas: migration.parent?.schemas,
    }),
  );
  await createMongodbApplier(db, migration, {
    currentMigrationId: migration.id,
  }).applyMigration(operations, direction);
}

async function validationLevel(db: Db, name: string): Promise<unknown> {
  const [info] = await db.listCollections({ name }).toArray();
  return (info as { options?: Doc } | undefined)?.options?.validationLevel;
}

const BASE = migrationDefinition("2026_01_01_0900_BASE@base", "base", {
  parent: null,
  schemas: { collections: { people: { age: v.string() } } },
  migrate: (b) => b.createCollection("people").end().compile(),
});

const toNumber = (doc: Doc) => ({ ...doc, age: Number(doc.age) });
const toText = (doc: Doc) => ({ ...doc, age: String(doc.age) });

const RENAME = migrationDefinition("2026_01_02_0900_RENAME@rename", "rename", {
  parent: BASE,
  schemas: { collections: { persons: { age: v.number() } } },
  migrate: (b) =>
    b
      .renameCollection("people", "persons")
      .collection("persons")
      .transform({ up: toNumber, down: toText })
      .end()
      .compile(),
});

test("applyMigration: a collection renamed then transformed is migrated and rolled back under its validators", async (t) => {
  await withDatabase(t.name, async (db) => {
    await run(db, BASE, "up");
    const people = db.collection<{ _id: string; age: unknown }>("people");
    const persons = db.collection<{ _id: string; age: unknown }>("persons");
    await people.insertOne({ _id: "p:1", age: "42" });

    await run(db, RENAME, "up");
    assertEquals(await persons.find({}).toArray(), [{ _id: "p:1", age: 42 }]);
    assertEquals(await validationLevel(db, "persons"), "strict");

    await run(db, RENAME, "down");
    assertEquals(await people.find({}).toArray(), [{ _id: "p:1", age: "42" }]);
    assertEquals(await validationLevel(db, "people"), "strict");
  });
});

const CREATE = migrationDefinition("2026_01_02_0900_CREATE@create", "create", {
  parent: BASE,
  schemas: {
    collections: { people: { age: v.string() }, adults: { age: v.number() } },
  },
  migrate: (b) =>
    b
      .createCollection("adults")
      .end()
      .flow({
        from: { collection: "people" },
        into: { collection: "adults" },
        map: (doc: Doc) => ({ age: doc.age }),
      })
      .collection("adults")
      .transform({ up: toNumber, down: toText })
      .end()
      .compile(),
});

test("applyMigration: a collection created, filled then transformed in one migration is migrated and rolled back", async (t) => {
  await withDatabase(t.name, async (db) => {
    await run(db, BASE, "up");
    const people = db.collection<{ _id: string; age: unknown }>("people");
    await people.insertOne({ _id: "p:1", age: "42" });
    await run(db, CREATE, "up");
    assertEquals(await db.collection("adults").countDocuments({ age: 42 }), 1);
    await run(db, CREATE, "down");
    assertEquals(
      (await db.listCollections().toArray()).map((info) => info.name),
      ["people"],
    );
  });
});

const EVENTS = migrationDefinition("2026_01_01_0900_EVENTS@events", "events", {
  parent: null,
  schemas: { multiCollections: { visits: { visit: { count: v.string() } } } },
  migrate: (b) => b.createMultiCollection("visits").end().compile(),
});

const ADOPT = migrationDefinition("2026_01_02_0900_ADOPT@adopt", "adopt", {
  parent: EVENTS,
  schemas: { multiModels: { log: { visit: { count: v.number() } } } },
  migrate: (b) =>
    b
      .markMultiModelType("visits", "log")
      .type("visit")
      .transform({
        up: (doc: Doc) => ({ ...doc, count: [Number(doc.count)] }),
        down: (doc: Doc) => ({ ...doc, count: String(doc.count) }),
      })
      .transform({
        up: ({ count, ...doc }: Doc) => ({ ...doc, count: Number(count) }),
        down: ({ count, ...doc }: Doc) => ({ ...doc, count: [count] }),
      })
      .end()
      .end()
      .compile(),
});

test("applyMigration: a collection adopted as an instance then transformed is migrated and rolled back", async (t) => {
  await withDatabase(t.name, async (db) => {
    await run(db, EVENTS, "up");
    const log = db.collection<{ _id: string; _type: string; count: unknown }>(
      "visits",
    );
    await log.insertOne({ _id: "visit:1", _type: "visit", count: "3" });
    await run(db, ADOPT, "up");
    assertEquals((await log.findOne({ _id: "visit:1" }))?.count, 3);
    assertEquals(await validationLevel(db, "visits"), "strict");
    await run(db, ADOPT, "down");
    assertEquals((await log.findOne({ _id: "visit:1" }))?.count, "3");
    assertEquals(await validationLevel(db, "visits"), "strict");
  });
});

const LOG_MODEL = { log: { visit: { count: v.string() } } };

const MODEL = migrationDefinition("2026_01_01_0900_MODEL@model", "model", {
  parent: null,
  schemas: { multiModels: LOG_MODEL },
  migrate: (b) => b.compile(),
});

const REGISTER = migrationDefinition("2026_01_02_0900_REG@reg", "register", {
  parent: MODEL,
  schemas: { multiModels: LOG_MODEL },
  migrate: (b) => b.markMultiModelType("log:1", "log").end().compile(),
});

test("applyMigration: a collection holding data under an instance name can be registered, and unregistered by the rollback", async (t) => {
  await withDatabase(t.name, async (db) => {
    const log = db.collection<{ _id: string; _type: string; count: string }>(
      "log:1",
    );
    await log.insertOne({ _id: "visit:1", _type: "visit", count: "3" });
    await run(db, REGISTER, "up");
    assertEquals(await discoverMultiCollectionInstances(db, "log"), ["log:1"]);
    await run(db, REGISTER, "down");
    assertEquals(await log.find({}).toArray(), [
      { _id: "visit:1", _type: "visit", count: "3" },
    ]);
  });
});

const ARCHIVE = migrationDefinition("2026_01_02_0900_ARCH@arch", "archive", {
  parent: BASE,
  schemas: { collections: {} },
  migrate: (b) => b.renameCollection("people", "people_old").compile(),
});

for (const level of ["strict", "moderate"] as const) {
  test(`applyMigration: a collection renamed to a name the schemas do not declare keeps validating at level ${level}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      await run(db, BASE, "up");
      await db.command({ collMod: "people", validationLevel: level });
      await run(db, ARCHIVE, "up");
      assertEquals(await validationLevel(db, "people_old"), level);
      assertEquals(await getValidatorSuspension(db), null);
    });
  });
}
