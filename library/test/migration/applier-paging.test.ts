import { ObjectId } from "mongodb";
import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import type { Db } from "../../src/mongodb.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { migrationBuilder } from "../../src/migration/builder.ts";
import type {
  MigrationBuilder,
  SchemasDefinition,
} from "../../src/migration/types.ts";
import * as v from "../../src/schema.ts";

type Doc = Record<string, unknown>;

const SCHEMAS = {
  collections: {
    items: { label: v.string() },
    archive: { label: v.string() },
  },
} satisfies SchemasDefinition;

const MIXED_IDS = [
  1,
  2,
  3,
  "item:1",
  "item:2",
  "item:3",
  new ObjectId("65f000000000000000000001"),
  new ObjectId("65f000000000000000000002"),
  new ObjectId("65f000000000000000000003"),
];

async function up(
  db: Db,
  migrate: (b: MigrationBuilder) => MigrationBuilder,
): Promise<void> {
  const migration = migrationDefinition("001", "paging", {
    parent: null,
    schemas: SCHEMAS,
    migrate: (b) => migrate(b).compile(),
  });
  const { operations } = migration.migrate(
    migrationBuilder({ schemas: SCHEMAS }),
  );
  await createMongodbApplier(db, migration, { batchSize: 2 }).applyMigration(
    operations,
    "up",
  );
}

async function seedMixedIds(db: Db): Promise<void> {
  await db
    .collection<{ _id: unknown; label: string }>("items")
    .insertMany(
      MIXED_IDS.map((_id) => ({ _id, label: `of ${String(_id)}` })) as never,
    );
}

test("applier paging: a transform reaches every document of a collection whose ids are of several types", async (t) => {
  await withDatabase(t.name, async (db) => {
    await seedMixedIds(db);
    await up(db, (b) =>
      b
        .collection("items")
        .transform({
          up: (doc: Doc) => ({ ...doc, label: "seen" }),
          down: (doc: Doc) => doc,
        })
        .end(),
    );
    assertEquals(
      await db.collection("items").countDocuments({ label: "seen" }),
      MIXED_IDS.length,
    );
  });
});

for (const source of ["keep", "consume"] as const) {
  test(`applier paging: a flow with source ${source} copies every document of a collection whose ids are of several types`, async (t) => {
    await withDatabase(t.name, async (db) => {
      await seedMixedIds(db);
      await up(db, (b) =>
        b.flow({
          from: { collection: "items" },
          into: { collection: "archive" },
          map: (doc: Doc) => ({ label: doc.label }),
          source,
        }),
      );
      const copied = await db.collection("archive").find({}).toArray();
      assertEquals(
        copied.map((doc) => doc.label).sort(),
        MIXED_IDS.map((id) => `of ${String(id)}`).sort(),
      );
    });
  });
}
