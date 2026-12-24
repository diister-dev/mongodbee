/**
 * The simulation is what tells a developer that a migration is safe: random
 * migrations on random documents must leave the same documents through both
 * appliers, or be refused by both. A failure prints the seed that replays it;
 * MONGODBEE_DIFFERENTIAL_CASES and MONGODBEE_DIFFERENTIAL_SEED widen the run.
 */
import process from "node:process";
import { BSON, ObjectId } from "mongodb";
import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import type { Db } from "../../src/mongodb.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { createMemoryApplier } from "../../src/migration/appliers/memory.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import {
  createEmptyDatabaseState,
  type MigrationRule,
} from "../../src/migration/types.ts";
import * as v from "../../src/schema.ts";

type Doc = Record<string, unknown>;
type Contents = Record<string, Doc[]>;

const CASES = Number(process.env.MONGODBEE_DIFFERENTIAL_CASES ?? 24);
const FIRST_SEED = Number(process.env.MONGODBEE_DIFFERENTIAL_SEED ?? 1);
const PLAIN = ["items", "archive"];
const SCOPED = ["+left", "+right"];

function randomSource(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = Math.imul(state ^ (state >>> 15), state | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
}

function scenario(seed: number): {
  contents: Contents;
  operations: MigrationRule[];
} {
  const random = randomSource(seed);
  const pick = <T>(choices: readonly T[]): T =>
    choices[Math.floor(random() * choices.length)];
  const id = (n: number) => new ObjectId(String(n).padStart(24, "0"));
  const value = () =>
    pick<unknown>([
      null,
      1,
      2,
      10,
      "a",
      "B",
      "",
      true,
      false,
      new Date(1000),
      new Date(1000).toISOString(),
      id(1),
      id(2),
      [],
      ["a", 1],
      [{ y: 1 }, { y: 2 }],
      [{ y: 1 }],
      { y: 1, z: 2 },
      { z: 2, y: 1 },
      { y: null },
    ]);
  const fields = (): Doc => ({
    ...(random() < 0.8 && { x: value() }),
    ...(random() < 0.8 && { k: value() }),
  });
  const bound = () =>
    pick<unknown>([null, 1, 2, "a", true, new Date(1000), id(1)]);
  const condition = (): unknown =>
    pick([
      value,
      () => /a/i,
      () => ({ $ne: value() }),
      () => ({ $in: [value(), value()] }),
      () => ({ $nin: [value(), value()] }),
      () => ({ $exists: random() < 0.5 }),
      () => ({ [pick(["$gt", "$gte", "$lt", "$lte"])]: bound() }),
    ])();
  const where = (): Doc => ({ [pick(["x", "k", "x.y", "_id"])]: condition() });
  const up = pick<(doc: Doc) => Doc>([
    (doc) => ({ ...doc, n: 1 }),
    ({ _id, ...rest }) => ({ ...rest, n: 2 }),
    (doc) => {
      delete doc._id;
      doc.n = 3;
      return doc;
    },
    (doc) => {
      doc._id = `new:${String(doc._id)}`;
      return doc;
    },
  ]);
  const by = () => pick([["x"], ["x.y"], ["x", "k"]]);
  const keep = () => pick(["first", "last"] as const);
  const disposition = () => pick(["keep", "consume"] as const);

  const operation = (): MigrationRule =>
    pick<() => MigrationRule>([
      () => ({
        type: "transform_collection",
        collectionName: "items",
        schema: {},
        up,
        down: (doc) => doc,
      }),
      () => ({
        type: "delete_collection_documents",
        collectionName: "items",
        where: where(),
      }),
      () => ({
        type: "dedupe_collection_documents",
        collectionName: "items",
        by: by(),
        keep: keep(),
      }),
      () => ({
        type: "dedupe_scoped_multicollection_documents",
        collectionName: "+left",
        documentType: "a",
        by: by(),
        keep: keep(),
      }),
      () => ({
        type: "delete_scoped_multicollection_documents",
        collectionName: "+left",
        documentType: "a",
        where: where(),
      }),
      () => ({
        type: "flow",
        from: { collection: "items", where: where() },
        into: { collection: "archive" },
        map: (doc) => ({ ...doc }),
        targetIdSchema: v.string(),
        sourceDisposition: disposition(),
      }),
      () => ({
        type: "move_scoped_multicollection_type",
        collectionName: "+left",
        documentType: "a",
        into: { collection: "+right" },
      }),
    ])();

  // Last: consumed whole, its source is gone for any operation after it.
  const consolidation = (): MigrationRule => ({
    type: "flow_to_scope",
    from: { kind: "collection", name: "items" },
    into: { collection: "+right" },
    scope: () => "tenant:1",
    toType: () => "a",
    onConflict: pick(["error", "skip", "merge"] as const),
    sourceDisposition: disposition(),
  });

  return {
    contents: {
      items: [1, 9, 10, "item:1", "item:2", id(7), id(8)].map((_id) => ({
        _id,
        ...fields(),
      })),
      archive: [],
      "+left": Array.from({ length: 6 }, (_, i) => ({
        _id: `doc:${i}`,
        _type: pick(["a", "b"]),
        _scope: pick(["tenant:1", "tenant:2"]),
        ...fields(),
      })),
      "+right": [],
    },
    operations: [operation(), operation(), pick([operation, consolidation])()],
  };
}

function cloned(docs: readonly Doc[]): Doc[] {
  return BSON.deserialize(BSON.serialize({ docs })).docs;
}

function comparable(contents: Contents): Record<string, string[]> {
  return Object.fromEntries(
    Object.keys(contents)
      .sort()
      .filter((name) => contents[name].length > 0)
      .map((name) => [
        name,
        contents[name]
          .map((doc) =>
            BSON.EJSON.stringify(
              Object.fromEntries(
                Object.keys(doc)
                  .sort()
                  .map((key) => [key, doc[key]]),
              ),
            ),
          )
          .sort(),
      ]),
  );
}

type Outcome = Record<string, string[]> | "refused";

async function outcomeOf(work: () => Promise<Contents>): Promise<Outcome> {
  try {
    return comparable(await work());
  } catch {
    return "refused";
  }
}

function migrationOf(seed: number) {
  return migrationDefinition(`case-${seed}`, "differential", {
    parent: null,
    schemas: { collections: {} },
    migrate: (b) => b.compile(),
  });
}

function simulated(seed: number): Promise<Outcome> {
  return outcomeOf(async () => {
    const { contents, operations } = scenario(seed);
    const state = createEmptyDatabaseState();
    for (const name of PLAIN) {
      state.collections[name] = { content: cloned(contents[name]) };
    }
    for (const name of SCOPED) {
      state.scopedMultiCollections[name] = { content: cloned(contents[name]) };
    }
    const end = await createMemoryApplier(migrationOf(seed)).applyMigration(
      state,
      operations,
      "up",
    );
    return Object.fromEntries(
      [end.collections, end.scopedMultiCollections].flatMap((bucket) =>
        Object.entries(bucket).map(([name, { content }]) => [name, content]),
      ),
    );
  });
}

async function migrated(db: Db, seed: number): Promise<Outcome> {
  const { contents, operations } = scenario(seed);
  await db.dropDatabase();
  for (const [name, docs] of Object.entries(contents)) {
    await db.createCollection(name);
    if (docs.length > 0) {
      await db.collection(name).insertMany(cloned(docs));
    }
  }
  return await outcomeOf(async () => {
    await createMongodbApplier(db, migrationOf(seed), {
      batchSize: 2,
    }).applyMigration(operations, "up");
    const names = (await db.listCollections().toArray()).map((c) => c.name);
    const end: Contents = {};
    for (const name of names) {
      end[name] = await db.collection(name).find({}).toArray();
    }
    return end;
  });
}

test({
  name: "random migrations end the same in the simulation and in MongoDB",
  timeout: 60_000 + CASES * 1_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      for (let seed = FIRST_SEED; seed < FIRST_SEED + CASES; seed++) {
        const operations = scenario(seed).operations.map(({ type }) => type);
        assertEquals(
          await simulated(seed),
          await migrated(db, seed),
          `seed ${seed}: ${operations.join(", ")}`,
        );
      }
    });
  },
});
