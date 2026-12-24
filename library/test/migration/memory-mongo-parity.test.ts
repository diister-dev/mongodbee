/**
 * Replay fidelity: the in-memory applier must leave the same physical
 * documents behind as the mongodb applier, so a scenario replayed in memory
 * and written to MongoDB is what a real `migrate` would have produced.
 *
 * Each case seeds the same documents into a memory state and a real database,
 * runs the same operations through both appliers, and compares every physical
 * collection (memory buckets flattened by name, mongodbee bookkeeping docs
 * left out on the Mongo side because the simulation does not model them).
 */
import { BSON, ObjectId } from "mongodb";
import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { migrationBuilder } from "../../src/migration/builder.ts";
import { createMemoryApplier } from "../../src/migration/appliers/memory.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import {
  createEmptyDatabaseState,
  type DatabaseState,
  type MigrationBuilder,
  type MigrationRule,
  type SchemasDefinition,
} from "../../src/migration/types.ts";
import { createMultiCollectionInfo } from "../../src/migration/multicollection-registry.ts";
import * as v from "../../src/schema.ts";

type Doc = Record<string, unknown>;
type FlowContext = { sourceCollection?: string; documentType?: string };

type PhysicalSeed = {
  collections?: Record<string, Doc[]>;
  multiCollections?: Record<string, Doc[]>;
  scopedMultiCollections?: Record<string, Doc[]>;
  multiModels?: Record<string, { modelType: string; content: Doc[] }>;
};

type Outcome =
  | { threw: false; physical: Record<string, Doc[]> }
  | { threw: true };

function cloned(docs: Doc[]): Doc[] {
  return BSON.deserialize(BSON.serialize({ docs })).docs;
}

function canonical(value: unknown): unknown {
  if (value instanceof ObjectId) return { $oid: value.toHexString() };
  if (value instanceof Date) return { $date: value.toISOString() };
  if (Array.isArray(value)) return value.map(canonical);
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value).sort()) {
      const field = (value as Doc)[key];
      if (field !== undefined) out[key] = canonical(field);
    }
    return out;
  }
  return value;
}

function normalise(byName: Record<string, Doc[]>): Record<string, Doc[]> {
  const out: Record<string, Doc[]> = {};
  for (const name of Object.keys(byName).sort()) {
    const docs = byName[name]
      .filter((d) => d._type !== "_information" && d._type !== "_migrations")
      .map((d) => canonical(d) as Doc)
      .sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
    if (docs.length > 0) out[name] = docs;
  }
  return out;
}

function memoryState(seed: PhysicalSeed): DatabaseState {
  const state = createEmptyDatabaseState();
  for (const [name, docs] of Object.entries(seed.collections ?? {})) {
    state.collections[name] = { content: cloned(docs) };
  }
  for (const [name, docs] of Object.entries(seed.multiCollections ?? {})) {
    state.multiCollections[name] = { content: cloned(docs) };
  }
  for (const [name, docs] of Object.entries(
    seed.scopedMultiCollections ?? {},
  )) {
    state.scopedMultiCollections[name] = { content: cloned(docs) };
  }
  for (const [name, inst] of Object.entries(seed.multiModels ?? {})) {
    state.multiModels[name] = {
      modelType: inst.modelType,
      content: cloned(inst.content),
    };
  }
  return state;
}

function physicalOfState(state: DatabaseState): Record<string, Doc[]> {
  const out: Record<string, Doc[]> = {};
  for (const bucket of [
    state.collections,
    state.multiCollections,
    state.scopedMultiCollections,
    state.multiModels,
  ]) {
    for (const [name, coll] of Object.entries(bucket)) {
      (out[name] ??= []).push(...coll.content);
    }
  }
  return normalise(out);
}

async function runParity(
  name: string,
  schemas: SchemasDefinition,
  migrate: (b: MigrationBuilder) => MigrationBuilder,
  seed: PhysicalSeed,
): Promise<{ memory: Outcome; mongo: Outcome }> {
  const migration = migrationDefinition("001", name, {
    parent: null,
    schemas,
    migrate: (b) => migrate(b).compile(),
  });
  const ops: MigrationRule[] = migration.migrate(
    migrationBuilder({ schemas }),
  ).operations;

  let memory: Outcome;
  try {
    const state = memoryState(seed);
    await createMemoryApplier(migration).applyMigration(state, ops, "up");
    memory = { threw: false, physical: physicalOfState(state) };
  } catch {
    memory = { threw: true };
  }

  let mongo: Outcome = { threw: true };
  await withDatabase(`parity-${name}`, async (db) => {
    const inserts: [string, Doc[]][] = [
      ...Object.entries(seed.collections ?? {}),
      ...Object.entries(seed.multiCollections ?? {}),
      ...Object.entries(seed.scopedMultiCollections ?? {}),
      ...Object.entries(seed.multiModels ?? {}).map(
        ([n, inst]) => [n, inst.content] as [string, Doc[]],
      ),
    ];
    for (const [coll, docs] of inserts) {
      await db.createCollection(coll);
      if (docs.length > 0) {
        await db.collection(coll).insertMany(cloned(docs) as never);
      }
    }
    for (const [coll, inst] of Object.entries(seed.multiModels ?? {})) {
      await createMultiCollectionInfo(db, coll, inst.modelType);
    }

    const applier = createMongodbApplier(db, migration, {
      currentMigrationId: migration.id,
    });
    try {
      for (const op of ops) await applier.applyOperation(op);
    } catch {
      mongo = { threw: true };
      return;
    }
    const out: Record<string, Doc[]> = {};
    for (const info of await db.listCollections().toArray()) {
      if (info.name.startsWith("system.")) continue;
      out[info.name] = (await db
        .collection(info.name)
        .find({})
        .toArray()) as Doc[];
    }
    mongo = { threw: false, physical: normalise(out) };
  });

  return { memory, mongo };
}

async function assertParity(
  name: string,
  schemas: SchemasDefinition,
  migrate: (b: MigrationBuilder) => MigrationBuilder,
  seed: PhysicalSeed,
): Promise<Outcome> {
  const { memory, mongo } = await runParity(name, schemas, migrate, seed);
  assertEquals(memory, mongo);
  return mongo;
}

const EXPOSITIONS: Doc[] = [
  {
    _id: "participant:1",
    _type: "participant",
    _scope: "exposition:A",
    notificationSettings: { suppressed: true },
  },
  {
    _id: "participant:2",
    _type: "participant",
    _scope: "exposition:A",
    notificationSettings: { suppressed: false },
  },
  {
    _id: "participant:3",
    _type: "participant",
    _scope: "exposition:B",
    notificationSettings: { suppressed: true },
  },
  {
    _id: "exposition:A",
    _type: "information",
    _scope: "exposition:A",
    notificationSettings: { suppressed: true },
  },
];

const SCOPED_SCHEMAS = { collections: {} } satisfies SchemasDefinition;

for (const source of ["keep", "consume"] as const) {
  test(`parity flowToScope: scoped multi-collection source, where on _type (${source})`, async () => {
    const result = await assertParity(
      `fts-scoped-${source}`,
      SCOPED_SCHEMAS,
      (b) =>
        b.flowToScope({
          from: {
            kind: "collection",
            name: "+expositions",
            where: {
              _type: "participant",
              "notificationSettings.suppressed": true,
            },
          },
          into: { collection: "+notifications" },
          scope: (d: Doc) => d._scope as string,
          toType: () => "suppression",
          map: (d: Doc, ctx: FlowContext) => ({
            participantId: d._id,
            origin: ctx.sourceCollection,
          }),
          source,
        }),
      { scopedMultiCollections: { "+expositions": EXPOSITIONS } },
    );
    assertEquals(
      result.threw ? -1 : result.physical["+notifications"]?.length,
      2,
    );
  });
}

test("parity flowToScope: of an instance's types, only the bookkeeping ones stay behind", async () => {
  const result = await assertParity(
    "fts-instance-underscore",
    SCOPED_SCHEMAS,
    (b) =>
      b.flowToScope({
        from: { kind: "multiModelInstances", model: "shop" },
        into: { collection: "+shops" },
        scope: () => "shop:1",
        source: "keep",
      }),
    {
      multiModels: {
        "shop:1": {
          modelType: "shop",
          content: [
            { _id: "item:1", _type: "item", n: 1 },
            { _id: "_audit:1", _type: "_audit", n: 2 },
          ],
        },
      },
    },
  );
  assertEquals(result.threw ? -1 : result.physical["+shops"]?.length, 2);
});

test("parity flowToScope: whole multi-collection consumed by name", async () => {
  await assertParity(
    "fts-multi-whole",
    SCOPED_SCHEMAS,
    (b) =>
      b.flowToScope({
        from: { kind: "collection", name: "catalog" },
        into: { collection: "+scoped" },
        scope: () => "exposition:A",
        source: "consume",
      }),
    {
      multiCollections: {
        catalog: [
          { _id: "item:1", _type: "item", n: 1 },
          { _id: "tag:1", _type: "tag", label: "x" },
        ],
      },
    },
  );
});

test("parity flowToScope: multiCollectionType read from a scoped collection", async () => {
  await assertParity(
    "fts-type-scoped",
    SCOPED_SCHEMAS,
    (b) =>
      b.flowToScope({
        from: {
          kind: "multiCollectionType",
          collectionName: "+legacy",
          documentType: "participant",
        },
        into: { collection: "+scoped" },
        scope: (d: Doc) => d._scope as string,
        map: (d: Doc, ctx: FlowContext) => ({ ...d, from: ctx.documentType }),
        source: "consume",
      }),
    { scopedMultiCollections: { "+legacy": EXPOSITIONS } },
  );
});

const WIDGETS = {
  collections: {
    widgets: {
      _id: v.string(),
      n: v.number(),
      label: v.optional(v.string(), "none"),
    },
    copies: { _id: v.string(), n: v.number() },
  },
} satisfies SchemasDefinition;

test("parity createCollection: an existing collection keeps its documents", async () => {
  await assertParity(
    "create-existing",
    WIDGETS,
    (b) => b.createCollection("widgets").end(),
    { collections: { widgets: [{ _id: "w:1", n: 1, label: "a" }] } },
  );
});

test("parity seed: schema defaults are applied and an existing _id is replaced", async () => {
  await assertParity(
    "seed-defaults",
    WIDGETS,
    (b) =>
      b
        .collection("widgets")
        .seed([
          { _id: "w:1", n: 1 },
          { _id: "w:2", n: 2, label: "two" },
        ])
        .end(),
    { collections: { widgets: [{ _id: "w:1", n: 0, label: "old" }] } },
  );
});

test("parity transform: a transform that drops _id keeps the document's _id", async () => {
  await assertParity(
    "transform-id",
    WIDGETS,
    (b) =>
      b
        .collection("widgets")
        .transform({
          up: ({ _id, ...rest }: Doc) => ({ ...rest, n: Number(rest.n) + 1 }),
          down: (d: Doc) => d,
        })
        .end(),
    {
      collections: {
        widgets: [
          { _id: "w:1", n: 1, label: "a" },
          { _id: "w:2", n: 2, label: "b" },
        ],
      },
    },
  );
});

test("parity transform: a transform that deletes _id from the document it is given keeps the stored _id", async () => {
  const outcome = await assertParity(
    "transform-delete-id",
    { collections: { items: { label: v.string() } } },
    (b) =>
      b
        .collection("items")
        .transform({
          up: (doc) => {
            const edited = doc as Doc;
            edited.label = `new ${String(edited.label)}`;
            delete edited._id;
            return edited;
          },
          down: (doc) => doc,
        })
        .end(),
    { collections: { items: [{ _id: "item:1", label: "a" }] } },
  );
  assertEquals(outcome, {
    threw: false,
    physical: { items: [{ _id: "item:1", label: "new a" }] },
  });
});

test("parity transform: a transform that rewrites _id in place fails on both sides", async () => {
  const outcome = await assertParity(
    "transform-edit-id",
    { collections: { items: { label: v.string() } } },
    (b) =>
      b
        .collection("items")
        .transform({
          up: (doc) => {
            const edited = doc as Doc;
            edited._id = `renamed:${String(edited._id)}`;
            return edited;
          },
          down: (doc) => doc,
        })
        .end(),
    { collections: { items: [{ _id: "item:1", label: "a" }] } },
  );
  assertEquals(outcome, { threw: true });
});

test("parity flow: flowing the same documents twice upserts on the target id", async () => {
  await assertParity(
    "flow-twice",
    WIDGETS,
    (b) =>
      b
        .flow({
          from: { collection: "widgets" },
          into: { collection: "copies" },
          map: (d: Doc) => ({ n: d.n }),
          source: "keep",
        })
        .flow({
          from: { collection: "widgets" },
          into: { collection: "copies" },
          map: (d: Doc) => ({ n: d.n }),
          source: "keep",
        }),
    {
      collections: {
        widgets: [{ _id: "w:1", n: 1, label: "a" }],
        copies: [],
      },
    },
  );
});

test("parity renameCollection: a missing source fails on both sides", async () => {
  const outcome = await assertParity(
    "rename-missing",
    WIDGETS,
    (b) => b.renameCollection("ghost", "widgets2"),
    { collections: { widgets: [{ _id: "w:1", n: 1, label: "a" }] } },
  );
  assertEquals(outcome.threw, true);
});

test("parity renameCollection: an existing target without dropTarget fails on both sides", async () => {
  const outcome = await assertParity(
    "rename-target-exists",
    WIDGETS,
    (b) => b.renameCollection("widgets", "copies"),
    {
      collections: {
        widgets: [{ _id: "w:1", n: 1, label: "a" }],
        copies: [{ _id: "c:1", n: 9 }],
      },
    },
  );
  assertEquals(outcome.threw, true);
});

test("parity markMultiModelType: a multi-collection becomes an instance its next operation reaches", async () => {
  const schemas = {
    collections: {},
    multiModels: {
      exposition: { participant: { _id: v.string(), name: v.string() } },
    },
  } satisfies SchemasDefinition;
  await assertParity(
    "mark-multi",
    schemas,
    (b) =>
      b
        .markMultiModelType("exposition:A", "exposition")
        .type("participant")
        .transform({
          up: (d: Doc) => ({ ...d, name: String(d.name).toUpperCase() }),
          down: (d: Doc) => d,
        })
        .end()
        .end(),
    {
      multiCollections: {
        "exposition:A": [
          { _id: "participant:1", _type: "participant", name: "ann" },
        ],
      },
    },
  );
});

test("parity markMultiModelType: a missing collection is created as an empty instance on both sides", async () => {
  const schemas = {
    collections: {},
    multiModels: {
      exposition: { participant: { _id: v.string(), name: v.string() } },
    },
  } satisfies SchemasDefinition;
  const outcome = await assertParity(
    "mark-missing",
    schemas,
    (b) => b.markMultiModelType("exposition:Z", "exposition").end(),
    {},
  );
  assertEquals(outcome.threw, false);
});

test("parity where: null matches a missing field, a scalar matches an array element", async () => {
  const schemas = {
    collections: {
      rows: {
        _id: v.string(),
        tags: v.optional(v.array(v.string())),
        archivedAt: v.optional(v.nullable(v.string())),
      },
    },
  } satisfies SchemasDefinition;
  await assertParity(
    "where-null-array",
    schemas,
    (b) =>
      b
        .collection("rows")
        .deleteWhere({ archivedAt: null })
        .deleteWhere({ tags: "x" })
        .end(),
    {
      collections: {
        rows: [
          { _id: "r:1", archivedAt: "2024-01-01", tags: ["x", "y"] },
          { _id: "r:2", archivedAt: "2024-01-01", tags: ["y"] },
          { _id: "r:3", archivedAt: "2024-01-01" },
          { _id: "r:4", archivedAt: null },
          { _id: "r:5" },
        ],
      },
    },
  );
});

test("parity where: $in and $ne on an array field and on a missing field", async () => {
  const schemas = {
    collections: {
      rows: { _id: v.string(), tags: v.optional(v.array(v.string())) },
    },
  } satisfies SchemasDefinition;
  await assertParity(
    "where-in-ne",
    schemas,
    (b) =>
      b
        .flowToScope({
          from: {
            kind: "collection",
            name: "rows",
            where: { tags: { $in: ["x", null] } },
          },
          into: { collection: "+in" },
          scope: () => "s",
          toType: () => "row",
          source: "keep",
        })
        .flowToScope({
          from: {
            kind: "collection",
            name: "rows",
            where: { tags: { $ne: "y" } },
          },
          into: { collection: "+ne" },
          scope: () => "s",
          toType: () => "row",
          source: "keep",
        }),
    {
      collections: {
        rows: [
          { _id: "r:1", tags: ["x", "y"] },
          { _id: "r:2", tags: ["y"] },
          { _id: "r:3", tags: [] },
          { _id: "r:4" },
        ],
      },
    },
  );
});

for (const source of ["keep", "consume"] as const) {
  test(`parity flowToScope: an empty source still creates the target a rename then moves (${source})`, async () => {
    const outcome = await assertParity(
      `fts-empty-rename-${source}`,
      SCOPED_SCHEMAS,
      (b) =>
        b
          .flowToScope({
            from: { kind: "collection", name: "rows" },
            into: { collection: "+staging" },
            scope: () => "s",
            toType: () => "row",
            source,
          })
          .renameCollection("+staging", "+rows"),
      { collections: { rows: [] } },
    );
    assertEquals(outcome.threw, false);
  });
}

test("parity flow: an empty source into a declared target then a rename", async () => {
  const outcome = await assertParity(
    "flow-empty-rename",
    WIDGETS,
    (b) =>
      b
        .flow({
          from: { collection: "widgets" },
          into: { collection: "copies" },
          map: (d: Doc) => ({ n: d.n }),
          source: "keep",
        })
        .renameCollection("copies", "copies2"),
    { collections: { widgets: [], copies: [] } },
  );
  assertEquals(outcome.threw, false);
});

test("parity renameType of instances: a new _id already taken fails on both sides", async () => {
  const outcome = await assertParity(
    "rename-taken-id",
    {
      multiModels: {
        shop: { product: { _id: v.string(), label: v.string() } },
      },
    },
    (b) => b.multiModelInstances("shop").renameType("item", "product").end(),
    {
      multiModels: {
        "shop:1": {
          modelType: "shop",
          content: [
            { _id: "item:1", _type: "item", label: "a" },
            { _id: "product:1", _type: "product", label: "b" },
          ],
        },
      },
    },
  );
  assertEquals(outcome, { threw: true });
});

const VALUES = v.object({ value: v.any() }).entries;

function deletedBy(where: Doc, values: readonly unknown[]) {
  return [
    `delete-${JSON.stringify(values).length}-${Object.keys(where).join()}`,
    { collections: { items: VALUES } },
    (b: MigrationBuilder) => b.collection("items").deleteWhere(where).end(),
    {
      collections: {
        items: values.map((value, i) => ({ _id: `item:${i}`, value })),
      },
    },
  ] as const;
}

const ID = new ObjectId("65f000000000000000000001");
const LATER_ID = new ObjectId("65f000000000000000000002");

for (const [label, where, values, kept] of [
  ["a regular expression", { value: /^te/i }, ["Test", "prod", ["x", "te"]], 1],
  ["$in with a regular expression", { value: { $in: [/^te/] } }, ["te", 1], 1],
  ["an undefined operand", { value: undefined }, [null, 1], 1],
  ["$gte null", { value: { $gte: null } }, [null, 1], 1],
  ["an ObjectId bound", { value: { $gt: ID } }, [ID, LATER_ID], 1],
  ["a boolean bound", { value: { $gt: false } }, [true, false], 1],
  [
    "an embedded document whose fields are in another order",
    { value: { a: 1, b: 2 } },
    [
      { a: 1, b: 2 },
      { b: 2, a: 1 },
    ],
    1,
  ],
] as const) {
  test(`parity where: ${label}`, async () => {
    const outcome = await assertParity(...deletedBy(where, values));
    assertEquals(
      outcome.threw ? undefined : outcome.physical.items?.length,
      kept,
    );
  });
}

for (const [label, by, items, kept] of [
  [
    "numeric ids are ordered as numbers",
    ["value"],
    [
      { _id: 9, value: "same" },
      { _id: 10, value: "same" },
    ],
    [{ _id: 10, value: "same" }],
  ],
  [
    "a date is not the string it prints as",
    ["value"],
    [
      { _id: 1, value: new Date(0) },
      { _id: 2, value: new Date(0).toISOString() },
    ],
    undefined,
  ],
  [
    "a path through an array",
    ["lines.sku"],
    [
      { _id: 1, lines: [{ sku: "a" }] },
      { _id: 2, lines: [{ sku: "a" }] },
    ],
    [{ _id: 2, lines: [{ sku: "a" }] }],
  ],
] as [string, string[], Doc[], Doc[] | undefined][]) {
  test(`parity dedupe: ${label}`, async () => {
    const outcome = await assertParity(
      `dedupe-${label}`,
      { collections: { items: VALUES } },
      (b) => b.collection("items").dedupe({ by, keep: "last" }).end(),
      { collections: { items } },
    );
    assertEquals(outcome, {
      threw: false,
      physical: { items: (kept ?? items).map((doc) => canonical(doc) as Doc) },
    });
  });
}
