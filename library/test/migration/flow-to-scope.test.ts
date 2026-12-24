/**
 * `flowToScope` — the composable primitive for consolidating N collections
 * (a global collection + every instance of a multi-model) into ONE scoped
 * multi-collection, deriving `_scope` per document.
 *
 * The shape covered: global `+leagues` roots
 * become `overview` docs (`_id == scope`), each per-league instance's
 * docs move into the scope, the per-instance `overview` singleton is
 * re-keyed to the scope so it MERGES with the root-derived one, and `system`
 * is re-keyed to a fresh id.
 */
import { test } from "../+harness.ts";
import { assert, assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import {
  getIrreversibleOperations,
  migrationBuilder,
} from "../../src/migration/builder.ts";
import { createMemoryApplier } from "../../src/migration/appliers/memory.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { createEmptyDatabaseState } from "../../src/migration/types.ts";
import * as v from "../../src/schema.ts";

const SCHEMAS = { collections: { "+leagues": { _id: v.string() } } };

function consolidationMigration() {
  return migrationDefinition("001", "consolidate", {
    parent: null,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .flowToScope({
          // global roots → `overview` docs (scope = their own _id)
          from: { kind: "collection", name: "+leagues" },
          into: { collection: "+leagues_scoped" },
          toType: () => "overview",
          scope: (d) => d._id as string,
          source: "consume",
        })
        .flowToScope({
          // each per-league instance's docs → its scope (= instance name)
          from: { kind: "multiModelInstances", model: "league" },
          into: { collection: "+leagues_scoped" },
          scope: (_d, ctx) => ctx.instanceName!,
          map: (d, ctx) =>
            d._type === "overview"
              ? { ...d, _id: ctx.instanceName } // align with root → merge
              : d._type === "system"
                ? { ...d, _id: undefined } // re-key
                : d,
          onConflict: "merge",
          merge: (root, sub) => ({ ...sub, ...root }), // root fields win
          source: "consume",
        })
        .compile(),
  });
}

function seed() {
  const state = createEmptyDatabaseState();
  state.collections["+leagues"] = {
    content: [
      {
        _id: "league:A",
        name: "League A",
        createdBy: "user:1",
        divisions: ["north"],
      },
      { _id: "league:B", name: "League B", createdBy: "user:2" },
    ],
  };
  state.multiModels["league:A"] = {
    modelType: "league",
    content: [
      {
        _id: "overview:0",
        _type: "overview",
        description: "desc A",
        events: [],
      },
      { _id: "player:p1", _type: "player", name: "Alice" },
      { _id: "system:0", _type: "system", version: "1.0" },
    ],
  };
  state.multiModels["league:B"] = {
    modelType: "league",
    content: [
      {
        _id: "overview:0",
        _type: "overview",
        description: "desc B",
        events: [],
      },
      { _id: "player:p2", _type: "player", name: "Bob" },
      { _id: "system:0", _type: "system", version: "1.0" },
    ],
  };
  return state;
}

test("flowToScope: marked irreversible", () => {
  const m = consolidationMigration();
  const ops = m.migrate(migrationBuilder({ schemas: SCHEMAS })).operations;
  assertEquals(getIrreversibleOperations(ops).length, 2);
});

test("flowToScope: consolidates roots + instances, merges singleton, consumes source", async () => {
  const state = seed();
  const m = consolidationMigration();
  const ops = m.migrate(migrationBuilder({ schemas: SCHEMAS })).operations;
  await createMemoryApplier(m).applyMigration(state, ops, "up");

  const scoped = state.scopedMultiCollections["+leagues_scoped"].content;

  // sources consumed (fully — keys removed)
  assertEquals(state.collections["+leagues"], undefined);
  assertEquals(state.multiModels["league:A"], undefined);
  assertEquals(state.multiModels["league:B"], undefined);

  // scope A : ONE merged overview (root name + sub description), id == scope
  const scopeA = scoped.filter((d) => d._scope === "league:A");
  const infosA = scopeA.filter((d) => d._type === "overview");
  assertEquals(infosA.length, 1, "root + sub overview merged into one");
  assertEquals(infosA[0]._id, "league:A");
  assertEquals(infosA[0].name, "League A"); // from root
  assertEquals(infosA[0].description, "desc A"); // from sub
  assertEquals(infosA[0].divisions, ["north"]); // from root
  assert(scopeA.some((d) => d._type === "player" && d.name === "Alice"));
  const sysA = scopeA.filter((d) => d._type === "system");
  assertEquals(sysA.length, 1);
  assert(String(sysA[0]._id).startsWith("system:"), "system re-keyed");
  assert(sysA[0]._id !== "system:0", "system no longer literal");

  // scope B symmetric
  const scopeB = scoped.filter((d) => d._scope === "league:B");
  assertEquals(scopeB.filter((d) => d._type === "overview").length, 1);
  assertEquals(
    scopeB.find((d) => d._type === "overview")!.description,
    "desc B",
  );
  assert(scopeB.some((d) => d._type === "player" && d.name === "Bob"));

  // total: 2 scopes × (1 info + 1 player + 1 system) = 6
  assertEquals(scoped.length, 6);
});

test("flowToScope: onConflict 'error' throws on duplicate target id", async () => {
  const state = createEmptyDatabaseState();
  state.collections["src"] = {
    content: [
      { _id: "x:1", v: 1 },
      { _id: "x:1", v: 2 }, // same id → same (scope,type,id)
    ],
  };
  const m = migrationDefinition("001", "dup", {
    parent: null,
    schemas: { collections: { src: { _id: v.string() } } },
    migrate: (b) =>
      b
        .flowToScope({
          from: { kind: "collection", name: "src" },
          into: { collection: "dst" },
          toType: () => "thing",
          scope: () => "league:Z",
          source: "keep",
        })
        .compile(),
  });
  const ops = m.migrate(
    migrationBuilder({
      schemas: { collections: { src: { _id: v.string() } } },
    }),
  ).operations;

  let threw = false;
  try {
    await createMemoryApplier(m).applyMigration(state, ops, "up");
  } catch (e) {
    threw = e instanceof Error && e.message.includes("conflict");
  }
  assert(threw, "expected onConflict 'error' (default) to throw on duplicate");
});

test("mongodb flowToScope: collection → scoped, merge + consume on a real DB", async () => {
  await withDatabase("flow-to-scope-mongo", async (db) => {
    await db.collection("roots").insertMany([
      { _id: "league:A", name: "League A" },
      { _id: "league:B", name: "League B" },
    ] as never);
    await db.collection("details").insertMany([
      { _id: "league:A", note: "note A" },
      { _id: "league:B", note: "note B" },
    ] as never);

    const S = {
      collections: { roots: { _id: v.string() }, details: { _id: v.string() } },
    };
    const m = migrationDefinition("001", "consolidate", {
      parent: null,
      schemas: S,
      migrate: (b) =>
        b
          .flowToScope({
            from: { kind: "collection", name: "roots" },
            into: { collection: "scoped" },
            toType: () => "info",
            scope: (d) => d._id as string,
            source: "consume",
          })
          .flowToScope({
            from: { kind: "collection", name: "details" },
            into: { collection: "scoped" },
            toType: () => "info",
            scope: (d) => d._id as string,
            onConflict: "merge",
            merge: (existing, incoming) => ({ ...existing, ...incoming }),
            source: "consume",
          })
          .compile(),
    });
    const ops = m.migrate(migrationBuilder({ schemas: S })).operations;
    await createMongodbApplier(db, m, {
      currentMigrationId: m.id,
    }).applyMigration(ops, "up");

    assertEquals(await db.collection("roots").countDocuments(), 0);
    assertEquals(await db.collection("details").countDocuments(), 0);

    const docs = await db
      .collection("scoped")
      .find({} as never)
      .toArray();
    assertEquals(docs.length, 2);
    const a = docs.find((d) => d._scope === "league:A")!;
    assertEquals(a._type, "info");
    assertEquals(String(a._id), "league:A");
    assertEquals((a as { name?: string }).name, "League A"); // from roots
    assertEquals((a as { note?: string }).note, "note A"); // merged from details
  });
});

test("mongodb flowToScope: an empty source still leaves the target, which a rename can take over", async () => {
  await withDatabase("flow-to-scope-empty", async (db) => {
    await db.createCollection("roots");
    const S = { collections: { roots: { _id: v.string() } } };
    const m = migrationDefinition("001", "consolidate-empty", {
      parent: null,
      schemas: S,
      migrate: (b) =>
        b
          .flowToScope({
            from: { kind: "collection", name: "roots" },
            into: { collection: "roots__migrating" },
            toType: () => "info",
            scope: (d) => d._id as string,
            source: "consume",
          })
          .renameCollection("roots__migrating", "scoped")
          .compile(),
    });
    const ops = m.migrate(migrationBuilder({ schemas: S })).operations;

    const state = await createMemoryApplier(m).applyMigration(
      createEmptyDatabaseState(),
      ops,
      "up",
    );
    assert(state.scopedMultiCollections["scoped"] !== undefined);

    await createMongodbApplier(db, m).applyMigration(ops, "up");
    const names = (await db.listCollections({}, { nameOnly: true }).toArray())
      .map((c) => c.name)
      .filter((name) => !name.startsWith("__"));
    assert(names.includes("scoped"), `collections: ${names.join(", ")}`);
    assertEquals(names.includes("roots__migrating"), false);
  });
});
