import { test } from "../+harness.ts";
import { assert, assertEquals, assertThrows } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { migrationBuilder } from "../../src/migration/builder.ts";
import { createMemoryApplier } from "../../src/migration/appliers/memory.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { createEmptyDatabaseState } from "../../src/migration/types.ts";
import { refId } from "../../src/ids.ts";
import { withIndex } from "../../src/indexes.ts";
import { defineType } from "../../src/type-definition.ts";
import { from } from "../../src/computed.ts";
import * as v from "../../src/schema.ts";

const LEAGUE_A = "league:leagaaaaa01";
const LEAGUE_B = "league:leagbbbbb02";

const membership = {
  playerId: withIndex(v.string()),
  clubId: v.string(),
  status: v.picklist(["active", "withdrawn"]),
};

const player = { name: v.string() };

const BEFORE = {
  collections: {},
  scopedMultiCollections: {
    league: {
      scope: refId("league"),
      types: { player, membership },
    },
  },
};

const AFTER = {
  collections: {},
  scopedMultiCollections: {
    league: {
      scope: refId("league"),
      types: {
        player: defineType({
          schema: v.object(player),
          computed: {
            clubIds: from("membership", membership)
              .by((row) => row.playerId)
              .where((row) => [row.status, "active"])
              .collect((row) => row.clubId),
          },
        }),
        membership,
      },
    },
  },
};

const BULK_PLAYERS = 600;

function bulkRows() {
  const players = Array.from({ length: BULK_PLAYERS }, (_, i) => ({
    _id: `player:bulk${String(i).padStart(4, "0")}`,
    name: `Bulk ${i}`,
  }));
  const memberships = players.flatMap((row, i) => [
    {
      _id: `membership:bulk${String(i).padStart(4, "0")}a`,
      playerId: row._id,
      clubId: `club:first${i}`,
      status: "active" as const,
    },
    {
      _id: `membership:bulk${String(i).padStart(4, "0")}b`,
      playerId: row._id,
      clubId: `club:second${i}`,
      status: "active" as const,
    },
  ]);
  return { players, memberships };
}

function seedMigration(bulk: boolean) {
  const rows = bulkRows();
  return migrationDefinition("001", "seed", {
    parent: null,
    schemas: BEFORE,
    migrate: (b) =>
      b
        .createScopedMultiCollection("league")
        .type("player")
        .seed(LEAGUE_A, [
          { _id: "player:ada", name: "Ada" },
          { _id: "player:bob", name: "Bob" },
          ...(bulk ? rows.players : []),
        ])
        .seed(LEAGUE_B, [{ _id: "player:cyd", name: "Cyd" }])
        .end()
        .type("membership")
        .seed(LEAGUE_A, [
          {
            _id: "membership:m2",
            playerId: "player:ada",
            clubId: "club:two",
            status: "active",
          },
          {
            _id: "membership:m1",
            playerId: "player:ada",
            clubId: "club:one",
            status: "active",
          },
          {
            _id: "membership:m3",
            playerId: "player:ada",
            clubId: "club:gone",
            status: "withdrawn",
          },
          {
            _id: "membership:m4",
            playerId: "player:cyd",
            clubId: "club:elsewhere",
            status: "active",
          },
          ...(bulk ? rows.memberships : []),
        ])
        .seed(LEAGUE_B, [
          {
            _id: "membership:m9",
            playerId: "player:cyd",
            clubId: "club:nine",
            status: "active",
          },
        ])
        .end()
        .end()
        .compile(),
  });
}

function computeMigration(parent: ReturnType<typeof migrationDefinition>) {
  return migrationDefinition("002", "club-ids", {
    parent,
    schemas: AFTER,
    migrate: (b) =>
      b
        .scopedMultiCollection("league")
        .type("player")
        .applyComputed("clubIds")
        .end()
        .end()
        .compile(),
  });
}

function clubIds(docs: readonly Record<string, unknown>[]) {
  return Object.fromEntries(
    docs
      .filter(
        (doc) =>
          doc._type === "player" && !String(doc._id).startsWith("player:bulk"),
      )
      .map((doc) => [
        String(doc._id),
        (doc._computed as { clubIds?: unknown } | undefined)?.clubIds,
      ]),
  );
}

const EXPECTED = {
  "player:ada": ["club:one", "club:two"],
  "player:bob": [],
  "player:cyd": ["club:nine"],
};

function operationsOf(migration: ReturnType<typeof migrationDefinition>) {
  return migration.migrate(
    migrationBuilder({
      schemas: migration.schemas,
      parentSchemas: migration.parent?.schemas,
    }),
  ).operations;
}

test("applyComputed: the builder refuses a field the migration does not declare", () => {
  assertThrows(() =>
    migrationBuilder({ schemas: AFTER })
      .scopedMultiCollection("league")
      .type("player")
      .applyComputed("missing"),
  );
});

test("applyComputed (memory): fills the field from its sources, scope by scope, then removes it on the way down", async () => {
  const state = createEmptyDatabaseState();
  const seed = seedMigration(false);
  const compute = computeMigration(seed);
  await createMemoryApplier(seed).applyMigration(
    state,
    operationsOf(seed),
    "up",
  );
  await createMemoryApplier(compute).applyMigration(
    state,
    operationsOf(compute),
    "up",
  );

  assertEquals(clubIds(state.scopedMultiCollections.league.content), EXPECTED);

  await createMemoryApplier(compute).applyMigration(
    state,
    operationsOf(compute),
    "down",
  );
  const players = state.scopedMultiCollections.league.content.filter(
    (doc) => doc._type === "player",
  );
  assertEquals(
    players.filter((doc) => "_computed" in doc),
    [],
  );
});

test("applyComputed (mongodb): matches the simulation, has no sibling cap, and rolls back", async () => {
  await withDatabase("apply-computed-migration", async (db) => {
    const seed = seedMigration(true);
    const compute = computeMigration(seed);
    await createMongodbApplier(db, seed, {
      currentMigrationId: seed.id,
    }).applyMigration(operationsOf(seed), "up");
    await createMongodbApplier(db, compute, {
      currentMigrationId: compute.id,
    }).applyMigration(operationsOf(compute), "up");

    const docs = (await db
      .collection("league")
      .find({} as never)
      .toArray()) as Record<string, unknown>[];
    assertEquals(clubIds(docs), EXPECTED);
    const bulk = docs.filter((doc) => String(doc._id) === "player:bulk0599");
    assertEquals(
      (bulk[0]?._computed as { clubIds?: unknown } | undefined)?.clubIds,
      ["club:first599", "club:second599"],
    );

    await createMongodbApplier(db, compute, {
      currentMigrationId: compute.id,
    }).applyMigration(operationsOf(compute), "down");
    const reverted = await db
      .collection("league")
      .find({ _type: "player", _computed: { $exists: true } } as never)
      .toArray();
    assertEquals(reverted.length, 0);
  });
});

test("applyComputed: the simulation bumps each subject's revision like the mongodb applier", async () => {
  const revisions = (docs: readonly Record<string, unknown>[]) =>
    Object.fromEntries(
      docs
        .filter((doc) => doc._type === "player")
        .map((doc) => [
          String(doc._id),
          (doc._computed as { _rev?: number } | undefined)?._rev,
        ])
        .sort(([a], [b]) => String(a).localeCompare(String(b))),
    );
  const seed = seedMigration(false);
  const compute = computeMigration(seed);

  const state = createEmptyDatabaseState();
  await createMemoryApplier(seed).applyMigration(
    state,
    operationsOf(seed),
    "up",
  );
  await createMemoryApplier(compute).applyMigration(
    state,
    operationsOf(compute),
    "up",
  );
  const simulated = revisions(state.scopedMultiCollections.league.content);

  await withDatabase("apply-computed-revision", async (db) => {
    await createMongodbApplier(db, seed, {
      currentMigrationId: seed.id,
    }).applyMigration(operationsOf(seed), "up");
    await createMongodbApplier(db, compute, {
      currentMigrationId: compute.id,
    }).applyMigration(operationsOf(compute), "up");
    const docs = (await db
      .collection("league")
      .find({} as never)
      .toArray()) as Record<string, unknown>[];
    assertEquals(simulated, revisions(docs));
  });
  assert(Object.values(simulated).every((revision) => revision === 1));
});
