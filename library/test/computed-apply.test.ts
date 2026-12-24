import { test } from "./+harness.ts";
import {
  assert,
  assertEquals,
  assertRejects,
  assertThrows,
} from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import type { Db } from "../src/mongodb.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";
import { collection } from "../src/collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { defineModel } from "../src/multi-collection-model.ts";
import { defineType } from "../src/type-definition.ts";
import { from } from "../src/computed.ts";
import {
  ComputedTopology,
  computedTopology,
  ComputedTopologyError,
} from "../src/computed-topology.ts";
import { registerComputed } from "../src/computed-maintenance.ts";
import {
  applyComputed,
  checkComputed,
  ComputedEntriesExceededError,
  repairComputed,
} from "../src/computed-apply.ts";

const LEAGUE_A = "league:leagaaaaa01";
const LEAGUE_B = "league:leagbbbbb02";

const Club = defineType({
  schema: v.object({
    name: v.string(),
    status: v.picklist(["pending", "validated"]),
  }),
});

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: withIndex(refId("club")),
    status: v.picklist(["active", "removed"]),
  }),
});

const Sighting = defineType({
  schema: v.object({
    seenIds: withIndex(v.array(refId("player"))),
    kind: v.picklist(["security", "business", "vip"]),
  }),
});

const SightingsModel = defineModel("sightings", {
  schema: { sighting: Sighting },
});

const Player = defineType({
  schema: v.object({
    name: v.string(),
    userId: withIndex(v.string(), { global: true }),
  }),
  computed: {
    clubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .collect((m) => m.clubId),
    clubCount: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .count(),
    sightingKinds: from(SightingsModel, "sighting")
      .by((s) => s.seenIds)
      .sameScope()
      .collect((s) => s.kind)
      .distinct()
      .maxEntries(2),
    sightingCount: from(SightingsModel, "sighting")
      .by((s) => s.seenIds)
      .sameScope()
      .count(),
    validatedClubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o._id),
  },
});

const User = defineType({
  schema: v.object({ email: v.string() }),
  computed: {
    participationCount: from("player", Player)
      .by((p) => p.userId)
      .count(),
  },
});

const schemas = {
  collections: { users: User },
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: {
        player: Player,
        club_membership: Membership,
        club: Club,
      },
    },
    "+sightings": { scope: refId("league"), types: SightingsModel.schema },
  },
};

async function open(db: Db) {
  registerComputed(db, new ComputedTopology([]));
  const leagues = await scopedMultiCollection(db, "+leagues", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: schemas.scopedMultiCollections["+leagues"].types,
  });
  const sightings = await scopedMultiCollection(db, "+sightings", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: SightingsModel.schema,
  });
  const users = await collection(db, "users", User);
  return { leagues, sightings, users };
}

type Opened = Awaited<ReturnType<typeof open>>;

async function seed({ leagues, sightings, users }: Opened) {
  const ada = await users.insertOne({ email: "ada@example.test" });
  const bob = await users.insertOne({ email: "bob@example.test" });
  const a = leagues.scope(LEAGUE_A);
  const b = leagues.scope(LEAGUE_B);
  const adaA = await a.insertOne("player", {
    name: "Ada",
    userId: String(ada),
  });
  const bobA = await a.insertOne("player", {
    name: "Bob",
    userId: String(bob),
  });
  const adaB = await b.insertOne("player", {
    name: "Ada",
    userId: String(ada),
  });
  const validated = await a.insertOne("club", {
    name: "Acme",
    status: "validated",
  });
  const pending = await a.insertOne("club", {
    name: "Initech",
    status: "pending",
  });
  await a.insertOne("club_membership", {
    playerId: adaA,
    clubId: validated,
    status: "active",
  });
  await a.insertOne("club_membership", {
    playerId: adaA,
    clubId: pending,
    status: "active",
  });
  await a.insertOne("club_membership", {
    playerId: adaA,
    clubId: validated,
    status: "active",
  });
  await a.insertOne("club_membership", {
    playerId: bobA,
    clubId: validated,
    status: "removed",
  });
  await sightings
    .scope(LEAGUE_A)
    .insertOne("sighting", { seenIds: [adaA, bobA], kind: "security" });
  await sightings
    .scope(LEAGUE_A)
    .insertOne("sighting", { seenIds: [adaA], kind: "security" });
  await sightings
    .scope(LEAGUE_A)
    .insertOne("sighting", { seenIds: [adaA, adaA], kind: "business" });
  await sightings
    .scope(LEAGUE_B)
    .insertOne("sighting", { seenIds: [adaA], kind: "business" });
  return { ada, bob, adaA, bobA, adaB, validated, pending };
}

function unordered(
  computed: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (!computed) return computed;
  return Object.fromEntries(
    Object.entries(computed).map(([name, value]) => [
      name,
      Array.isArray(value) ? [...value].sort() : value,
    ]),
  );
}

async function stored(
  db: Db,
  collectionName: string,
  id: unknown,
): Promise<Record<string, unknown> | undefined> {
  const document = await db
    .collection(collectionName)
    .findOne({ _id: id as never });
  const computed = (document as { _computed?: Record<string, unknown> } | null)
    ?._computed;
  if (computed === undefined) return undefined;
  const { _rev: _revision, ...values } = computed;
  return values;
}

test("computed apply: the topology places every subject, source and far type in its physical collection", () => {
  const topology = computedTopology(schemas);
  const field = topology.field("player", "sightingKinds");
  assertEquals(field.at, {
    kind: "scoped",
    collection: "+leagues",
    type: "player",
  });
  assertEquals(field.source, {
    kind: "scoped",
    collection: "+sightings",
    type: "sighting",
  });
  assert(field.scoped, "the sightings of a player are read in its own scope");
  assertEquals(topology.field("player", "validatedClubIds").far, {
    kind: "scoped",
    collection: "+leagues",
    type: "club",
  });
  assertEquals(topology.field("users", "participationCount").at, {
    kind: "collection",
    collection: "users",
  });
  assert(
    !topology.field("users", "participationCount").scoped,
    "a global subject counts across every scope",
  );
  assertEquals(topology.fields.length, 6);
});

test("computed apply: a topology that cannot place a field precisely is refused at boot", () => {
  const PlayerSightings = defineType({
    schema: v.object({ name: v.string() }),
    computed: {
      n: from(SightingsModel, "sighting")
        .by((s) => s.seenIds)
        .count(),
    },
  });
  const Global = defineType({
    schema: v.object({ name: v.string() }),
    computed: {
      ids: from("club_membership", Membership)
        .by((m) => m.playerId)
        .collect((m) => m.clubId),
    },
  });
  const UnindexedMembership = defineType({
    schema: v.object({
      playerId: refId("player"),
      clubId: refId("club"),
    }),
  });
  const CountsUnindexed = defineType({
    schema: v.object({ name: v.string() }),
    computed: {
      n: from("club_membership", UnindexedMembership)
        .by((m) => m.playerId)
        .count(),
    },
  });
  const ScopedOnlyUserId = defineType({
    schema: v.object({ name: v.string(), userId: withIndex(v.string()) }),
  });
  const CountsAcrossScopes = defineType({
    schema: v.object({ email: v.string() }),
    computed: {
      n: from("player", ScopedOnlyUserId)
        .by((p) => p.userId)
        .count(),
    },
  });
  const cases: Array<[string, () => unknown, string]> = [
    [
      "no index on the subject link",
      () =>
        computedTopology({
          scopedMultiCollections: {
            "+leagues": {
              scope: refId("league"),
              types: {
                player: CountsUnindexed,
                club_membership: UnindexedMembership,
              },
            },
          },
        }),
      'no declared index leads with "playerId"',
    ],
    [
      "a global subject read across scopes through a scoped index",
      () =>
        computedTopology({
          collections: { users: CountsAcrossScopes },
          scopedMultiCollections: {
            "+leagues": {
              scope: refId("league"),
              types: { player: ScopedOnlyUserId },
            },
          },
        }),
      "across every scope",
    ],
    [
      "unknown source",
      () => computedTopology({ collections: { users: User } }),
      "not declared in any collection",
    ],
    [
      "ambiguous source",
      () =>
        computedTopology({
          collections: { users: User, player: Player },
          scopedMultiCollections: schemas.scopedMultiCollections,
        }),
      "must live in one place",
    ],
    [
      "missing sameScope",
      () =>
        computedTopology({
          scopedMultiCollections: {
            "+leagues": {
              scope: refId("league"),
              types: { player: PlayerSightings },
            },
            "+sightings": schemas.scopedMultiCollections["+sightings"],
          },
        }),
      "declare sameScope()",
    ],
    [
      "unbounded global collect",
      () =>
        computedTopology({
          collections: { people: Global },
          scopedMultiCollections: schemas.scopedMultiCollections,
        }),
      "needs maxEntries()",
    ],
    [
      "computed on a model template",
      () =>
        computedTopology({
          multiModels: { league: { player: Player } },
        }),
      "not supported",
    ],
  ];
  for (const [label, build, message] of cases) {
    const error = assertThrows(build, ComputedTopologyError);
    assert(
      error.message.includes(message),
      `${label}: "${error.message}" should mention ${message}`,
    );
  }
});

test("computed apply: a full apply writes the truth of every field of every subject", async (t) => {
  await withDatabase(t.name, async (db) => {
    const opened = await open(db);
    const ids = await seed(opened);
    const topology = computedTopology(schemas);

    const players = await applyComputed(db, topology, {
      subject: "player",
      batchSize: 2,
    });
    assertEquals(players.subjects, 3);
    assertEquals(players.batches, 2);
    await applyComputed(db, topology, { subject: "users" });

    const ada = await stored(db, "+leagues", ids.adaA);
    assertEquals(unordered(ada), {
      clubIds: [ids.validated, ids.validated, ids.pending].sort(),
      clubCount: 3,
      sightingKinds: ["business", "security"],
      sightingCount: 3,
      validatedClubIds: [ids.validated, ids.validated],
    });
    const memberships = await db
      .collection("+leagues")
      .find({ _type: "club_membership", playerId: ids.adaA })
      .sort({ _id: 1 })
      .toArray();
    assertEquals(
      ada?.clubIds,
      memberships.map((membership) => membership.clubId),
      "a collect keeps its sources' _id order",
    );
    assertEquals(await stored(db, "+leagues", ids.bobA), {
      clubIds: [],
      clubCount: 0,
      sightingKinds: ["security"],
      sightingCount: 1,
      validatedClubIds: [],
    });
    assertEquals(
      (await stored(db, "+leagues", ids.adaB))?.sightingCount,
      0,
      "a sighting in another scope naming the same id does not count",
    );
    assertEquals(await stored(db, "users", ids.ada), { participationCount: 2 });
    assertEquals(await stored(db, "users", ids.bob), { participationCount: 1 });

    const again = await applyComputed(db, topology, { subject: "player" });
    assertEquals(
      again.written,
      0,
      "a second full apply finds nothing to change and writes nothing",
    );
  });
});

test("computed apply: a full apply can target one field and one scope", async (t) => {
  await withDatabase(t.name, async (db) => {
    const opened = await open(db);
    const ids = await seed(opened);
    const topology = computedTopology(schemas);

    await applyComputed(db, topology, {
      subject: "player",
      fields: ["clubCount"],
      scope: LEAGUE_A,
    });
    assertEquals(await stored(db, "+leagues", ids.adaA), {
      clubCount: 3,
    });
    assertEquals(
      await stored(db, "+leagues", ids.adaB),
      undefined,
      "the other scope is untouched",
    );
  });
});

test("computed apply: check reports missing and drifted values, and repair restores the truth", async (t) => {
  await withDatabase(t.name, async (db) => {
    const opened = await open(db);
    const ids = await seed(opened);
    const topology = computedTopology(schemas);

    const before = await checkComputed(db, topology, {
      subject: "player",
      fields: ["clubCount"],
    });
    assertEquals(before.drifts.length, 3);
    assert(
      before.drifts.every((drift) => drift.missing),
      "never computed is reported as missing, not as empty",
    );

    await applyComputed(db, topology, { subject: "player" });
    await applyComputed(db, topology, { subject: "users" });
    const clean = await checkComputed(db, topology);
    assertEquals(clean.drifts, []);
    assertEquals(clean.checked, 5);
    assert(clean.complete);

    await db
      .collection("+leagues")
      .updateOne(
        { _id: ids.adaA as never },
        { $set: { "_computed.clubCount": 7 } },
      );
    await db
      .collection("+leagues")
      .updateOne(
        { _id: ids.adaA as never },
        { $unset: { "_computed.sightingKinds": "" } },
      );
    await db
      .collection("users")
      .updateOne(
        { _id: ids.bob as never },
        { $set: { "_computed.participationCount": 0 } },
      );

    const drifted = await checkComputed(db, topology);
    const summary = drifted.drifts
      .map(
        (drift) =>
          `${drift.subject}.${drift.field}:${drift.missing ? "missing" : `${drift.stored}->${drift.truth}`}`,
      )
      .sort();
    assertEquals(summary, [
      "player.clubCount:7->3",
      "player.sightingKinds:missing",
      "users.participationCount:0->1",
    ]);

    const bounded = await checkComputed(db, topology, {
      limit: 2,
      batchSize: 1,
    });
    assertEquals(bounded.checked, 2);
    assert(!bounded.complete, "a bounded check says it stopped early");

    assertEquals(await repairComputed(db, topology, drifted.drifts), 3);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed apply: a collect past its maxEntries fails the batch and writes nothing", async (t) => {
  await withDatabase(t.name, async (db) => {
    const opened = await open(db);
    const ids = await seed(opened);
    const topology = computedTopology(schemas);
    await applyComputed(db, topology, {
      subject: "player",
      fields: ["sightingCount"],
    });
    await opened.sightings
      .scope(LEAGUE_A)
      .insertOne("sighting", { seenIds: [ids.adaA], kind: "vip" });

    const error = await assertRejects(
      () => applyComputed(db, topology, { subject: "player", batchSize: 10 }),
      ComputedEntriesExceededError,
    );
    assertEquals(error.entries, 3);
    assertEquals(error.maxEntries, 2);
    assertEquals(
      await stored(db, "+leagues", ids.adaA),
      { sightingCount: 3 },
      "the failed batch rolled back: no field of it was written",
    );
  });
});
