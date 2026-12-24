import { test } from "./+harness.ts";
import { assert, assertEquals } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import type { Db } from "../src/mongodb.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { defineModel } from "../src/multi-collection-model.ts";
import { defineType } from "../src/type-definition.ts";
import { from } from "../src/computed.ts";
import {
  ComputedTopology,
  computedTopology,
} from "../src/computed-topology.ts";
import { registerComputed } from "../src/computed-maintenance.ts";
import { checkComputed } from "../src/computed-apply.ts";
import {
  COMPUTED_PENDING_COLLECTION,
  drainComputedPending,
  markWhole,
  pendingComputed,
} from "../src/computed-marks.ts";

const LEAGUE_A = "league:leagaaaaa01";
const LEAGUE_B = "league:leagbbbbb02";
const CLUB = "club:01aaaaaaaaaaaaaaaaaaaaaaaa";

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: refId("club"),
    status: v.picklist(["active", "removed"]),
  }),
});

const Sighting = defineType({
  schema: v.object({ seenIds: withIndex(v.array(refId("player"))) }),
});
const SightingsModel = defineModel("sightings", {
  schema: { sighting: Sighting },
});

const Player = defineType({
  schema: v.object({ name: v.string() }),
  computed: {
    activeCount: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .count(),
    sightingCount: from(SightingsModel, "sighting")
      .by((s) => s.seenIds)
      .sameScope()
      .count(),
  },
});

const schemas = {
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: { player: Player, club_membership: Membership },
    },
    "+sightings": { scope: refId("league"), types: SightingsModel.schema },
  },
};

async function open(db: Db, inlineLimit: number) {
  const topology = computedTopology(schemas);
  registerComputed(db, topology, { inlineLimit });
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
  return { topology, leagues, sightings };
}

async function stored(
  db: Db,
  id: string,
): Promise<Record<string, unknown> | undefined> {
  return (
    (await db.collection("+leagues").findOne({ _id: id as never })) as {
      _computed?: Record<string, unknown>;
    } | null
  )?._computed;
}

async function marks(db: Db) {
  return await db
    .collection<{ _id: string; generation: number; [key: string]: unknown }>(
      COMPUTED_PENDING_COLLECTION,
    )
    .find({}, { projection: { claimedUntil: 0, createdAt: 0, updatedAt: 0 } })
    .sort({ _id: 1 })
    .toArray();
}

test("computed marks: a write past the inline limit lands, leaves one durable mark bounded to its scope, and the drainer makes it exact", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues } = await open(db, 2);
    const a = leagues.scope(LEAGUE_A);
    const player = await a.insertOne("player", { name: "Ada" });
    await a.insertMany(
      "club_membership",
      [0, 1].map(() => ({
        playerId: player,
        clubId: CLUB,
        status: "active" as const,
      })),
    );
    await a.insertOne("club_membership", {
      playerId: player,
      clubId: CLUB,
      status: "active",
    });
    assertEquals((await stored(db, player))?.activeCount, 3);

    await a.deleteMany("club_membership", { status: "active" });

    assertEquals(
      await a.countDocuments("club_membership"),
      0,
      "the write itself is never refused",
    );
    assertEquals(
      (await stored(db, player))?.activeCount,
      3,
      "past the limit the value is late, not wrong forever",
    );
    assertEquals(await marks(db), [
      {
        _id: `player.activeCount|whole|${LEAGUE_A}`,
        field: "player.activeCount",
        kind: "whole",
        scope: LEAGUE_A,
        reason: "a write targeted more documents than the inline limit",
        generation: 1,
      },
    ]);

    const drained = await drainComputedPending(db, { topology });
    assertEquals(drained.drained, 1);
    assertEquals(drained.remaining, 0);
    assertEquals((await stored(db, player))?.activeCount, 0);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed marks: a write affecting more subjects than the limit marks the whole field", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues, sightings } = await open(db, 2);
    const players: string[] = [];
    for (const index of [0, 1, 2, 3])
      players.push(
        await leagues
          .scope(LEAGUE_A)
          .insertOne("player", { name: `P${index}` }),
      );
    assertEquals(await marks(db), [], "one subject at a time stays inline");

    await sightings.scope(LEAGUE_A).insertOne("sighting", { seenIds: players });

    assertEquals(
      (await marks(db)).map((mark) => mark._id),
      ["player.sightingCount|whole|*"],
    );
    await drainComputedPending(db, { topology });
    for (const player of players)
      assertEquals((await stored(db, player))?.sightingCount, 1);
    assertEquals((await pendingComputed(db)).count, 0);
  });
});

test("computed marks: dropping a source scope and dropping a source collection both leave the obligation durable", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues, sightings } = await open(db, 1);
    const a = await leagues
      .scope(LEAGUE_A)
      .insertMany("player", [{ name: "A1" }, { name: "A2" }]);
    const b = await leagues.scope(LEAGUE_B).insertOne("player", { name: "B1" });
    await sightings.scope(LEAGUE_A).insertOne("sighting", { seenIds: [a[0]!] });
    await sightings.scope(LEAGUE_A).insertOne("sighting", { seenIds: [a[1]!] });
    await sightings.scope(LEAGUE_B).insertOne("sighting", { seenIds: [b] });
    await drainComputedPending(db, { topology });
    assertEquals((await checkComputed(db, topology)).drifts, []);

    await sightings.dropScope(LEAGUE_A, { confirm: true });
    assert(
      (await marks(db)).some(
        (mark) => mark._id === `player.sightingCount|whole|${LEAGUE_A}`,
      ),
      "the scoped drop marks only its scope",
    );
    await drainComputedPending(db, { topology });
    assertEquals((await stored(db, a[0]!))?.sightingCount, 0);
    assertEquals(
      (await stored(db, b))?.sightingCount,
      1,
      "the other scope keeps its value",
    );

    await sightings.drop({ force: true });
    assertEquals(
      (await marks(db)).map((mark) => mark._id),
      ["player.sightingCount|whole|*"],
    );
    await drainComputedPending(db, { topology });
    assertEquals((await stored(db, b))?.sightingCount, 0);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed marks: a mark renewed while it is being drained is requeued, never lost", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues } = await open(db, 2);
    const a = leagues.scope(LEAGUE_A);
    const player = await a.insertOne("player", { name: "Ada" });
    const addThree = () =>
      a.insertMany(
        "club_membership",
        [0, 1, 2].map(() => ({
          playerId: player,
          clubId: CLUB,
          status: "active" as const,
        })),
      );
    await addThree();
    await a.deleteMany("club_membership", { status: "active" });
    assertEquals(
      (await marks(db)).map((mark) => mark.generation),
      [1],
    );

    let renewed = false;
    const first = await drainComputedPending(db, {
      topology,
      limit: 1,
      afterRecompute: async () => {
        if (renewed) return;
        renewed = true;
        await addThree();
        await a.deleteMany("club_membership", { status: "active" });
      },
    });
    assertEquals(
      first.requeued,
      1,
      "the mark was renewed after the drainer read the sources",
    );
    assertEquals(
      (await marks(db)).map((mark) => mark.generation),
      [2],
      "the renewed obligation is still there",
    );
    assertEquals(
      (await stored(db, player))?.activeCount,
      3,
      "the value is stale until the next drain",
    );

    const second = await drainComputedPending(db, { topology });
    assertEquals(second.remaining, 0);
    assertEquals((await stored(db, player))?.activeCount, 0);
  });
});

test("computed marks: a drainer past its lease never deletes the fresh mark a later write left under the same generation", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues } = await open(db, 2);
    const a = leagues.scope(LEAGUE_A);
    const player = await a.insertOne("player", { name: "Ada" });
    const addThree = () =>
      a.insertMany(
        "club_membership",
        [0, 1, 2].map(() => ({
          playerId: player,
          clubId: CLUB,
          status: "active" as const,
        })),
      );
    await addThree();
    await a.deleteMany("club_membership", { status: "active" });

    let overtaken = false;
    await drainComputedPending(db, {
      topology,
      limit: 1,
      leaseMs: 1,
      afterRecompute: async () => {
        if (overtaken) return;
        overtaken = true;
        await new Promise((resolve) => setTimeout(resolve, 10));
        await drainComputedPending(db, { topology });
        assertEquals(await marks(db), [], "another drainer took it over");
        await addThree();
        await a.deleteMany("club_membership", { status: "active" });
        assertEquals(
          (await marks(db)).map((mark) => mark.generation),
          [1],
          "a fresh mark starts again at generation 1",
        );
      },
    });

    assertEquals(
      (await marks(db)).length,
      1,
      "the mark of the write the late drainer never read survives it",
    );
    await drainComputedPending(db, { topology });
    assertEquals((await stored(db, player))?.activeCount, 0);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed marks: concurrent drainers and concurrent past-limit writers converge to the truth with no mark left", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues } = await open(db, 2);
    const views = [leagues.scope(LEAGUE_A), leagues.scope(LEAGUE_B)];
    const players = await Promise.all(
      views.map((view) =>
        view.insertMany(
          "player",
          [0, 1, 2].map((index) => ({ name: `P${index}` })),
        ),
      ),
    );
    await Promise.all(
      views.map((view, index) =>
        view.insertMany(
          "club_membership",
          players[index]!.flatMap((player) =>
            [0, 1].map(() => ({
              playerId: player,
              clubId: CLUB,
              status: "active" as const,
            })),
          ),
        ),
      ),
    );

    let writing = true;
    const writers = Array.from({ length: 12 }, (_, index) =>
      views[index % 2]!.updateWhere(
        "club_membership",
        {},
        { status: index % 3 === 0 ? "active" : "removed" },
      ),
    );
    const drainers = Array.from({ length: 3 }, async () => {
      while (writing) {
        await drainComputedPending(db, { topology, leaseMs: 5_000 });
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    });
    await Promise.all(writers);
    writing = false;
    await Promise.all(drainers);
    await drainComputedPending(db, { topology });

    assertEquals((await pendingComputed(db)).count, 0);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed marks: a bulkWrite past the limit in one scope still recomputes inline what it changes in another scope", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues } = await open(db, 2);
    const a = leagues.scope(LEAGUE_A);
    const b = leagues.scope(LEAGUE_B);
    const inA = await a.insertOne("player", { name: "Ada" });
    const inB = await b.insertOne("player", { name: "Bob" });
    await a.insertMany(
      "club_membership",
      [0, 1, 2].map(() => ({
        playerId: inA,
        clubId: CLUB,
        status: "active" as const,
      })),
    );
    const membershipInB = await b.insertOne("club_membership", {
      playerId: inB,
      clubId: CLUB,
      status: "active",
    });
    assertEquals((await stored(db, inB))?.activeCount, 1);

    await leagues.collection.bulkWrite([
      {
        updateMany: {
          filter: { _scope: LEAGUE_A, _type: "club_membership" },
          update: { $set: { status: "removed" } },
        },
      },
      {
        updateOne: {
          filter: { _id: membershipInB },
          update: { $set: { status: "removed" } },
        },
      },
    ]);

    assertEquals(
      (await marks(db)).map((mark) => mark._id),
      [`player.activeCount|whole|${LEAGUE_A}`],
    );
    assertEquals(
      (await stored(db, inB))?.activeCount,
      0,
      "the scope the mark does not cover is recomputed inline",
    );
    await drainComputedPending(db, { topology });
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed marks: an update past the limit that moves documents to another scope marks every scope", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, leagues } = await open(db, 2);
    const a = leagues.scope(LEAGUE_A);
    const inA = await a.insertOne("player", { name: "Ada" });
    const inB = await leagues
      .scope(LEAGUE_B)
      .insertOne("player", { name: "Bob" });
    await a.insertMany(
      "club_membership",
      [0, 1, 2].map(() => ({
        playerId: inA,
        clubId: CLUB,
        status: "active" as const,
      })),
    );

    await leagues.collection.updateMany(
      { _scope: LEAGUE_A, _type: "club_membership" },
      { $set: { _scope: LEAGUE_B, playerId: inB } },
    );

    assertEquals(
      (await marks(db)).map((mark) => mark._id),
      ["player.activeCount|whole|*"],
    );
    await drainComputedPending(db, { topology });
    assertEquals((await stored(db, inA))?.activeCount, 0);
    assertEquals((await stored(db, inB))?.activeCount, 3);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed marks: a mark for a field that no longer exists is discarded", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology } = await open(db, 10);
    await markWhole(
      db,
      topology.field("player", "activeCount"),
      undefined,
      "old",
    );
    const result = await drainComputedPending(db, {
      topology: new ComputedTopology([]),
    });
    assertEquals(result.drained, 1);
    assertEquals((await pendingComputed(db)).count, 0);
  });
});
