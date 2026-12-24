import { test } from "./+harness.ts";
import { assertEquals } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import type { Db } from "../src/mongodb.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { defineType } from "../src/type-definition.ts";
import { from } from "../src/computed.ts";
import { computedTopology } from "../src/computed-topology.ts";
import { registerComputed } from "../src/computed-maintenance.ts";
import { checkComputed } from "../src/computed-apply.ts";
import {
  COMPUTED_PENDING_COLLECTION,
  drainComputedPending,
} from "../src/computed-marks.ts";

const LEAGUE = "league:leagaaaaa01";

const Club = defineType({
  schema: v.object({
    name: v.string(),
    status: v.picklist(["pending", "validated"]),
    note: v.optional(v.string()),
  }),
});

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: withIndex(refId("club")),
    status: v.picklist(["active", "removed"]),
  }),
});

const Player = defineType({
  schema: v.object({ name: v.string() }),
  computed: {
    validatedClubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o._id),
    validatedNames: from("club_membership", Membership)
      .by((m) => m.playerId)
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o.name)
      .distinct(),
  },
});

const schemas = {
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: {
        player: Player,
        club_membership: Membership,
        club: Club,
      },
    },
  },
};

async function open(db: Db, inlineLimit?: number) {
  const topology = computedTopology(schemas);
  registerComputed(db, topology, { inlineLimit });
  const leagues = await scopedMultiCollection(db, "+leagues", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: schemas.scopedMultiCollections["+leagues"].types,
  });
  return { topology, view: leagues.scope(LEAGUE) };
}

async function computedOf(db: Db, id: string) {
  const computed = (
    (await db.collection("+leagues").findOne({ _id: id as never })) as {
      _computed?: Record<string, unknown>;
    } | null
  )?._computed;
  if (computed === undefined) return undefined;
  const { _rev: _revision, ...values } = computed;
  return values;
}

async function revisionOf(db: Db, id: string): Promise<number | undefined> {
  return (
    (await db.collection("+leagues").findOne({ _id: id as never })) as {
      _computed?: { _rev?: number };
    } | null
  )?._computed?._rev;
}

async function markIds(db: Db): Promise<string[]> {
  return (
    await db
      .collection<{ _id: string }>(COMPUTED_PENDING_COLLECTION)
      .find({})
      .sort({ _id: 1 })
      .toArray()
  ).map((mark) => mark._id);
}

test("computed through: a near-side write is exact at commit", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { view } = await open(db);
    const player = await view.insertOne("player", { name: "Ada" });
    const validated = await view.insertOne("club", {
      name: "Acme",
      status: "validated",
    });
    const pending = await view.insertOne("club", {
      name: "Initech",
      status: "pending",
    });
    await drainComputedPending(db, { topology: computedTopology(schemas) });

    const membership = await view.insertOne("club_membership", {
      playerId: player,
      clubId: pending,
      status: "active",
    });
    assertEquals((await computedOf(db, player))?.validatedClubIds, []);
    await view.updateOne("club_membership", membership, {
      clubId: validated,
    });
    assertEquals(
      (await computedOf(db, player))?.validatedClubIds,
      [validated],
      "moving the link recomputes in the same transaction",
    );
    assertEquals(await markIds(db), []);
  });
});

test("computed through: a far-side change is exact at commit, every subject it reaches recomputed with no mark", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, view } = await open(db);
    const player = await view.insertOne("player", { name: "Ada" });
    const club = await view.insertOne("club", {
      name: "Acme",
      status: "validated",
    });
    await view.insertOne("club_membership", {
      playerId: player,
      clubId: club,
      status: "active",
    });
    await drainComputedPending(db, { topology });
    assertEquals((await computedOf(db, player))?.validatedClubIds, [club]);

    const colleague = await view.insertOne("player", { name: "Bob" });
    await view.insertOne("club_membership", {
      playerId: colleague,
      clubId: club,
      status: "active",
    });

    await view.updateOne("club", club, {
      status: "pending",
    });
    assertEquals(await markIds(db), []);
    for (const subject of [player, colleague])
      assertEquals(await computedOf(db, subject), {
        validatedClubIds: [],
        validatedNames: [],
      });
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed through: only a far update that can change a value recomputes its subjects", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, view } = await open(db);
    const player = await view.insertOne("player", { name: "Ada" });
    const club = await view.insertOne("club", {
      name: "Acme",
      status: "validated",
    });
    await view.insertOne("club_membership", {
      playerId: player,
      clubId: club,
      status: "active",
    });
    await drainComputedPending(db, { topology });
    const revision = await revisionOf(db, player);

    await view.updateOne("club", club, {
      note: "unrelated",
    });
    assertEquals(await markIds(db), []);
    assertEquals(
      await revisionOf(db, player),
      revision,
      "a field no computed value reads recomputes nobody",
    );

    await view.updateOne("club", club, {
      name: "Acme Corp",
    });
    assertEquals(await markIds(db), []);
    assertEquals(await revisionOf(db, player), (revision ?? 0) + 1);
    assertEquals((await computedOf(db, player))?.validatedNames, ["Acme Corp"]);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed through: inserting and deleting a far document are both followed", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, view } = await open(db);
    const player = await view.insertOne("player", { name: "Ada" });
    const future = "club:01bbbbbbbbbbbbbbbbbbbbbbbb";
    await view.insertOne("club_membership", {
      playerId: player,
      clubId: future,
      status: "active",
    });
    await drainComputedPending(db, { topology });
    assertEquals((await computedOf(db, player))?.validatedClubIds, []);

    await view.insertOne("club", {
      _id: future,
      name: "Late",
      status: "validated",
    } as never);
    await drainComputedPending(db, { topology });
    assertEquals(
      (await computedOf(db, player))?.validatedClubIds,
      [future],
      "a far document arriving after its links is picked up",
    );

    await view.deleteId("club", future);
    await drainComputedPending(db, { topology });
    assertEquals((await computedOf(db, player))?.validatedClubIds, []);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed through: changing more far documents than the limit marks the whole field", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, view } = await open(db, 1);
    const player = await view.insertOne("player", { name: "Ada" });
    for (const name of ["A", "B", "C"]) {
      const club = await view.insertOne("club", {
        name,
        status: "validated",
      });
      await view.insertOne("club_membership", {
        playerId: player,
        clubId: club,
        status: "active",
      });
    }
    await drainComputedPending(db, { topology });

    await view.deleteMany("club", { status: "validated" });
    assertEquals(await markIds(db), [
      `player.validatedClubIds|whole|${LEAGUE}`,
      `player.validatedNames|whole|${LEAGUE}`,
    ]);
    await drainComputedPending(db, { topology });
    assertEquals(await computedOf(db, player), {
      validatedClubIds: [],
      validatedNames: [],
    });
  });
});
