import { test } from "./+harness.ts";
import * as m from "mongodb";
import { assertEquals } from "./+assert.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";
import { type Db, MongoClient } from "../src/mongodb.ts";
import { closeAllWatchers } from "../src/change-stream.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { defineType } from "../src/type-definition.ts";
import { from } from "../src/computed.ts";
import { computedTopology } from "../src/computed-topology.ts";
import { registerComputed } from "../src/computed-maintenance.ts";
import { applyComputed, checkComputed } from "../src/computed-apply.ts";
import {
  drainComputedPending,
  pendingComputed,
} from "../src/computed-marks.ts";
import { computedValues, TEST_URI } from "./+shared.ts";

const LEAGUE = "league:leagaaaaa01";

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

const Player = defineType({
  schema: v.object({ name: v.string() }),
  computed: {
    clubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .collect((m) => m.clubId),
    validatedClubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o._id),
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

async function withSecondaryPreferredClient(work: (db: Db) => Promise<void>) {
  const client = new MongoClient(TEST_URI, {
    readPreference: m.ReadPreference.SECONDARY_PREFERRED,
  });
  const db = client.db(
    `@TEST_computed_readpref@${crypto.randomUUID().replace(/-/g, "").slice(0, 8)}`,
  );
  try {
    await work(db);
  } finally {
    await closeAllWatchers(db);
    await db.dropDatabase();
    await client.close();
  }
}

test("computed + read preference: maintenance, marks, drain, full apply and check all run on a secondaryPreferred client and collection", async () => {
  await withSecondaryPreferredClient(async (db) => {
    const topology = computedTopology(schemas);
    registerComputed(db, topology);
    const leagues = await scopedMultiCollection(db, "+leagues", {
      schemaManagement: "auto",
      scope: refId("league"),
      types: schemas.scopedMultiCollections["+leagues"].types,
      readPreference: new m.ReadPreference("secondaryPreferred", undefined, {
        maxStalenessSeconds: 90,
      }),
    });
    const view = leagues.scope(LEAGUE);
    const player = await view.insertOne("player", { name: "Ada" });
    const club = await view.insertOne("club", {
      name: "Acme",
      status: "pending",
    });
    await view.insertOne("club_membership", {
      playerId: player,
      clubId: club,
      status: "active",
    });
    await view.updateOne("club", club, {
      status: "validated",
    });

    const drained = await drainComputedPending(db);
    assertEquals(drained.remaining, 0);
    await applyComputed(db, topology, { subject: "player" });
    assertEquals((await checkComputed(db, topology)).drifts, []);
    assertEquals((await pendingComputed(db)).count, 0);

    const stored = (await view.getById("player", player)) as {
      _computed?: {
        clubIds?: string[];
        validatedClubIds?: string[];
      };
    };
    assertEquals(computedValues(stored._computed), {
      clubIds: [club],
      validatedClubIds: [club],
    });
  });
});
