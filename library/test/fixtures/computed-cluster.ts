import * as v from "../../src/schema.ts";
import { refId } from "../../src/ids.ts";
import { withIndex } from "../../src/indexes.ts";
import type { Db } from "../../src/mongodb.ts";
import { scopedMultiCollection } from "../../src/scoped-multi-collection.ts";
import { defineType } from "../../src/type-definition.ts";
import { from } from "../../src/computed.ts";
import { computedTopology } from "../../src/computed-topology.ts";
import { registerComputed } from "../../src/computed-maintenance.ts";

export const CLUSTER_SCOPES = [
  "league:leagaaaaa01",
  "league:leagbbbbb02",
] as const;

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
    membershipCount: from("club_membership", Membership)
      .by((m) => m.playerId)
      .count(),
    validatedClubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o._id),
  },
});

export const clusterSchemas = {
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

export async function openCluster(db: Db, inlineLimit: number) {
  const topology = computedTopology(clusterSchemas);
  registerComputed(db, topology, { inlineLimit });
  const leagues = await scopedMultiCollection(db, "+leagues", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: clusterSchemas.scopedMultiCollections["+leagues"].types,
  });
  return { topology, leagues };
}

export function mulberry32(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
