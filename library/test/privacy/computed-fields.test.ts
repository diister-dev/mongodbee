import { assert, assertEquals } from "../+assert.ts";
import { test } from "../+harness.ts";
import * as v from "../../src/schema.ts";
import { refId } from "../../src/ids.ts";
import { withIndex } from "../../src/indexes.ts";
import { from } from "../../src/computed.ts";
import { defineType } from "../../src/type-definition.ts";
import {
  keepComputedRevision,
  transformState,
} from "../../src/migration/cli/commands/extract.ts";
import { createEmptyDatabaseState } from "../../src/migration/types.ts";
import {
  buildPrivacyPlan,
  createPrivacyTransformer,
  personal,
  personId,
} from "../../src/privacy/mod.ts";

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: refId("club"),
    label: personal(v.string(), { role: "direct" }),
  }),
});

const Player = defineType({
  schema: v.object({
    _id: personId("player"),
    name: personal(v.string(), { role: "direct" }),
  }),
  computed: {
    clubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .collect((m) => m.clubId)
      .maxEntries(10),
    orgCount: from("club_membership", Membership)
      .by((m) => m.playerId)
      .count(),
    labels: from("club_membership", Membership)
      .by((m) => m.playerId)
      .collect((m) => m.label)
      .maxEntries(10),
  },
});

const SCHEMAS = {
  collections: { players: Player, club_membership: Membership },
};
const PLAYERS = "collections/players/";
const PLAYER_ID = "player:01j5zk3v8n2q4x6y8z0b1c3d5e";
const CLUB_ID = "club:01j5zk3v8n2q4x6y8z0b1c3d5f";

test("computed: a type definition is planned and its computed root is one derived path recomputed after the transform", () => {
  const plan = buildPrivacyPlan({ schemas: SCHEMAS });
  assertEquals(
    plan.findings.filter((f) => f.level === "error"),
    [],
  );
  assertEquals(plan.summary.unknown, 0);
  const computed = plan.targets
    .get(PLAYERS)
    ?.paths.filter((path) => path.path.startsWith("_computed"));
  assertEquals(
    computed?.map((path) => [path.path, path.role, path.treatment.extract]),
    [["_computed", "derived", "recompute"]],
  );
});

test("computed: extracted computed values equal a recomputation over the transformed sources", () => {
  const plan = buildPrivacyPlan({ schemas: SCHEMAS, posture: "strict" });
  const transformer = createPrivacyTransformer({
    plan,
    schemas: SCHEMAS,
    secret: "s3cret",
    recompute: keepComputedRevision,
  });
  const state = createEmptyDatabaseState();
  state.collections.players = {
    content: [
      {
        _id: PLAYER_ID,
        name: "Alice",
        _computed: {
          clubIds: [CLUB_ID],
          orgCount: 1,
          labels: ["Alice's secret club"],
          _rev: 3,
        },
      },
    ],
  };
  state.collections.club_membership = {
    content: [
      {
        _id: "club_membership:01j5zk3v8n2q4x6y8z0b1c3d6a",
        playerId: PLAYER_ID,
        clubId: CLUB_ID,
        label: "Alice's secret club",
      },
    ],
  };
  const { state: out } = transformState(state, plan, transformer, {
    schemas: SCHEMAS,
    remapInstanceName: transformer.remapId,
  });
  const [player] = out.collections.players.content;
  const [membership] = out.collections.club_membership.content;
  const computed = player._computed as {
    labels: string[];
    clubIds: string[];
    orgCount: number;
    _rev: number;
  };
  assertEquals(membership.playerId, player._id);
  assertEquals(computed.clubIds, [membership.clubId]);
  assertEquals(computed.labels, [membership.label]);
  assert(computed.labels[0] !== "Alice's secret club");
  assertEquals(computed.orgCount, 1);
  assertEquals(computed._rev, 3);
});
