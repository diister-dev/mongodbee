import { test } from "../../library/test/+harness.ts";
import { assert, assertEquals } from "../../library/test/+assert.ts";
import { withDatabase } from "./+db.ts";
import {
  computedTopology,
  defineType,
  from,
  refId,
  registerComputed,
  scopedMultiCollection,
  unregisterComputed,
  withIndex,
} from "@diister/mongodbee";
import * as v from "@diister/mongodbee/schema";
import type { SchemasDefinition } from "@diister/mongodbee/inspect";
import type { StudioContext } from "../src/context.ts";
import { checkComputedDrift, getComputedReport } from "../src/api/computed.ts";
import { describeComputed } from "../src/api/schema.ts";
import { conditionClause, listValues } from "../src/api/documents.ts";
import {
  sourceTarget,
  valueAt,
  withComputedColumns,
  withoutComputed,
} from "../src/ui/lib/computed.ts";
import { parseConditionParam } from "../src/ui/lib/query.ts";

const SCOPE = "league:leagaaaaa01";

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
    status: v.picklist(["active", "removed", "invited"]),
  }),
});

const Player = defineType({
  schema: v.object({ name: v.string() }),
  computed: {
    clubIds: from("membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, ["active", "invited"]])
      .collect((m) => m.clubId),
    membershipCount: from("membership", Membership)
      .by((m) => m.playerId)
      .count(),
    validatedIds: from("membership", Membership)
      .by((m) => m.playerId)
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.status, "validated"])
      .collect((o) => o._id),
  },
});

const SCHEMAS = {
  collections: {},
  multiCollections: {},
  multiModels: {},
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: {
        player: Player,
        membership: Membership,
        club: Club,
      },
    },
  },
} satisfies SchemasDefinition;

function contextFor(db: StudioContext["db"]): StudioContext {
  return {
    db,
    schemas: SCHEMAS,
    schemasSource: "project",
    migrations: [],
    migrationFiles: new Map(),
    warnings: [],
  };
}

test("computed columns flatten _computed without its revision", () => {
  const fields = withComputedColumns({
    name: { kind: "string" },
    _computed: {
      kind: "object",
      entries: {
        clubIds: { kind: "array", system: "computed" },
        _rev: { kind: "number", system: "revision" },
      },
    },
  });
  assertEquals(Object.keys(fields), ["name", "_computed.clubIds"]);
  const item = {
    name: "Ada",
    _computed: { clubIds: ["o:1"], _rev: 2 },
  };
  assertEquals(valueAt(item, "_computed.clubIds"), ["o:1"]);
  assertEquals(valueAt(item, "name"), "Ada");
  assertEquals(valueAt({ name: "Bob" }, "_computed.clubIds"), undefined);
  assertEquals(withoutComputed(item), { name: "Ada" });
});

test("the sources of a computed value become a filtered data view", () => {
  const target = sourceTarget(
    {
      subject: "player",
      name: "clubIds",
      description: "",
      source: { collection: "+leagues", type: "membership", scoped: true },
      by: "playerId",
      where: { status: ["active", "invited"], archived: false },
      sameScope: false,
      aggregate: { kind: "collect", path: "clubId", distinct: false },
    },
    { _id: "player:p1", _scope: SCOPE },
  );
  assertEquals(target, {
    view: "collection",
    collection: "+leagues",
    tab: "data",
    type: "membership",
    scope: SCOPE,
    where: [
      "playerId:eq:player:p1",
      'status:in:["active","invited"]',
      "archived:eq:false",
    ],
  });
  assertEquals(parseConditionParam("playerId:eq:player:p1", 1), {
    id: 1,
    field: "playerId",
    op: "eq",
    value: "player:p1",
  });
  assertEquals(parseConditionParam("status:between:a", 2), undefined);
});

test("the is-one-of filter reads a JSON list or a comma list", () => {
  assertEquals(listValues('["active","invited"]'), ["active", "invited"]);
  assertEquals(listValues(" a, b ,, c "), ["a", "b", "c"]);
  assertEquals(
    conditionClause({ field: "count", op: "in", value: "1, 2" }, "number"),
    { count: { $in: [1, 2] } },
  );
});

test("a computed description names its conditions and its far hop", () => {
  const player = computedTopology(SCHEMAS).fieldsOf("player");
  const byName = Object.fromEntries(
    player.map((field) => [field.name, describeComputed(field.descriptor)]),
  );
  assertEquals(
    byName.clubIds,
    "clubId of membership by playerId where status in active, invited",
  );
  assertEquals(byName.membershipCount, "count of membership by playerId");
  assertEquals(
    byName.validatedIds,
    "_id of club where status = validated, through membership.clubId by playerId",
  );
});

test({
  name: "studio computed report: filled share, revisions and a drift check",
  timeout: 60_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      registerComputed(db, computedTopology(SCHEMAS));
      try {
        const leagues = await scopedMultiCollection(db, "+leagues", {
          schemaManagement: "auto",
          scope: refId("league"),
          types: SCHEMAS.scopedMultiCollections["+leagues"].types,
        });
        const view = leagues.scope(SCOPE);
        const club = await view.insertOne("club", {
          name: "Acme",
          status: "validated",
        });
        const ada = await view.insertOne("player", { name: "Ada" });
        const bob = await view.insertOne("player", { name: "Bob" });
        await view.insertOne("membership", {
          playerId: ada,
          clubId: club,
          status: "active",
        });
        await db
          .collection<{ _id: string }>("+leagues")
          .updateOne(
            { _id: bob },
            { $set: { "_computed.membershipCount": 7 } },
          );

        const context = contextFor(db);
        const report = await getComputedReport(
          context,
          "+leagues",
          new URLSearchParams({ type: "player" }),
        );
        assertEquals(report.subjects, ["player"]);
        assertEquals(
          report.fields.map((field) => field.name),
          ["clubIds", "membershipCount", "validatedIds"],
        );
        const ids = report.fields.find((field) => field.name === "clubIds");
        assertEquals(ids?.source, {
          collection: "+leagues",
          type: "membership",
          scoped: true,
        });
        assertEquals(ids?.where, { status: ["active", "invited"] });
        assertEquals(ids?.sampled, 2);
        assertEquals(ids?.filled, 2);
        const validated = report.fields.find(
          (field) => field.name === "validatedIds",
        );
        assertEquals(validated?.through?.source.type, "club");
        assertEquals(validated?.through?.via, "clubId");
        assert((report.stats?.revisions.length ?? 0) > 0);
        assertEquals(
          report.pending?.count,
          report.fields.reduce((sum, field) => sum + (field.pending ?? 0), 0),
        );

        const light = await getComputedReport(
          context,
          "+leagues",
          new URLSearchParams({ type: "player", stats: "false" }),
        );
        assertEquals(light.stats, undefined);
        assertEquals(light.fields[0]?.filled, undefined);

        const drift = await checkComputedDrift(
          context,
          "+leagues",
          new URLSearchParams({ type: "player", limit: "50" }),
        );
        assertEquals(drift.checked, 2);
        assertEquals(drift.complete, true);
        assertEquals(drift.drifted, {
          clubIds: 0,
          membershipCount: 1,
          validatedIds: 0,
        });
        assertEquals(drift.examples.length, 1);
        assertEquals(drift.examples[0].id, bob);
        assertEquals(drift.examples[0].open, JSON.stringify(bob));
        assertEquals(drift.examples[0].stored, 7);
        assertEquals(drift.examples[0].truth, 0);
      } finally {
        unregisterComputed(db);
      }
    });
  },
});
