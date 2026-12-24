import { test } from "./+harness.ts";
import { assert, assertEquals, assertThrows } from "./+assert.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { index } from "../src/indexes.ts";
import { defineModel } from "../src/multi-collection-model.ts";
import {
  computedOf,
  defineType,
  fieldsOf,
  withFields,
} from "../src/type-definition.ts";
import {
  COMPUTED_ROOT,
  ComputedDefinitionError,
  from,
} from "../src/computed.ts";

const Membership = defineType({
  schema: v.object({
    playerId: refId("player"),
    clubId: refId("club"),
    status: v.picklist(["active", "removed"]),
    note: v.optional(v.string()),
  }),
});

const Club = defineType({
  schema: v.object({
    name: v.string(),
    data: v.object({
      status: v.picklist(["pending", "validated", "rejected"]),
    }),
  }),
});

const Sighting = defineType({
  schema: v.object({
    playerId: refId("player"),
    sightingType: v.picklist(["security", "business"]),
  }),
});

const SightingsModel = defineModel("sightings", {
  schema: { sighting: Sighting },
});

const playerSchema = v.object({
  status: v.picklist(["active", "detached"]),
  name: v.string(),
});

const Player = defineType({
  schema: playerSchema,
  computed: {
    clubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .collect((m) => m.clubId),
    clubCount: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, ["active"]])
      .count(),
    sightingKinds: from(SightingsModel, "sighting")
      .by((s) => s.playerId)
      .sameScope()
      .collect((s) => s.sightingType)
      .distinct()
      .maxEntries(4),
    validatedClubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .through("club", Club, (m) => m.clubId)
      .where((o) => [o.data.status, "validated"])
      .collect((o) => o._id),
  },
  indexes: (f) => [index(f._computed.clubIds)],
});

type PlayerComputed = NonNullable<
  v.InferOutput<typeof Player.schema>["_computed"]
>;
const typed: PlayerComputed = {
  clubIds: ["club:abc"],
  clubCount: 1,
  sightingKinds: ["security"],
  validatedClubIds: ["club:abc"],
};

// @ts-expect-error the collected entry keeps the source type: a reference, never a number
export const mistyped: PlayerComputed = { clubIds: [1] };

test("computed: each declaration becomes a frozen, serializable descriptor", () => {
  assertEquals(computedOf(Player), {
    clubIds: {
      source: { type: "club_membership" },
      by: "playerId",
      sameScope: false,
      where: { status: "active" },
      aggregate: { kind: "collect", path: "clubId", distinct: false },
    },
    clubCount: {
      source: { type: "club_membership" },
      by: "playerId",
      sameScope: false,
      where: { status: ["active"] },
      aggregate: { kind: "count" },
    },
    sightingKinds: {
      source: { model: "sightings", type: "sighting" },
      by: "playerId",
      sameScope: true,
      where: {},
      aggregate: {
        kind: "collect",
        path: "sightingType",
        distinct: true,
        maxEntries: 4,
      },
    },
    validatedClubIds: {
      source: { type: "club_membership" },
      by: "playerId",
      sameScope: false,
      where: { status: "active" },
      through: {
        source: { type: "club" },
        via: "clubId",
        where: { "data.status": "validated" },
      },
      aggregate: { kind: "collect", path: "_id", distinct: false },
    },
  });
  const descriptor = computedOf(Player).clubIds;
  assert(
    Object.isFrozen(descriptor) &&
      Object.isFrozen(descriptor.where) &&
      Object.isFrozen(descriptor.aggregate),
  );
  assertEquals(
    JSON.parse(JSON.stringify(computedOf(Player))),
    computedOf(Player),
  );
  assertEquals(typed.clubCount, 1);
});

test("computed: the schema gains a generated _computed root that validates what mongodbee will write", () => {
  const schema = v.object(fieldsOf(Player));
  const base = { status: "active" as const, name: "Ada" };

  assert(
    v.safeParse(schema, base).success,
    "a subject not computed yet is valid",
  );
  assert(
    v.safeParse(schema, { ...base, _computed: {} }).success,
    "each computed field is optional: absent is not empty",
  );
  assert(v.safeParse(schema, { ...base, _computed: typed }).success);
  assert(
    !v.safeParse(schema, {
      ...base,
      _computed: { clubIds: ["user:nope"] },
    }).success,
    "the collected entry keeps the source field's type",
  );
  assert(
    !v.safeParse(schema, { ...base, _computed: { clubCount: -1 } }).success,
    "a count is a non-negative integer",
  );
  assert(
    !v.safeParse(schema, { ...base, _computed: { clubCount: 1.5 } }).success,
  );
  assert(
    !v.safeParse(schema, {
      ...base,
      _computed: {
        sightingKinds: [
          "security",
          "business",
          "security",
          "business",
          "security",
        ],
      },
    }).success,
    "maxEntries bounds the array",
  );
  assertEquals(Object.keys(fieldsOf(Player)).sort(), [
    "_computed",
    "name",
    "status",
  ]);
});

test("computed: a type without computed fields is left untouched", () => {
  const Plain = defineType({ schema: playerSchema });
  assertEquals(Object.keys(fieldsOf(Plain)).sort(), ["name", "status"]);
  assertEquals(computedOf(Plain), {});
  assert(Plain.schema === playerSchema);
});

test("computed: withFields keeps the declarations and does not re-declare the generated root", () => {
  const widened = withFields(Player, { nickname: v.optional(v.string()) });
  assertEquals(Object.keys(computedOf(widened)).sort(), [
    "clubCount",
    "clubIds",
    "sightingKinds",
    "validatedClubIds",
  ]);
  assertEquals(Object.keys(fieldsOf(widened)).sort(), [
    COMPUTED_ROOT,
    "name",
    "nickname",
    "status",
  ]);
});

test("computed: a loose or piped subject schema keeps its kind and its checks", () => {
  const Loose = defineType({
    schema: v.looseObject({ name: v.string() }),
    computed: {
      n: from("club_membership", Membership)
        .by((m) => m.playerId)
        .count(),
    },
  });
  assertEquals(Loose.schema.type, "loose_object");
  const Checked = defineType({
    schema: v.pipe(
      v.object({ name: v.string() }),
      v.check((doc) => doc.name !== "forbidden", "name is forbidden"),
    ) as never,
    computed: {
      n: from("club_membership", Membership)
        .by((m) => m.playerId)
        .count(),
    },
  });
  assert(
    !v.safeParse(Checked.schema, { name: "forbidden" }).success,
    "the subject's own check still runs",
  );
});

test("computed: a mistake in a declaration fails at definition, naming what is wrong", () => {
  const cases: Array<[string, () => unknown, string]> = [
    [
      "no subject",
      () => from("club_membership", Membership).count(),
      "needs by()",
    ],
    [
      "unknown by path",
      () =>
        from("club_membership", Membership)
          .by((m) => (m as never as { nope: never }).nope)
          .count(),
      '"nope" does not exist',
    ],
    [
      "unknown where path",
      () =>
        from("club_membership", Membership)
          .by((m) => m.playerId)
          .where((m) => [(m as never as { nope: never }).nope, "x"]),
      '"nope" does not exist',
    ],
    [
      "unknown collected path",
      () =>
        from("club_membership", Membership)
          .by((m) => m.playerId)
          .collect((m) => (m as never as { nope: never }).nope),
      '"nope" does not exist',
    ],
    [
      "unknown far path",
      () =>
        from("club_membership", Membership)
          .by((m) => m.playerId)
          .through("club", Club, (m) => m.clubId)
          .collect((o) => (o as never as { nope: never }).nope),
      '"nope" does not exist',
    ],
    [
      "object in where",
      () =>
        from("club_membership", Membership)
          .by((m) => m.playerId)
          .where((m) => [m.status, { $ne: "x" } as never]),
      "string, number, boolean or null",
    ],
    [
      "two hops",
      () =>
        from("club_membership", Membership)
          .by((m) => m.playerId)
          .through("club", Club, (m) => m.clubId)
          .through("club", Club, () => ({}) as never),
      "at most one extra hop",
    ],
    [
      "by after through",
      () =>
        from("club_membership", Membership)
          .through("club", Club, (m) => m.clubId)
          .by(() => ({}) as never),
      "before through()",
    ],
    [
      "bad maxEntries",
      () =>
        from("club_membership", Membership)
          .by((m) => m.playerId)
          .collect((m) => m.clubId)
          .maxEntries(0),
      "positive integer",
    ],
    [
      "unknown model type",
      () => from(SightingsModel, "nope" as never),
      'has no type "nope"',
    ],
    [
      "declared root",
      () =>
        defineType({
          schema: v.object({ _computed: v.object({}) }),
          computed: {
            n: from("club_membership", Membership)
              .by((m) => m.playerId)
              .count(),
          },
        }),
      "generated",
    ],
    [
      "bad name",
      () =>
        defineType({
          schema: playerSchema,
          computed: {
            "not-a-name": from("club_membership", Membership)
              .by((m) => m.playerId)
              .count(),
          },
        }),
      "identifier",
    ],
    [
      "not a declaration",
      () =>
        defineType({
          schema: playerSchema,
          computed: { raw: { kind: "count" } as never },
        }),
      "must be built with",
    ],
    [
      "index on missing computed",
      () =>
        defineType({
          schema: playerSchema,
          indexes: (f) => [
            index((f as never as { _computed: { x: never } })._computed.x),
          ],
        }),
      "does not exist",
    ],
  ];
  for (const [label, build, message] of cases) {
    const error = assertThrows(build, Error);
    assert(
      message === "does not exist" || error instanceof ComputedDefinitionError,
      `${label}: ${error.name}`,
    );
    assert(
      error.message.includes(message),
      `${label}: "${error.message}" should mention ${message}`,
    );
  }
});
