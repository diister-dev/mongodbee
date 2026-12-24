import { test } from "./+harness.ts";
import {
  assert,
  assertEquals,
  assertRejects,
  assertThrows,
} from "./+assert.ts";
import { computedValues, withDatabase } from "./+shared.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";
import { collection } from "../src/collection.ts";
import { multiCollection } from "../src/multi-collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { defineModel } from "../src/multi-collection-model.ts";
import { defineType } from "../src/type-definition.ts";
import {
  ComputedFieldWriteError,
  from,
  refuseComputedWrite,
} from "../src/computed.ts";
import {
  type ComputedSchemas,
  computedTopology,
} from "../src/computed-topology.ts";
import { registerComputed } from "../src/computed-maintenance.ts";
import type { Db } from "../src/mongodb.ts";

const LEAGUE = "league:leagaaaaa01";

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: refId("club"),
  }),
});

const Player = defineType({
  schema: v.object({ name: v.string() }),
  computed: {
    clubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .collect((m) => m.clubId)
      .maxEntries(10),
  },
});

function register(db: Db, schemas: ComputedSchemas): void {
  registerComputed(db, computedTopology(schemas));
}

const forged = { clubIds: ["club:forged"] };

async function refused(
  label: string,
  write: () => Promise<unknown>,
): Promise<void> {
  const error = await assertRejects(write, Error);
  assert(
    error instanceof ComputedFieldWriteError,
    `${label}: expected ComputedFieldWriteError, got ${error.name}: ${error.message}`,
  );
}

test("computed guard: the payload shapes an application could use to reach _computed are all refused", () => {
  const shapes: unknown[] = [
    { _computed: forged },
    { $set: { _computed: forged } },
    { $set: { "_computed.clubIds": [] } },
    { $unset: { "_computed.clubIds": "" } },
    { $push: { "_computed.clubIds": "club:x" } },
    { $inc: { "_computed.count": 1 } },
    { $setOnInsert: { _computed: forged } },
    { $rename: { name: "_computed.clubIds" } },
    [{ $set: { _computed: forged } }],
    [{ $unset: "_computed.clubIds" }],
    [{ $set: { name: "$_computed.clubIds" } }],
  ];
  for (const shape of shapes) {
    assertThrows(() => refuseComputedWrite(shape), ComputedFieldWriteError);
  }
  refuseComputedWrite({
    name: "Ada",
    nested: {
      _computed: "an application field deeper down is its own business",
    },
  });
  refuseComputedWrite({ $set: { name: "Ada" } });
  refuseComputedWrite([{ $set: { name: "Ada" } }]);
});

test("computed guard: a collection refuses every write that touches _computed", async (t) => {
  await withDatabase(t.name, async (db) => {
    register(db, {
      collections: { players: Player, club_membership: Membership },
    });
    const players = await collection(db, "players", Player);
    const id = await players.insertOne({ name: "Ada" });

    await refused("insertOne", () =>
      players.insertOne({ name: "Bob", _computed: forged } as never),
    );
    await refused("insertMany", () =>
      players.insertMany([{ name: "Bob", _computed: forged }] as never),
    );
    await refused("updateOne $set", () =>
      players.updateOne({ _id: id }, {
        $set: { "_computed.clubIds": [] },
      } as never),
    );
    await refused("updateOne $unset", () =>
      players.updateOne({ _id: id }, {
        $unset: { _computed: "" },
      } as never),
    );
    await refused("updateOne pipeline", () =>
      players.updateOne({ _id: id }, [
        { $set: { _computed: forged } },
      ] as never),
    );
    await refused("updateMany", () =>
      players.updateMany({}, { $set: { _computed: forged } } as never),
    );
    await refused("replaceOne", () =>
      players.replaceOne(
        { _id: id } as never,
        { name: "Ada", _computed: forged } as never,
      ),
    );
    await refused("findOneAndUpdate", () =>
      players.findOneAndUpdate(
        { _id: id } as never,
        { $set: { _computed: forged } } as never,
      ),
    );
    await refused("findOneAndReplace", () =>
      players.findOneAndReplace(
        { _id: id } as never,
        { name: "Ada", _computed: forged } as never,
      ),
    );
    const bulkShapes: unknown[] = [
      [{ insertOne: { document: { name: "Bob", _computed: forged } } }],
      [
        {
          updateOne: {
            filter: { _id: id },
            update: { $set: { "_computed.clubIds": [] } },
          },
        },
      ],
      [
        {
          replaceOne: {
            filter: { _id: id },
            replacement: { name: "x", _computed: forged },
          },
        },
      ],
    ];
    for (const operations of bulkShapes) {
      await refused("bulkWrite", () => players.bulkWrite(operations as never));
    }

    const stored = await players.getById(id);
    assertEquals(
      computedValues((stored as { _computed?: unknown })._computed),
      { clubIds: [] },
      "only the truth reached the document, never the forged value",
    );
  });
});

test("computed guard: a multi-collection refuses every write that touches _computed", async (t) => {
  await withDatabase(t.name, async (db) => {
    const model = defineModel("league", {
      schema: { player: Player, club_membership: Membership },
    });
    register(db, { multiCollections: { league: model.schema } });
    const league = await multiCollection(db, "league", model);
    const id = await league.insertOne("player", { name: "Ada" });

    await refused("insertOne", () =>
      league.insertOne("player", {
        name: "Bob",
        _computed: forged,
      } as never),
    );
    await refused("updateOne", () =>
      league.updateOne("player", id, { _computed: forged } as never),
    );
    await refused("updateWhere", () =>
      league.updateWhere(
        "player",
        { _id: id },
        { _computed: forged } as never,
        {} as never,
      ),
    );
    await refused("findOneAndUpdate", () =>
      league.findOneAndUpdate(
        "player",
        { _id: id },
        { _computed: forged } as never,
        {} as never,
      ),
    );
    await refused("updateMany", () =>
      league.updateMany({
        player: { [id]: { _computed: forged } },
      } as never),
    );

    const stored = await league.findOne("player", { _id: id });
    assertEquals(
      computedValues((stored as { _computed?: unknown } | null)?._computed),
      {
        clubIds: [],
      },
    );
  });
});

test("computed guard: a scoped view refuses every write that touches _computed", async (t) => {
  await withDatabase(t.name, async (db) => {
    register(db, {
      scopedMultiCollections: {
        "+leagues": {
          types: { player: Player, club_membership: Membership },
        },
      },
    });
    const scoped = await scopedMultiCollection(db, "+leagues", {
      schemaManagement: "auto",
      scope: refId("league"),
      types: { player: Player, club_membership: Membership },
    });
    const view = scoped.scope(LEAGUE);
    const id = await view.insertOne("player", { name: "Ada" });

    await refused("insertOne", () =>
      view.insertOne("player", {
        name: "Bob",
        _computed: forged,
      } as never),
    );
    await refused("updateOne", () =>
      view.updateOne("player", id, { _computed: forged } as never),
    );
    await refused("updateWhere", () =>
      view.updateWhere(
        "player",
        { _id: id },
        { _computed: forged } as never,
        {} as never,
      ),
    );
    await refused("findOneAndUpdate", () =>
      view.findOneAndUpdate(
        "player",
        { _id: id },
        { _computed: forged } as never,
        {} as never,
      ),
    );
    await refused("updateMany", () =>
      view.updateMany({
        player: { [id]: { _computed: forged } },
      } as never),
    );

    const stored = await view.findOne("player", { _id: id });
    assertEquals(
      computedValues((stored as { _computed?: unknown } | null)?._computed),
      {
        clubIds: [],
      },
    );
  });
});
