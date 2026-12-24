import { test } from "./+harness.ts";
import { assertEquals, assertRejects, assertThrows } from "./+assert.ts";
import { computedValues, withDatabase } from "./+shared.ts";
import type { Db } from "../src/mongodb.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";
import { collection } from "../src/collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { defineType } from "../src/type-definition.ts";
import { from } from "../src/computed.ts";
import {
  ComputedTopology,
  computedTopology,
} from "../src/computed-topology.ts";
import {
  ComputedNotRegisteredError,
  ComputedUnsupportedWriteError,
  registerComputed,
  unregisterComputed,
} from "../src/computed-maintenance.ts";
import { applyComputed, checkComputed } from "../src/computed-apply.ts";
import { getSessionContext } from "../src/session.ts";

const LEAGUE = "league:leagaaaaa01";

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: refId("club"),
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
  },
});

const schemas = {
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: { player: Player, club_membership: Membership },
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
  return { topology, view: leagues.scope(LEAGUE), raw: leagues };
}

const CLUB = "club:01aaaaaaaaaaaaaaaaaaaaaaaa";

test("computed maintenance: concurrent writers on one subject all land, and the subject ends exact", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, view } = await open(db);
    const player = await view.insertOne("player", { name: "Ada" });

    await Promise.all(
      Array.from({ length: 25 }, () =>
        view.insertOne("club_membership", {
          playerId: player,
          clubId: CLUB,
          status: "active",
        }),
      ),
    );

    const stored = (await view.getById("player", player)) as {
      _computed?: { clubIds?: string[]; membershipCount?: number };
    };
    assertEquals(stored._computed?.membershipCount, 25);
    assertEquals(stored._computed?.clubIds?.length, 25);
    assertEquals((await checkComputed(db, topology)).drifts, []);
  });
});

test("computed maintenance: a full apply running during writes never overwrites a newer value", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, view } = await open(db);
    const players = await view.insertMany(
      "player",
      Array.from({ length: 12 }, (_, index) => ({ name: `P${index}` })),
    );
    const { withSession } = getSessionContext(db.client);

    const writers = Array.from({ length: 40 }, (_, index) =>
      withSession(async () => {
        await view.insertOne("club_membership", {
          playerId: players[index % players.length]!,
          clubId: CLUB,
          status: index % 3 === 0 ? "removed" : "active",
        });
      }).catch(async () => {
        await view.insertOne("club_membership", {
          playerId: players[index % players.length]!,
          clubId: CLUB,
          status: index % 3 === 0 ? "removed" : "active",
        });
      }),
    );
    const appliers = [
      applyComputed(db, topology, { subject: "player", batchSize: 3 }),
      applyComputed(db, topology, { subject: "player", batchSize: 5 }),
    ];
    await Promise.all([...writers, ...appliers]);

    assertEquals((await checkComputed(db, topology)).drifts, []);
    assertEquals(await view.countDocuments("club_membership"), 40);
  });
});

test("computed maintenance: a topology registered on the client covers every database it opens, a database registration wins", async (t) => {
  await withDatabase(t.name, async (db) => {
    const topology = computedTopology(schemas);
    registerComputed(db.client, topology);
    const sibling = db.client.db(
      `@TEST_client_registration_${crypto.randomUUID().slice(0, 8)}`,
    );
    try {
      for (const target of [db, sibling]) {
        const leagues = await scopedMultiCollection(target, "+leagues", {
          schemaManagement: "auto",
          scope: refId("league"),
          types: schemas.scopedMultiCollections["+leagues"].types,
        });
        const view = leagues.scope(LEAGUE);
        const player = await view.insertOne("player", {
          name: "Ada",
        });
        await view.insertOne("club_membership", {
          playerId: player,
          clubId: CLUB,
          status: "active",
        });
        const stored = (await view.getById("player", player)) as {
          _computed?: { membershipCount?: number };
        };
        assertEquals(
          stored._computed?.membershipCount,
          1,
          `${target.databaseName} is maintained through the client registration`,
        );
      }

      registerComputed(db, new ComputedTopology([]));
      const plain = await scopedMultiCollection(db, "+leagues", {
        schemaManagement: "auto",
        scope: refId("league"),
        types: schemas.scopedMultiCollections["+leagues"].types,
      });
      const player = await plain
        .scope(LEAGUE)
        .insertOne("player", { name: "Bob" });
      const stored = (await plain.scope(LEAGUE).getById("player", player)) as {
        _computed?: unknown;
      };
      assertEquals(
        stored._computed,
        undefined,
        "the database registration overrides the client one",
      );
    } finally {
      unregisterComputed(db.client);
      unregisterComputed(db);
      await sibling.dropDatabase();
    }
  });
});

test("computed maintenance: a node that never registered the topology cannot write computed types", async (t) => {
  await withDatabase(t.name, async (db) => {
    const unregistered = await collection(db, "people", Player);
    await assertRejects(
      () => unregistered.insertOne({ name: "Ada" }),
      ComputedNotRegisteredError,
    );
  });
});

test("computed maintenance: a bulk that inserts a document then changes its subject counts it where it ends up", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { topology, view, raw } = await open(db);
    const first = await view.insertOne("player", { name: "Ada" });
    const second = await view.insertOne("player", { name: "Grace" });

    await raw.collection.bulkWrite([
      {
        insertOne: {
          document: {
            _id: "club_membership:moved",
            _type: "club_membership",
            _scope: LEAGUE,
            playerId: first,
            clubId: CLUB,
            status: "active",
          },
        },
      },
      {
        updateOne: {
          filter: { _id: "club_membership:moved" },
          update: { $set: { playerId: second } },
        },
      },
    ]);

    assertEquals((await checkComputed(db, topology)).drifts, []);
    const stored = await view.getById("player", second);
    assertEquals(computedValues(stored._computed), {
      clubIds: [CLUB],
      membershipCount: 1,
    });
  });
});

test("computed maintenance: a raw bulk op builder is refused on a collection that feeds computed fields", async (t) => {
  await withDatabase(t.name, async (db) => {
    const Person = defineType({
      schema: v.object({ name: v.string() }),
      computed: {
        membershipCount: from("club_membership", Membership)
          .by((m) => m.playerId)
          .count(),
      },
    });
    registerComputed(
      db,
      computedTopology({
        collections: { people: Person, club_membership: Membership },
      }),
    );
    const memberships = await collection(db, "club_membership", Membership);
    assertThrows(
      () => memberships.collection.initializeOrderedBulkOp(),
      ComputedUnsupportedWriteError,
    );
    assertThrows(
      () => memberships.collection.initializeUnorderedBulkOp(),
      ComputedUnsupportedWriteError,
    );
  });
});

test("computed maintenance: an update that touches no input of a field leaves the subject alone", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { view } = await open(db);
    const player = await view.insertOne("player", { name: "Ada" });
    const membership = await view.insertOne("club_membership", {
      playerId: player,
      clubId: CLUB,
      status: "active",
    });
    await db
      .collection("+leagues")
      .updateOne(
        { _id: player as never },
        { $set: { "_computed.membershipCount": 99 } },
      );

    await view.updateOne("player", player, { name: "Ada Lovelace" });
    const untouched = (await view.getById("player", player)) as {
      _computed?: { membershipCount?: number };
    };
    assertEquals(
      untouched._computed?.membershipCount,
      99,
      "a subject's own unrelated update recomputes nothing",
    );

    await view.updateOne("club_membership", membership, { status: "removed" });
    const recomputed = (await view.getById("player", player)) as {
      _computed?: { membershipCount?: number; clubIds?: string[] };
    };
    assertEquals(
      computedValues(recomputed._computed),
      { clubIds: [], membershipCount: 99 },
      "a status change recomputes the field filtered on status, not the unfiltered count",
    );

    await view.updateOne("club_membership", membership, {
      playerId: player,
    });
    const healed = (await view.getById("player", player)) as {
      _computed?: { membershipCount?: number };
    };
    assertEquals(
      healed._computed?.membershipCount,
      1,
      "touching the subject link recomputes the count, which heals it",
    );
  });
});
