// withSession ABORT path: a throw inside `withSession` must roll back BOTH a
// scoped-view write and a write to a plain sibling collection sharing the same
// MongoClient. The commit path is covered by
// scoped-multi-collection-any.test.ts ("withSession: scoped + plain collection
// commit together") — this is its mirror image on the failure side.

import { test } from "./+harness.ts";
import { assert, assertEquals, assertRejects } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import { collection } from "../src/collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import * as v from "../src/schema.ts";
import { dbId, refId } from "../src/ids.ts";

const LEAGUE_A = "league:leagaaaaa01";

async function makeCatalog(
  db: Parameters<Parameters<typeof withDatabase>[1]>[0],
) {
  return await scopedMultiCollection(db, "catalog", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: {
      club: { name: v.string(), sponsorId: v.string() },
      member: { name: v.string(), clubId: v.string() },
    },
  });
}

test("withSession: a throw rolls back the scoped write AND the plain collection write", async () => {
  await withDatabase("smc2-sess-rollback", async (db) => {
    const audit = await collection(db, "audit", {
      _id: dbId("audit"),
      message: v.string(),
    });
    const catalog = await makeCatalog(db);
    const league = catalog.scope(LEAGUE_A);

    // Both writes happen inside one transaction; the final throw must abort it.
    const boom = new Error("boom — abort the whole transaction");
    await assertRejects(
      () =>
        catalog.withSession(async () => {
          await league.insertOne("club", {
            name: "Tx Co",
            sponsorId: "sponsor:9",
          });
          await audit.insertOne({ message: "club created" });
          throw boom;
        }),
      Error,
      "abort the whole transaction",
    );

    // Neither write survived — the transaction rolled everything back.
    assertEquals(
      await league.countDocuments("club"),
      0,
      "scoped write rolled back",
    );
    assertEquals(await audit.countDocuments({}), 0, "plain write rolled back");
  });
});

test("withSession: a write that succeeds BEFORE the transaction still stands; only the aborted batch rolls back", async () => {
  await withDatabase("smc2-sess-rollback-pre", async (db) => {
    const catalog = await makeCatalog(db);
    const league = catalog.scope(LEAGUE_A);

    // A committed write OUTSIDE the failing transaction.
    await league.insertOne("club", {
      name: "Committed",
      sponsorId: "sponsor:1",
    });

    await assertRejects(
      () =>
        catalog.withSession(async () => {
          await league.insertOne("club", {
            name: "Doomed",
            sponsorId: "sponsor:2",
          });
          await league.insertOne("member", {
            name: "AlsoDoomed",
            clubId: "club:x",
          });
          throw new Error("rollback please");
        }),
      Error,
      "rollback please",
    );

    // Only the pre-existing doc remains; both doomed writes were rolled back.
    const clubs = await league.find("club");
    assertEquals(clubs.length, 1);
    assertEquals(clubs[0].name, "Committed");
    assertEquals(await league.countDocuments("member"), 0);
    assert(
      clubs.every((o) => o.sponsorId === "sponsor:1"),
      "the doomed club (sponsor:2) must not have persisted",
    );
  });
});
