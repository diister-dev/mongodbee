import { test } from "./+harness.ts";
import { assert, assertEquals, assertExists } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import { collection } from "../src/collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import * as v from "../src/schema.ts";
import { dbId, refId } from "../src/ids.ts";

const LEAGUE_A = "league:leagaaaaa01";
const LEAGUE_B = "league:leagbbbbb02";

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

test("findOneAny: cross-type filter, scoped — does not leak other scopes", async () => {
  await withDatabase("smc-any-findone", async (db) => {
    const catalog = await makeCatalog(db);
    const a = catalog.scope(LEAGUE_A);
    const b = catalog.scope(LEAGUE_B);

    await a.insertOne("club", { name: "Acme", sponsorId: "sponsor:1" });
    await a.insertOne("member", { name: "Bob", clubId: "club:x" });
    await b.insertOne("club", { name: "Globex", sponsorId: "sponsor:1" });

    // Untyped probe: any doc with sponsorId "sponsor:1" in scope A → the club.
    const hit = await a.findOneAny({ _type: "club", sponsorId: "sponsor:1" });
    assertExists(hit);
    assertEquals((hit as { name: string }).name, "Acme");
    assertEquals(hit._scope, LEAGUE_A);

    // Same filter from scope B → Globex, never Acme.
    const hitB = await b.findOneAny({ _type: "club", sponsorId: "sponsor:1" });
    assertEquals((hitB as { name: string }).name, "Globex");
  });
});

test("findAny: returns all cross-type matches within the scope only", async () => {
  await withDatabase("smc-any-findall", async (db) => {
    const catalog = await makeCatalog(db);
    const a = catalog.scope(LEAGUE_A);
    const b = catalog.scope(LEAGUE_B);

    await a.insertOne("club", { name: "Acme", sponsorId: "sponsor:1" });
    await a.insertOne("member", { name: "Bob", clubId: "club:x" });
    await b.insertOne("club", { name: "Globex", sponsorId: "sponsor:1" });

    // No _type filter → both docs in scope A (club + member), none from B.
    const all = await a.findAny({});
    assertEquals(all.length, 2);
    assert(all.every((d) => d._scope === LEAGUE_A));
  });
});

test("withSession: scoped + plain collection commit together (session propagates)", async () => {
  await withDatabase("smc-any-session", async (db) => {
    // A global plain collection + a scoped multi-collection sharing one client.
    const audit = await collection(db, "audit", {
      _id: dbId("audit"),
      message: v.string(),
    });
    const catalog = await makeCatalog(db);

    // Cross-collection transaction: write to both inside one withSession.
    await catalog.withSession(async () => {
      await catalog.scope(LEAGUE_A).insertOne("club", {
        name: "Tx Co",
        sponsorId: "sponsor:9",
      });
      await audit.insertOne({ message: "club created" });
    });

    // Both writes are visible → session propagated to both via AsyncLocalStorage.
    assertEquals(await catalog.scope(LEAGUE_A).countDocuments("club"), 1);
    assertEquals(await audit.countDocuments({}), 1);
  });
});
