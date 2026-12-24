import { test } from "./+harness.ts";
import { assert, assertEquals } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { removeField } from "../src/sanitizer.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";

const LEAGUE = "league:leagaaaaa01";

test("updateOne: removeField() unsets a field (parity with multiCollection)", async () => {
  await withDatabase("smc-removefield", async (db) => {
    const catalog = await scopedMultiCollection(db, "catalog", {
      schemaManagement: "auto",
      scope: refId("league"),
      types: {
        user: {
          name: v.string(),
          nickname: v.optional(v.string()),
        },
      },
    });
    const league = catalog.scope(LEAGUE);

    const id = await league.insertOne("user", {
      name: "Alice",
      nickname: "Al",
    });

    // removeField() should $unset nickname while keeping name
    await league.updateOne("user", id, { nickname: removeField() });

    const after = await league.getById("user", id);
    assertEquals(after.name, "Alice");
    assert(!("nickname" in after), "nickname should be unset");
  });
});

test("updateMany: removeField() works across docs", async () => {
  await withDatabase("smc-removefield-many", async (db) => {
    const catalog = await scopedMultiCollection(db, "catalog", {
      schemaManagement: "auto",
      scope: refId("league"),
      types: {
        user: { name: v.string(), nickname: v.optional(v.string()) },
      },
    });
    const league = catalog.scope(LEAGUE);

    const id1 = await league.insertOne("user", { name: "A", nickname: "a" });
    const id2 = await league.insertOne("user", { name: "B", nickname: "b" });

    await league.updateMany({
      user: {
        [id1]: { nickname: removeField() },
        [id2]: { name: "B2" },
      },
    });

    const a = await league.getById("user", id1);
    const b = await league.getById("user", id2);
    assert(!("nickname" in a), "id1 nickname unset");
    assertEquals(b.name, "B2");
    assertEquals(b.nickname, "b");
  });
});
