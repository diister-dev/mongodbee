// Verrou — `let.localValue` is the correlated join binding of every
// `lookup`/`anyLookup` sub-pipeline; a user `let` must not be able to
// redefine it.
//
// Regression it guards: the stage builders emitted
// `let: { localValue: "$<localField>", ...options.let }`, so a caller passing
// `let: { localValue: <anything> }` silently REPOINTED the join — the
// sub-pipeline's `$expr: { $eq: ["$<foreignField>", "$$localValue"] }`
// compared against the caller's expression instead of the local field, and
// every joined array was quietly wrong. Both duplicated builders in
// multi-collection (paginate's and aggregate's) and the scoped builder are
// covered.

import { test } from "./+harness.ts";
import { assertRejects } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import { multiCollection } from "../src/multi-collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";

const LEAGUE = "league:leagaaaaa01";

test("lookup: let.localValue is refused (multi aggregate builder)", async () => {
  await withDatabase("lookup-let-reserved-multi-agg", async (db) => {
    const catalog = await multiCollection(db, "catalog", {
      player: { name: v.string() },
      badge: { playerId: v.string(), label: v.string() },
    });
    await assertRejects(
      () =>
        catalog.aggregate((stage) => [
          stage.match("player", {}),
          stage.lookup("badge", "_id", "playerId", {
            as: "badges",
            let: { localValue: "$name" },
          }),
        ]),
      Error,
      "localValue",
    );
  });
});

test("lookup: let.localValue is refused (multi paginate builder)", async () => {
  await withDatabase("lookup-let-reserved-multi-pag", async (db) => {
    const catalog = await multiCollection(db, "catalog", {
      player: { name: v.string() },
      badge: { playerId: v.string(), label: v.string() },
    });
    await assertRejects(
      () =>
        catalog.paginate(
          "player",
          {},
          {
            pipeline: (stage) => [
              stage.lookup("badge", "_id", "playerId", {
                as: "badges",
                let: { localValue: "$name" },
              }),
            ],
          },
        ),
      Error,
      "localValue",
    );
  });
});

test("lookup: let.localValue is refused (scoped builder, lookup + anyLookup)", async () => {
  await withDatabase("lookup-let-reserved-scoped", async (db) => {
    const catalog = await scopedMultiCollection(db, "catalog", {
      schemaManagement: "auto",
      scope: refId("league"),
      types: {
        player: { name: v.string() },
        badge: { playerId: v.string(), label: v.string() },
      },
    });
    const view = catalog.scope(LEAGUE);
    await assertRejects(
      () =>
        view.aggregate((stage) => [
          stage.match("player", {}),
          stage.lookup("badge", "_id", "playerId", {
            as: "badges",
            let: { localValue: "$name" },
          }),
        ]),
      Error,
      "localValue",
    );
    await assertRejects(
      () =>
        view.aggregate((stage) => [
          stage.match("player", {}),
          stage.anyLookup("_id", "playerId", {
            as: "any",
            let: { localValue: "$name" },
          }),
        ]),
      Error,
      "localValue",
    );
  });
});
