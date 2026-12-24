/**
 * Lookup sub-pipeline / index visibility regression tests.
 *
 * The stage builders must emit the lookup sub-pipeline's constants (`_type`,
 * `_scope`) as query operators and keep ONLY the correlated join key in
 * `$expr`. The planner does not accept an `$expr` equality as subsuming a
 * `partialFilterExpression`, so an `$expr`-only match makes the partial
 * indexes created by `withIndex` invisible and every lookup degrades to
 * scanning the whole scope (measured: 59 s vs 0.35 s on a 10k-doc scope).
 *
 * These tests lock:
 * - the emitted `$match` shape (constants outside `$expr`),
 * - planner behaviour via `explain()` (partial index used, keys bounded),
 * - cross-scope isolation of every lookup form after the change.
 */
import { test } from "./+harness.ts";
import { assert, assertEquals } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import {
  type AggregationStage,
  scopedMultiCollection,
} from "../src/scoped-multi-collection.ts";
import * as v from "../src/schema.ts";
import { refId } from "../src/ids.ts";
import { withIndex } from "../src/indexes.ts";

const LEAGUE_A = "league:leagaaaaa01";
const LEAGUE_B = "league:leagbbbbb02";

async function makeCatalog(
  db: Parameters<Parameters<typeof withDatabase>[1]>[0],
) {
  return await scopedMultiCollection(db, "catalog", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: {
      player: {
        name: v.string(),
      },
      badge: {
        playerId: withIndex(v.string()),
        label: v.string(),
      },
    },
  });
}

/** Extract the `$lookup` stage stats from an executionStats explain. */
function lookupStats(explain: any): {
  indexesUsed: string[];
  collectionScans: number;
  totalKeysExamined: number;
} {
  const stage = explain.stages?.find((s: any) => s.$lookup);
  assert(
    stage,
    `expected a $lookup stage in explain output, got ${JSON.stringify(
      Object.keys(explain),
    )}`,
  );
  return {
    indexesUsed: stage.indexesUsed ?? [],
    collectionScans: stage.collectionScans ?? 0,
    totalKeysExamined: stage.totalKeysExamined ?? 0,
  };
}

test("lookup: the join key is the lookup's own fields, the constants stay query operators, and $expr is gone", async () => {
  await withDatabase("smc-lookup-shape", async (db) => {
    const catalog = await makeCatalog(db);
    const leagueA = catalog.scope(LEAGUE_A);

    let captured: AggregationStage[] = [];
    await leagueA.aggregate((stage) => {
      captured = [
        stage.match("player", {}),
        stage.lookup("badge", "_id", "playerId", "badges"),
        stage.anyLookup("_id", "playerId", "anyBadges"),
      ];
      return captured;
    });

    const lookupOf = (stage: AggregationStage) =>
      stage.$lookup as {
        localField: string;
        foreignField: string;
        let: Record<string, unknown>;
        pipeline: AggregationStage[];
      };
    // Two `let` + `$expr` joins on one row, one on an absent local field, ran
    // over 15 s on Mongo 8 for 6000 rows against 20000; the keyed form runs in
    // 0.4 s and matches an array local value element by element. `_scope` (and
    // `_type` for the typed lookup) stay plain query-operator constraints, and
    // `$$localValue` stays bound for user stages that read it.
    const typed = lookupOf(captured[1]);
    assertEquals(typed.localField, "_id");
    assertEquals(typed.foreignField, "playerId");
    assertEquals(typed.let, { localValue: "$_id" });
    assertEquals(typed.pipeline[0].$match, {
      _type: "badge",
      _scope: LEAGUE_A,
    });
    const any = lookupOf(captured[2]);
    assertEquals(any.localField, "_id");
    assertEquals(any.foreignField, "playerId");
    assertEquals(any.pipeline[0].$match, { _scope: LEAGUE_A });
  });
});

test("lookup: planner uses the withIndex-created partial index", async () => {
  await withDatabase("smc-lookup-partial-idx", async (db) => {
    const catalog = await makeCatalog(db);
    const leagueA = catalog.scope(LEAGUE_A);
    const leagueB = catalog.scope(LEAGUE_B);

    const N = 50;
    const seed = async (view: typeof leagueA, prefix: string) => {
      const ids = await view.insertMany(
        "player",
        Array.from({ length: N }, (_, i) => ({ name: `${prefix}-${i}` })),
      );
      await view.insertMany(
        "badge",
        ids.map((playerId, i) => ({
          playerId,
          label: `${prefix}-badge-${i}`,
        })),
      );
    };
    await seed(leagueA, "p");
    // Same volume in another scope: an un-scoped or $expr-only lookup would
    // have to wade through these keys too.
    await seed(leagueB, "q");

    // Capture the pipeline the library actually emits, then explain it.
    let captured: AggregationStage[] = [];
    await leagueA.aggregate((stage) => {
      captured = [
        stage.match("player", {}),
        stage.lookup("badge", "_id", "playerId", "badges"),
      ];
      return captured;
    });

    const explain = await db
      .collection("catalog")
      .aggregate([
        // Mirrors the scope guard the ScopedView prepends in aggregate().
        { $match: { _scope: LEAGUE_A } },
        ...captured,
      ])
      .explain("executionStats");

    const stats = lookupStats(explain);
    assert(
      stats.indexesUsed.includes("_scope__type_badge_playerId"),
      `expected the withIndex partial index to be used, got ${JSON.stringify(
        stats.indexesUsed,
      )}`,
    );
    assertEquals(stats.collectionScans, 0);
    // Each of the N sub-plans should examine ~1 key. The $expr-only shape
    // examined every (scope, type) key per input row: ≥ N * 2N = 5000 here.
    assert(
      stats.totalKeysExamined <= N * 4,
      `lookup examined ${stats.totalKeysExamined} keys — partial index not ` +
        `driving the sub-pipeline (expected ≤ ${N * 4})`,
    );
  });
});

test("lookup: every form stays scope-isolated after the mixed-match change", async () => {
  await withDatabase("smc-lookup-isolation", async (db) => {
    const catalog = await makeCatalog(db);
    const leagueA = catalog.scope(LEAGUE_A);
    const leagueB = catalog.scope(LEAGUE_B);

    const pidA = await leagueA.insertOne("player", { name: "Alice" });
    await leagueA.insertOne("badge", { playerId: pidA, label: "in-A" });
    // Adversarial: a badge in ANOTHER scope pointing at A's player id.
    await leagueB.insertOne("badge", { playerId: pidA, label: "in-B" });

    // String form
    const viaString = await leagueA.aggregate((stage) => [
      stage.match("player", {}),
      stage.lookup("badge", "_id", "playerId", "badges"),
    ]);
    assertEquals(viaString.length, 1);
    assertEquals(viaString[0].badges.length, 1);
    assertEquals(viaString[0].badges[0].label, "in-A");
    assertEquals(viaString[0].badges[0]._scope, LEAGUE_A);

    // Options form with a user sub-pipeline (appended AFTER the scope guard)
    const viaOptions = await leagueA.aggregate((stage) => [
      stage.match("player", {}),
      stage.lookup("badge", "_id", "playerId", {
        as: "badges",
        pipeline: (s) => [s.sort({ label: 1 })],
      }),
    ]);
    assertEquals(viaOptions[0].badges.length, 1);
    assertEquals(viaOptions[0].badges[0].label, "in-A");

    // anyLookup (no _type pin — _scope pin must still hold)
    const viaAny = await leagueA.aggregate((stage) => [
      stage.match("player", {}),
      stage.anyLookup("_id", "playerId", "badges"),
    ]);
    assertEquals(viaAny[0].badges.length, 1);
    assertEquals(viaAny[0].badges[0]._scope, LEAGUE_A);
  });
});

test("lookup: multi-scope view sees its scopes, nothing beyond", async () => {
  await withDatabase("smc-lookup-multiscope", async (db) => {
    const catalog = await makeCatalog(db);
    const leagueA = catalog.scope(LEAGUE_A);
    const leagueB = catalog.scope(LEAGUE_B);
    const leagueC = catalog.scope("league:leagccccc03");

    const pidA = await leagueA.insertOne("player", { name: "Alice" });
    await leagueA.insertOne("badge", { playerId: pidA, label: "in-A" });
    await leagueB.insertOne("badge", { playerId: pidA, label: "in-B" });
    await leagueC.insertOne("badge", { playerId: pidA, label: "in-C" });

    const rows = await catalog
      .scopes([LEAGUE_A, LEAGUE_B])
      .aggregate((stage) => [
        stage.match("player", {}),
        stage.lookup("badge", "_id", "playerId", {
          as: "badges",
          pipeline: (s) => [s.sort({ label: 1 })],
        }),
      ]);
    assertEquals(rows.length, 1);
    // A and B badges are reachable; C must never be.
    assertEquals(
      rows[0].badges.map((b: { label: string }) => b.label),
      ["in-A", "in-B"],
    );
  });
});
