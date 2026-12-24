import process from "node:process";
import { MongoClient } from "../src/mongodb.ts";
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
import { registerComputed } from "../src/computed-maintenance.ts";
import { applyComputed } from "../src/computed-apply.ts";
import { getSessionContext } from "../src/session.ts";

const URI = process.env.MONGODBEE_TEST_URI ?? "mongodb://localhost:27017";
const ITERATIONS = Number(process.env.BENCH_ITERATIONS ?? "300");
const SCOPE = "league:benchaaaa01";
const OTHER_SCOPES = ["league:benchbbbb02", "league:benchcccc03"];

const Membership = defineType({
  schema: v.object({
    playerId: withIndex(refId("player")),
    clubId: refId("club"),
    status: v.picklist(["active", "removed"]),
    note: v.optional(v.string()),
  }),
});

const Player = defineType({
  schema: v.object({
    name: v.string(),
    userId: withIndex(v.string(), { global: true }),
  }),
  computed: {
    clubIds: from("club_membership", Membership)
      .by((m) => m.playerId)
      .where((m) => [m.status, "active"])
      .collect((m) => m.clubId),
  },
});

const Account = defineType({
  schema: v.object({ email: v.string() }),
  computed: {
    participationCount: from("player", Player)
      .by((p) => p.userId)
      .count(),
  },
});

const schemas = {
  collections: { accounts: Account },
  scopedMultiCollections: {
    "+leagues": {
      scope: refId("league"),
      types: { player: Player, club_membership: Membership },
    },
  },
};

const CLUB = "club:01aaaaaaaaaaaaaaaaaaaaaaaa";

type Stats = { median: number; p95: number; mean: number };

function stats(samples: number[]): Stats {
  const sorted = [...samples].sort((a, b) => a - b);
  const at = (q: number) =>
    sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!;
  return {
    median: at(0.5),
    p95: at(0.95),
    mean: samples.reduce((s, x) => s + x, 0) / samples.length,
  };
}

async function timed(
  times: number,
  run: (index: number) => Promise<unknown>,
): Promise<Stats> {
  const samples: number[] = [];
  for (let index = 0; index < times; index++) {
    const start = performance.now();
    await run(index);
    samples.push(performance.now() - start);
  }
  return stats(samples);
}

async function world(db: Db, maintained: boolean) {
  registerComputed(
    db,
    maintained ? computedTopology(schemas) : new ComputedTopology([]),
  );
  const leagues = await scopedMultiCollection(db, "+leagues", {
    schemaManagement: "auto",
    scope: refId("league"),
    types: schemas.scopedMultiCollections["+leagues"].types,
  });
  const accounts = await collection(db, "accounts", Account);
  return { leagues, accounts };
}

async function seedPlayers(
  db: Db,
  maintained: boolean,
  membershipsEach: number,
  count: number,
) {
  const { leagues } = await world(db, maintained);
  const view = leagues.scope(SCOPE);
  const players = await view.insertMany(
    "player",
    Array.from({ length: count }, (_, i) => ({
      name: `P${i}`,
      userId: `user:${i}`,
    })),
  );
  const memberships = players.flatMap((playerId) =>
    Array.from({ length: membershipsEach }, () => ({
      playerId,
      clubId: CLUB,
      status: "active" as const,
    })),
  );
  for (let i = 0; i < memberships.length; i += 1000)
    await view.insertMany("club_membership", memberships.slice(i, i + 1000));
  return { view, players };
}

async function perWrite(
  client: MongoClient,
  maintained: boolean,
  membershipsEach: number,
) {
  const db = client.db(
    `bench_computed_${maintained ? "on" : "off"}_${membershipsEach}_${Date.now()}`,
  );
  try {
    const { view, players } = await seedPlayers(
      db,
      maintained,
      membershipsEach,
      50,
    );
    const pick = (i: number) => players[i % players.length]!;
    const inserted: string[] = [];
    const insert = await timed(ITERATIONS, async (i) => {
      inserted.push(
        await view.insertOne("club_membership", {
          playerId: pick(i),
          clubId: CLUB,
          status: "active",
        }),
      );
    });
    const statusFlip = await timed(ITERATIONS, (i) =>
      view.updateOne("club_membership", inserted[i % inserted.length]!, {
        status: i % 2 ? "active" : "removed",
      }),
    );
    const unrelated = await timed(ITERATIONS, (i) =>
      view.updateOne("club_membership", inserted[i % inserted.length]!, {
        note: `n${i}`,
      }),
    );
    const subjectUnrelated = await timed(ITERATIONS, (i) =>
      view.updateOne("player", pick(i), { name: `N${i}` }),
    );
    const remove = await timed(Math.min(ITERATIONS, inserted.length), (i) =>
      view.deleteId("club_membership", inserted[i]!),
    );
    return { insert, statusFlip, unrelated, subjectUnrelated, remove };
  } finally {
    await db.dropDatabase();
  }
}

async function contention(client: MongoClient, maintained: boolean) {
  const db = client.db(
    `bench_contention_${maintained ? "on" : "off"}_${Date.now()}`,
  );
  try {
    const { view, players } = await seedPlayers(db, maintained, 5, 1);
    const start = performance.now();
    await Promise.all(
      Array.from({ length: 50 }, () =>
        view.insertOne("club_membership", {
          playerId: players[0]!,
          clubId: CLUB,
          status: "active",
        }),
      ),
    );
    return performance.now() - start;
  } finally {
    await db.dropDatabase();
  }
}

async function fullApply(client: MongoClient, subjects: number) {
  const db = client.db(`bench_apply_${Date.now()}`);
  try {
    await seedPlayers(db, false, 3, subjects);
    const start = performance.now();
    const result = await applyComputed(db, computedTopology(schemas), {
      subject: "player",
      batchSize: 200,
    });
    const ms = performance.now() - start;
    return { ms, perSubjectMs: ms / subjects, written: result.written };
  } finally {
    await db.dropDatabase();
  }
}

async function plans(client: MongoClient) {
  const db = client.db(`bench_plans_${Date.now()}`);
  try {
    const { leagues, accounts } = await world(db, true);
    for (const scope of [SCOPE, ...OTHER_SCOPES]) {
      const view = leagues.scope(scope);
      const players = await view.insertMany(
        "player",
        Array.from({ length: 300 }, (_, i) => ({
          name: `P${i}`,
          userId: `user:${i % 40}`,
        })),
      );
      await view.insertMany(
        "club_membership",
        players.map((playerId) => ({
          playerId,
          clubId: CLUB,
          status: "active" as const,
        })),
      );
    }
    await accounts.insertOne({ email: "a@x.test" });
    const coll = db.collection("+leagues");
    const somePlayer = (await coll.findOne({
      _type: "player",
      _scope: SCOPE,
    }))!._id;
    const winning = async (filter: Record<string, unknown>) => {
      const explained = (await coll.find(filter).explain("executionStats")) as {
        queryPlanner: { winningPlan: unknown };
        executionStats: {
          totalDocsExamined: number;
          totalKeysExamined: number;
          nReturned: number;
        };
      };
      const stages: string[] = [];
      const walk = (node: unknown) => {
        if (!node || typeof node !== "object") return;
        const n = node as {
          stage?: string;
          indexName?: string;
          inputStage?: unknown;
          inputStages?: unknown[];
        };
        if (n.stage)
          stages.push(n.indexName ? `${n.stage}(${n.indexName})` : n.stage);
        walk(n.inputStage);
        for (const child of n.inputStages ?? []) walk(child);
      };
      walk(explained.queryPlanner.winningPlan);
      const { totalDocsExamined, totalKeysExamined, nReturned } =
        explained.executionStats;
      return {
        plan: stages.join(" < "),
        docsExamined: totalDocsExamined,
        keysExamined: totalKeysExamined,
        returned: nReturned,
      };
    };
    return {
      scopedRecompute: await winning({
        _type: "club_membership",
        status: "active",
        playerId: { $in: [somePlayer] },
        _scope: SCOPE,
      }),
      globalSubjectRecompute: await winning({
        _type: "player",
        userId: { $in: ["user:1"] },
      }),
      subjectRead: await winning({
        _type: "player",
        _id: { $in: [somePlayer] },
      }),
    };
  } finally {
    await db.dropDatabase();
  }
}

const round = (value: number) => Math.round(value * 100) / 100;
const show = (label: string, off: Stats, on: Stats) =>
  console.log(
    `${label.padEnd(34)} off ${String(round(off.median)).padStart(6)} ms (p95 ${String(round(off.p95)).padStart(6)})   on ${String(round(on.median)).padStart(6)} ms (p95 ${String(
      round(on.p95),
    ).padStart(6)})   x${round(on.median / off.median)}`,
  );

const client = new MongoClient(URI);
await client.connect();
getSessionContext(client);
try {
  for (const membershipsEach of [1, 10, 100]) {
    const off = await perWrite(client, false, membershipsEach);
    const on = await perWrite(client, true, membershipsEach);
    console.log(
      `\n== per write, player with ${membershipsEach} memberships, ${ITERATIONS} samples each`,
    );
    show("insert membership", off.insert, on.insert);
    show("flip membership status", off.statusFlip, on.statusFlip);
    show("update unrelated membership field", off.unrelated, on.unrelated);
    show("update player name", off.subjectUnrelated, on.subjectUnrelated);
    show("delete membership", off.remove, on.remove);
  }
  const contentionOff = await contention(client, false);
  const contentionOn = await contention(client, true);
  console.log(
    `\n== 50 concurrent inserts on ONE player: off ${round(contentionOff)} ms, on ${round(contentionOn)} ms`,
  );
  const apply = await fullApply(client, 10_000);
  console.log(
    `\n== full apply, 10000 players x 3 memberships: ${round(apply.ms)} ms (${round(apply.perSubjectMs)} ms per subject, ${apply.written} written)`,
  );
  console.log("\n== query plans");
  console.log(JSON.stringify(await plans(client), null, 2));
} finally {
  await client.close();
}
