import { test } from "../+harness.ts";
import { assert, assertEquals, assertRejects } from "../+assert.ts";
import * as v from "../../src/schema.ts";
import { dbId, refId } from "../../src/ids.ts";
import { withIndex } from "../../src/indexes.ts";
import {
  migrationDefinition,
  type SchemasDefinition,
} from "../../src/migration/mod.ts";
import { personal, personId } from "../../src/privacy/mod.ts";
import {
  runScenario,
  type SeedScenario,
  SKIP,
} from "../../src/scenario/mod.ts";

function birth(schemas: SchemasDefinition) {
  return migrationDefinition("2026_01_01_0900_GEN01@gen", "gen", {
    parent: null,
    schemas,
    migrate: (b) => b.compile(),
  });
}

const USERS = {
  _id: personId("user"),
  firstname: personal(v.pipe(v.string(), v.minLength(2)), { role: "direct" }),
};

const LEAGUE = "league:01j5zk0a1b2c3d4e5f6g7h8j9k";
const OTHER = "league:01j5zk0a1b2c3d4e5f6g7h8j9m";
const USER = "user:01j5zk3v8n2q4x6y8z0b1c3d5e";

const SCOPED = birth({
  collections: { "+users": USERS },
  scopedMultiCollections: {
    "+league": {
      scope: refId("league"),
      types: {
        overview: { _id: refId("league"), title: v.string() },
        player: {
          _id: personId("player", { of: ["user"] }),
          userId: refId("user"),
        },
        scan: {
          _id: dbId("scan"),
          playerId: refId("player"),
          sourceId: v.optional(withIndex(refId("player"), { global: true })),
        },
      },
    },
  },
});

function scopedAnchors(scanScope: string, sourceScope?: string) {
  const player = (scope: string, id: string) => ({
    _id: id,
    _type: "player",
    _scope: scope,
    userId: USER,
  });
  return {
    collections: { "+users": [{ _id: USER, firstname: "Ada" }] },
    scopedMultiCollections: {
      "+league": [
        { _id: LEAGUE, _type: "overview", _scope: LEAGUE, title: "A" },
        { _id: OTHER, _type: "overview", _scope: OTHER, title: "B" },
        player(LEAGUE, "player:01j5zk9a1b2c3d4e5f6g7h8j01"),
        player(OTHER, "player:01j5zk9a1b2c3d4e5f6g7h8j02"),
        {
          _id: "scan:01j5zk9a1b2c3d4e5f6g7h8j03",
          _type: "scan",
          _scope: scanScope,
          playerId: "player:01j5zk9a1b2c3d4e5f6g7h8j01",
          ...(sourceScope !== undefined && {
            sourceId:
              sourceScope === LEAGUE
                ? "player:01j5zk9a1b2c3d4e5f6g7h8j01"
                : "player:01j5zk9a1b2c3d4e5f6g7h8j02",
          }),
        },
      ],
    },
  };
}

test("seed-at 1: the oracle reports a scoped reference into another scope", async () => {
  const { report } = await runScenario({
    migrations: [SCOPED],
    scenario: {
      name: "cross-scope",
      birth: SCOPED.id,
      anchors: scopedAnchors(OTHER),
    },
  });
  const cross = report.violations.filter(
    (x) => x.kind === "cross_scope_reference",
  );
  assertEquals(
    cross.map((x) => [x.target, x.count]),
    [["scopedMultiCollections/+league/scan", 1]],
  );
  assert(!report.ok);
});

test("seed-at 1: a reference whose index spans scopes may cross them", async () => {
  const { report } = await runScenario({
    migrations: [SCOPED],
    scenario: {
      name: "global-index",
      birth: SCOPED.id,
      anchors: scopedAnchors(LEAGUE, OTHER),
    },
  });
  assertEquals(report.violations, []);
});

const MODELS = birth({
  collections: {
    "+users": USERS,
    leagues: { _id: refId("league"), name: v.string() },
  },
  multiModels: {
    league: {
      badge: { _id: dbId("badge"), owner: refId("user") },
      scan: { _id: dbId("scan"), badgeId: refId("badge") },
    },
  },
});

test("seed-at 1: the oracle reports a multi-model reference into another instance", async () => {
  const { report } = await runScenario({
    migrations: [MODELS],
    scenario: {
      name: "cross-instance",
      birth: MODELS.id,
      anchors: {
        collections: {
          "+users": [{ _id: USER, firstname: "Ada" }],
          leagues: [
            { _id: LEAGUE, name: "A" },
            { _id: OTHER, name: "B" },
          ],
        },
        multiModels: {
          [LEAGUE]: {
            modelType: "league",
            content: [
              {
                _id: "badge:01j5zk9a1b2c3d4e5f6g7h8j01",
                _type: "badge",
                owner: USER,
              },
            ],
          },
          [OTHER]: {
            modelType: "league",
            content: [
              {
                _id: "scan:01j5zk9a1b2c3d4e5f6g7h8j02",
                _type: "scan",
                badgeId: "badge:01j5zk9a1b2c3d4e5f6g7h8j01",
              },
            ],
          },
        },
      },
    },
  });
  assertEquals(
    report.violations.map((x) => [x.kind, x.target]),
    [["cross_scope_reference", "multiModels/league/scan"]],
  );
});

test("seed-at 1: world.pick stays in the current scope unless asked to cross", async () => {
  const crossed: boolean[] = [];
  const { state, report } = await runScenario({
    migrations: [SCOPED],
    scenario: {
      name: "pick-scope",
      birth: SCOPED.id,
      shape: {
        "+users": 4,
        overview: 3,
        player: { per: "scope", count: 3 },
        scan: { per: "scope", count: 4 },
      },
      rules: {
        scan: {
          playerId: ({ pick }) => pick("player")!._id,
          sourceId: ({ pick, scope }) => {
            const other = pick("player", (p) => p._scope !== scope, {
              acrossScopes: true,
            });
            crossed.push(other !== undefined);
            return other?._id ?? SKIP;
          },
        },
      },
    },
  });
  assert(report.ok, JSON.stringify(report.violations));
  const docs = state.scopedMultiCollections["+league"].content;
  const scopeOf = new Map(
    docs.filter((d) => d._type === "player").map((p) => [p._id, p._scope]),
  );
  for (const scan of docs.filter((d) => d._type === "scan")) {
    assertEquals(scopeOf.get(scan.playerId), scan._scope);
  }
  assert(crossed.length > 0 && crossed.every(Boolean));
});

const OWNED = birth({
  collections: {
    "+users": USERS,
    notes: {
      _id: personal(dbId("note"), { of: "user" }),
      owner: v.object({ userId: refId("user") }),
      text: v.string(),
    },
    drafts: {
      _id: dbId("draft"),
      userId: v.optional(refId("user")),
    },
    loose: { _id: dbId("loose"), text: v.string() },
  },
});

test("seed-at 2: per links a nested owner path and an optional reference to the parent", async () => {
  const { state, report } = await runScenario({
    migrations: [OWNED],
    scenario: {
      name: "per-nested",
      birth: OWNED.id,
      shape: {
        "+users": 5,
        notes: { per: "user", count: 2 },
        drafts: { per: "user", count: 3 },
      },
    },
  });
  assert(report.ok, JSON.stringify(report.violations));
  const users = state.collections["+users"].content.map((u) => u._id);
  const count = (
    docs: Record<string, unknown>[],
    read: (d: any) => unknown,
  ) => {
    const by = new Map<unknown, number>();
    for (const d of docs) by.set(read(d), (by.get(read(d)) ?? 0) + 1);
    return users.map((u) => by.get(u) ?? 0);
  };
  assertEquals(
    count(state.collections.notes.content, (d) => d.owner.userId),
    users.map(() => 2),
  );
  assertEquals(
    count(state.collections.drafts.content, (d) => d.userId),
    users.map(() => 3),
  );
});

test("seed-at 2: per without a reference path to the parent is an error", async () => {
  await assertRejects(
    () =>
      runScenario({
        migrations: [OWNED],
        scenario: {
          name: "per-unlinked",
          birth: OWNED.id,
          shape: { "+users": 2, loose: { per: "user", count: 1 } },
        },
      }),
    Error,
    "no reference path",
  );
});

test("seed-at 2: a rule on the per path must return the parent's id", async () => {
  const agreeing = await runScenario({
    migrations: [OWNED],
    scenario: {
      name: "per-rule-ok",
      birth: OWNED.id,
      shape: { "+users": 2, drafts: { per: "user", count: 1 } },
      rules: { drafts: { userId: ({ parent }) => parent!._id } },
    },
  });
  assert(agreeing.report.ok, JSON.stringify(agreeing.report.violations));
  const conflicting = await runScenario({
    migrations: [OWNED],
    scenario: {
      name: "per-rule-conflict",
      birth: OWNED.id,
      shape: { "+users": 2, drafts: { per: "user", count: 1 } },
      rules: { drafts: { userId: () => USER } },
    },
  });
  assert(!conflicting.report.ok);
  assert(
    conflicting.report.violations.some(
      (x) => x.kind === "generation" && x.message.includes("userId"),
    ),
    JSON.stringify(conflicting.report.violations),
  );
});

const SIBLINGS = birth({
  collections: {
    "+users": USERS,
    leagues: { _id: refId("league"), name: v.string() },
    players: {
      _id: personId("player", { of: ["user"] }),
      userId: refId("user"),
      leagueId: refId("league"),
    },
    scans: {
      _id: personal(dbId("scan"), { of: "player" }),
      playerId: refId("player"),
      leagueId: refId("league"),
    },
  },
});

test("seed-at 2: a per child inherits the parent's reference to the same space", async () => {
  const { state, report } = await runScenario({
    migrations: [SIBLINGS],
    scenario: {
      name: "siblings",
      birth: SIBLINGS.id,
      shape: {
        "+users": 3,
        leagues: 4,
        players: 6,
        scans: { per: "players", count: 3 },
      },
    },
  });
  assert(report.ok, JSON.stringify(report.violations));
  const byId = new Map(
    state.collections.players.content.map((p) => [p._id, p]),
  );
  for (const scan of state.collections.scans.content) {
    assertEquals(scan.leagueId, byId.get(scan.playerId)!.leagueId);
  }
});

test("seed-at 3: a rule on a path the schema does not declare is rejected", async () => {
  await assertRejects(
    () =>
      runScenario({
        migrations: [OWNED],
        scenario: {
          name: "bad-rule",
          birth: OWNED.id,
          shape: { "+users": 1, notes: 1 },
          rules: { notes: { "owner.userid": () => USER } },
        },
      }),
    Error,
    '"owner.userid"',
  );
});

test("seed-at 4: finalize sees the minted _id of a type that does not declare one", async () => {
  const M = birth({
    collections: { "+users": USERS },
    multiCollections: {
      "+auth": { password: { userId: refId("user"), hash: v.string() } },
    },
  });
  const seen: unknown[] = [];
  const { state, report } = await runScenario({
    migrations: [M],
    scenario: {
      name: "finalize-id",
      birth: M.id,
      shape: { "+users": 2, password: { per: "user", count: 1 } },
      finalize: {
        password: ({ doc }) => {
          seen.push(doc._id);
          return { ...doc, hash: `hash-of-${doc._id}` };
        },
      },
    },
  });
  assert(report.ok, JSON.stringify(report.violations));
  assertEquals(seen.length, 2);
  for (const doc of state.multiCollections["+auth"].content) {
    assertEquals(doc.hash, `hash-of-${doc._id}`);
  }
});

test("seed-at 5: a deferred finalize of the scope singleton sees the documents generated after it", async () => {
  const { state, report } = await runScenario({
    migrations: [SCOPED],
    scenario: {
      name: "deferred",
      birth: SCOPED.id,
      shape: {
        "+users": 3,
        overview: 2,
        player: { per: "scope", count: 2 },
      },
      finalize: {
        overview: {
          deferred: true,
          run: ({ doc, docs }) => ({
            ...doc,
            title: `${docs("player").length} players, ${docs("+users").length} users`,
          }),
        },
      },
    },
  });
  assert(report.ok, JSON.stringify(report.violations));
  const infos = state.scopedMultiCollections["+league"].content.filter(
    (d) => d._type === "overview",
  );
  assertEquals(
    infos.map((i) => i.title),
    ["2 players, 3 users", "2 players, 3 users"],
  );
  for (const info of infos) assertEquals(info._id, info._scope);
});

test("seed-at 6: finalize and after may be async and stay deterministic", async () => {
  const scenario: SeedScenario = {
    name: "async",
    birth: OWNED.id,
    shape: { "+users": 3, loose: 2 },
    finalize: {
      loose: async ({ doc, int }) => {
        await new Promise((r) => setTimeout(r, 1));
        return { ...doc, text: `t${int(0, 1000)}` };
      },
    },
    after: async ({ state }) => {
      await Promise.resolve();
      state.collections.loose.content[0].text = "first";
    },
  };
  const first = await runScenario({ migrations: [OWNED], scenario });
  const second = await runScenario({ migrations: [OWNED], scenario });
  assert(first.report.ok, JSON.stringify(first.report.violations));
  assertEquals(first.state, second.state);
  const texts = first.state.collections.loose.content.map((d) => d.text);
  assertEquals(texts[0], "first");
  assert(/^t\d+$/.test(String(texts[1])), String(texts[1]));
});

test("seed-at 7: only named targets and what their references need are generated", async () => {
  const { state, report } = await runScenario({
    migrations: [SIBLINGS],
    scenario: { name: "defaults", birth: SIBLINGS.id, shape: { scans: 2 } },
  });
  assert(report.ok, JSON.stringify(report.violations));
  assertEquals(state.collections.scans.content.length, 2);
  assertEquals(report.onDemand, {
    "collections/+users/": 1,
    "collections/leagues/": 1,
    "collections/players/": 1,
  });
  const quiet = await runScenario({
    migrations: [OWNED],
    scenario: { name: "quiet", birth: OWNED.id, shape: { loose: 2 } },
  });
  assertEquals(quiet.report.generated, { "collections/loose/": 2 });
  assertEquals(quiet.report.onDemand, {});
  const counted = await runScenario({
    migrations: [OWNED],
    scenario: {
      name: "counted",
      birth: OWNED.id,
      defaultCount: 2,
      shape: { loose: 1 },
    },
  });
  assertEquals(counted.report.generated["collections/loose/"], 1);
  assertEquals(counted.report.generated["collections/drafts/"], 2);
});

test("seed-at 8: a draft reference finalize removed does not block the oracle", async () => {
  const M = birth({
    scopedMultiCollections: {
      "+league": {
        scope: refId("league"),
        types: {
          overview: { _id: refId("league"), title: v.string() },
          player: { _id: dbId("player"), name: v.string() },
          badge: {
            _id: dbId("badge"),
            playerId: v.optional(refId("player")),
          },
        },
      },
    },
  });
  const { report } = await runScenario({
    migrations: [M],
    scenario: {
      name: "final-docs",
      birth: M.id,
      shape: {
        overview: 2,
        player: 0,
        badge: { per: "scope", count: 6 },
      },
      rules: { badge: { playerId: () => SKIP } },
      finalize: {
        badge: ({ doc }) => {
          const { playerId: _p, ...rest } = doc;
          return rest;
        },
      },
    },
  });
  assert(report.ok, JSON.stringify(report.violations));
});

test("seed-at 10: finalize output with an unknown key is rejected with its path", async () => {
  const { report } = await runScenario({
    migrations: [OWNED],
    scenario: {
      name: "strict",
      birth: OWNED.id,
      shape: { "+users": 1, notes: 1 },
      finalize: {
        notes: ({ doc }) => ({
          ...doc,
          owner: { ...(doc.owner as object), extra: 1 },
        }),
      },
    },
  });
  assert(!report.ok);
  assert(
    report.violations.some(
      (x) => x.kind === "generation" && x.message.includes("owner.extra"),
    ),
    JSON.stringify(report.violations),
  );
});

const NOTIF_S1 = {
  collections: { "+users": USERS },
  scopedMultiCollections: {
    "+league": {
      scope: refId("league"),
      types: {
        overview: { _id: refId("league"), title: v.string() },
        player: {
          _id: personId("player", { of: ["user"] }),
          userId: refId("user"),
        },
      },
    },
  },
};
const NOTIF_S2 = {
  ...NOTIF_S1,
  scopedMultiCollections: {
    ...NOTIF_S1.scopedMultiCollections,
    "+notifications": {
      scope: refId("league"),
      types: {
        notification: {
          _id: personal(dbId("notification"), { of: "player" }),
          playerId: refId("player"),
          text: v.pipe(v.string(), v.minLength(1)),
        },
      },
    },
  },
};
const N1 = migrationDefinition("2026_01_01_0900_FIRST00@base", "base", {
  parent: null,
  schemas: NOTIF_S1,
  migrate: (b) => b.compile(),
});
const N2 = migrationDefinition("2026_02_01_0900_SECOND0@notif", "notif", {
  parent: N1,
  schemas: NOTIF_S2,
  migrate: (b) =>
    b.createScopedMultiCollection("+notifications").end().compile(),
});
const STAGED: SeedScenario = {
  name: "staged",
  birth: N1.id,
  shape: {
    "+users": 4,
    overview: 2,
    player: { per: "scope", count: 3 },
  },
  stages: {
    [N2.id]: {
      shape: { notification: { per: "player", count: 2 } },
      rules: { notification: { text: ({ ordinal }) => `hello ${ordinal}` } },
    },
  },
};

test("seed-at 9: a stage populates a collection born after the scenario", async () => {
  const late = await runScenario({
    migrations: [N1, N2],
    scenario: STAGED,
    at: N2.id,
  });
  assert(late.report.ok, JSON.stringify(late.report.violations));
  const league = late.state.scopedMultiCollections["+league"].content;
  const players = league.filter((d) => d._type === "player");
  assertEquals(players.length, 6);
  assertEquals(league.filter((d) => d._type === "overview").length, 2);
  const notifications =
    late.state.scopedMultiCollections["+notifications"].content;
  assertEquals(notifications.length, 12);
  const scopeOf = new Map(players.map((p) => [p._id, p._scope]));
  for (const n of notifications) {
    assertEquals(scopeOf.get(n.playerId), n._scope);
  }
  const early = await runScenario({
    migrations: [N1, N2],
    scenario: STAGED,
    at: N1.id,
  });
  assert(early.report.ok, JSON.stringify(early.report.violations));
  assertEquals(early.state.scopedMultiCollections["+notifications"], undefined);
  assertEquals(
    early.state.scopedMultiCollections["+league"].content.length,
    league.length,
  );
});

test("seed-at 9: a stage must name a migration after the birth", async () => {
  await assertRejects(
    () =>
      runScenario({
        migrations: [N1, N2],
        scenario: { ...STAGED, stages: { [N1.id]: { shape: {} } } },
      }),
    Error,
    "after the birth",
  );
  await assertRejects(
    () =>
      runScenario({
        migrations: [N1, N2],
        scenario: { ...STAGED, stages: { nope: { shape: {} } } },
      }),
    Error,
    "not in the chain",
  );
});
