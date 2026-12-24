/**
 * A scoped transform declaring `reads` receives the sibling documents of the
 * document's own scope, so a data repair can consult a per-scope vocabulary
 * (a pitch name → a pitch id) without a query per document and without leaking
 * one scope's vocabulary into another. Verified on both appliers.
 */
import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { migrationBuilder } from "../../src/migration/builder.ts";
import { createMemoryApplier } from "../../src/migration/appliers/memory.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { createEmptyDatabaseState } from "../../src/migration/types.ts";
import type { TransformScope } from "../../src/migration/types.ts";
import { refId } from "../../src/ids.ts";
import * as v from "../../src/schema.ts";

const LEAGUE_A = "league:leagaaaaa01";
const LEAGUE_B = "league:leagbbbbb02";

const SCHEMAS = {
  collections: {},
  scopedMultiCollections: {
    league: {
      scope: refId("league"),
      types: {
        overview: {
          pitches: v.array(v.object({ id: v.string(), name: v.string() })),
        },
        game: { pitchId: v.string() },
      },
    },
  },
};

type Pitch = { id: string; name: string };

function pitchIdFrom(doc: Record<string, unknown>, scope?: TransformScope) {
  const overview = scope?.siblings.overview?.[0];
  const pitches = (overview?.pitches ?? []) as Pitch[];
  const current = String(doc.pitchId);
  if (pitches.some((l) => l.id === current)) return doc;
  const byName = pitches.find((l) => l.name === current);
  return byName ? { ...doc, pitchId: byName.id } : doc;
}

function migrationV1() {
  return migrationDefinition("001", "create-league", {
    parent: null,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .createScopedMultiCollection("league")
        .type("overview")
        .seed(LEAGUE_A, [{ pitches: [{ id: "pitch_1", name: "Pitch A" }] }])
        .seed(LEAGUE_B, [{ pitches: [{ id: "pitch_9", name: "Pitch A" }] }])
        .end()
        .type("game")
        .seed(LEAGUE_A, [{ pitchId: "Pitch A" }, { pitchId: "pitch_1" }])
        .seed(LEAGUE_B, [{ pitchId: "Pitch A" }])
        .end()
        .end()
        .compile(),
  });
}

function migrationV2(parent: ReturnType<typeof migrationDefinition>) {
  return migrationDefinition("002", "game-pitch-ids", {
    parent,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .scopedMultiCollection("league")
        .type("game")
        .transform({
          reads: ["overview"],
          up: pitchIdFrom,
          down: (doc) => doc,
        })
        .end()
        .end()
        .compile(),
  });
}

function migrationWithoutReads(parent: ReturnType<typeof migrationDefinition>) {
  return migrationDefinition("002", "no-reads", {
    parent,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .scopedMultiCollection("league")
        .type("game")
        .transform({
          up: (doc, scope) => ({
            ...doc,
            siblingTypes: Object.keys(scope?.siblings ?? {}),
            scope: scope?.scope,
          }),
          down: (doc) => doc,
        })
        .end()
        .end()
        .compile(),
  });
}

function pitchIdsByScope(docs: readonly Record<string, unknown>[]) {
  return docs
    .filter((d) => d._type === "game")
    .map((d) => [d._scope, d.pitchId])
    .sort();
}

const EXPECTED = [
  [LEAGUE_A, "pitch_1"],
  [LEAGUE_A, "pitch_1"],
  [LEAGUE_B, "pitch_9"],
];

test("memory: a scoped transform reads the siblings of its own scope", async () => {
  const state = createEmptyDatabaseState();
  const m1 = migrationV1();
  const m2 = migrationV2(m1);
  await createMemoryApplier(m1).applyMigration(
    state,
    m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
    "up",
  );
  const ops2 = m2.migrate(
    migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
  ).operations;
  await createMemoryApplier(m2).applyMigration(state, ops2, "up");

  assertEquals(
    pitchIdsByScope(state.scopedMultiCollections.league.content),
    EXPECTED,
  );
});

test("memory: a transform without reads gets its scope and no siblings", async () => {
  const state = createEmptyDatabaseState();
  const m1 = migrationV1();
  const m2 = migrationWithoutReads(m1);
  await createMemoryApplier(m1).applyMigration(
    state,
    m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
    "up",
  );
  await createMemoryApplier(m2).applyMigration(
    state,
    m2.migrate(migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }))
      .operations,
    "up",
  );
  const programs = state.scopedMultiCollections.league.content.filter(
    (d) => d._type === "game",
  );
  assertEquals(programs.length, 3);
  for (const doc of programs) {
    assertEquals(doc.siblingTypes, []);
    assertEquals(doc.scope, doc._scope);
  }
});

test("mongodb: a scoped transform reads the siblings of its own scope", async () => {
  await withDatabase("scoped-transform-reads", async (db) => {
    const m1 = migrationV1();
    const m2 = migrationV2(m1);
    await createMongodbApplier(db, m1, {
      currentMigrationId: m1.id,
    }).applyMigration(
      m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
      "up",
    );
    const ops2 = m2.migrate(
      migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
    ).operations;
    await createMongodbApplier(db, m2, {
      currentMigrationId: m2.id,
    }).applyMigration(ops2, "up");

    const docs = (await db
      .collection("league")
      .find({} as never)
      .toArray()) as Record<string, unknown>[];
    assertEquals(pitchIdsByScope(docs), EXPECTED);
  });
});

function migrationWithCrowdedVocabulary(pitches: number) {
  return migrationDefinition("001", "crowded-vocabulary", {
    parent: null,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .createScopedMultiCollection("league")
        .type("overview")
        .seed(
          LEAGUE_A,
          Array.from({ length: pitches }, (_, i) => ({
            pitches: [{ id: `pitch_${i}`, name: `Pitch ${i}` }],
          })),
        )
        .seed(LEAGUE_B, [{ pitches: [{ id: "pitch_9", name: "Pitch A" }] }])
        .end()
        .type("game")
        .seed(LEAGUE_A, [{ pitchId: "Pitch 1" }])
        .seed(LEAGUE_B, [{ pitchId: "Pitch A" }])
        .end()
        .end()
        .compile(),
  });
}

async function simulateReads(pitches: number) {
  const state = createEmptyDatabaseState();
  const m1 = migrationWithCrowdedVocabulary(pitches);
  const m2 = migrationV2(m1);
  await createMemoryApplier(m1).applyMigration(
    state,
    m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
    "up",
  );
  await createMemoryApplier(m2).applyMigration(
    state,
    m2.migrate(migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }))
      .operations,
    "up",
  );
}

async function errorOf(work: () => Promise<unknown>): Promise<string> {
  try {
    await work();
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
  return "no error";
}

const OVER_CAP = `transform reads "overview" of scope "${LEAGUE_A}": more than 1000 documents; a sibling read is for a scope's few reference documents, not its rows`;

test("memory: a sibling read of 1,001 documents in one scope is refused as the MongoDB applier refuses it", async () => {
  assertEquals(await errorOf(() => simulateReads(1_001)), OVER_CAP);
});

test("memory: a sibling read of exactly 1,000 documents in one scope passes", async () => {
  assertEquals(await errorOf(() => simulateReads(1_000)), "no error");
});

test("mongodb: a sibling read of 1,001 documents in one scope is refused", async () => {
  await withDatabase("scoped-transform-reads-cap", async (db) => {
    const m1 = migrationWithCrowdedVocabulary(1_001);
    const m2 = migrationV2(m1);
    await createMongodbApplier(db, m1, {
      currentMigrationId: m1.id,
    }).applyMigration(
      m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
      "up",
    );
    const ops2 = m2.migrate(
      migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
    ).operations;

    assertEquals(
      await errorOf(() =>
        createMongodbApplier(db, m2, {
          currentMigrationId: m2.id,
        }).applyMigration(ops2, "up"),
      ),
      OVER_CAP,
    );
  });
});
