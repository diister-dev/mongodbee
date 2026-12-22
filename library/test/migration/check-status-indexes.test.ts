/**
 * The status check, `migrate`, `sync` and the boot read one index plan: what one
 * reports as in place, the others leave alone, and a unique index a hand-made
 * one keeps from existing fails them all.
 */
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import * as path from "node:path";
import process from "node:process";
import { checkMigrationStatus } from "../../src/migration/check-status.ts";
import { migrateCommand } from "../../src/migration/cli/commands/migrate.ts";
import { syncCommand } from "../../src/migration/cli/commands/sync.ts";
import { getAppliedMigrationIds } from "../../src/migration/state.ts";
import type { Db } from "../../src/mongodb.ts";
import { assertEquals, assertRejects } from "../+assert.ts";
import { test } from "../+harness.ts";
import { TEST_URI, withDatabase } from "../+shared.ts";

const SRC = path.resolve(process.cwd(), "src");
const ID = "2025_01_01_0000_AAAAAAAAAAAAAAAAAAAAAAAAAA@users";

const USERS = `
import * as v from "${SRC}/schema.ts";
import { defineType } from "${SRC}/type-definition.ts";
import { unique, withIndex } from "${SRC}/indexes.ts";
export const users = defineType({
  schema: v.object({
    _id: v.string(),
    email: withIndex(v.string(), { unique: true }),
    key: v.optional(withIndex(v.string(), {
      unique: true,
      partialFilterExpression: { key: { $exists: true } },
    })),
  }),
  indexes: (f) => [unique(f.email)],
});
`;

const HAND_MADE = [{ email: 1, at: 1 }, { name: "email" }] as const;

async function withProject(
  name: string,
  work: (project: {
    cwd: string;
    db: Db;
    status: () => ReturnType<typeof checkMigrationStatus>;
  }) => Promise<void>,
): Promise<void> {
  const cwd = await mkdtemp(path.join(tmpdir(), "mongodbee_status_indexes_"));
  try {
    await withDatabase(name, async (db) => {
      const migrationsDir = path.join(cwd, "migrations");
      const schemaPath = path.join(cwd, "schemas.ts");
      await mkdir(migrationsDir);
      await writeFile(path.join(cwd, "users.ts"), USERS);
      await writeFile(
        schemaPath,
        `import { users } from "./users.ts";
export const schemas = { collections: { users }, multiModels: {} };`,
      );
      await writeFile(
        path.join(migrationsDir, `${ID}.ts`),
        `import { migrationDefinition } from "${SRC}/migration/definition.ts";
import { users } from "../users.ts";
export default migrationDefinition("${ID}", "users", {
  parent: null,
  schemas: { collections: { users }, multiModels: {} },
  migrate: (m) => m.createCollection("users").end().compile(),
});`,
      );
      await writeFile(
        path.join(cwd, "mongodbee.config.ts"),
        `export default { database: { connection: { uri: "${TEST_URI}" }, name: "${db.databaseName}" }, paths: { migrations: "./migrations", schemas: "./schemas.ts" } };`,
      );
      const status = () =>
        checkMigrationStatus({ migrationsDir, schemaPath, db, verbose: true });
      await work({ cwd, db, status });
    });
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
}

test("status: two declarations sharing one index, and a partial one, are all in place after a migrate", async (t) => {
  await withProject(t.name, async ({ cwd, status }) => {
    await migrateCommand({ cwd, force: true });
    const { ok, indexes, validation } = await status();
    assertEquals(indexes?.issues, []);
    assertEquals(indexes?.validIndexCount, 3);
    assertEquals([ok, validation.errors], [true, []]);
  });
});

test("migrate and sync fail on a unique index a hand-made one blocks, and status reports it", async (t) => {
  await withProject(t.name, async ({ cwd, db }) => {
    const users = await db.createCollection("users");
    await users.createIndex(...HAND_MADE);
    await assertRejects(
      () => migrateCommand({ cwd, force: true }),
      Error,
      'unique index "email" on {"email":1}',
    );
    assertEquals(await getAppliedMigrationIds(db), []);
  });

  await withProject(t.name, async ({ cwd, db, status }) => {
    await migrateCommand({ cwd, force: true });
    const users = db.collection("users");
    await users.dropIndex("email");
    await users.createIndex(...HAND_MADE);

    const { ok, indexes } = await status();
    assertEquals(ok, false);
    assertEquals(
      indexes?.issues.map(({ path, type }) => [path, type]),
      [
        ["email_asc", "missing"],
        ["email", "outdated"],
      ],
    );
    await assertRejects(
      () => syncCommand({ cwd }),
      Error,
      'unique index "email" on {"email":1}',
    );
  });
});

test("status: a missing, a changed and an undeclared index are told apart", async (t) => {
  await withProject(t.name, async ({ cwd, db, status }) => {
    await migrateCommand({ cwd, force: true });
    const users = db.collection("users");
    await users.dropIndexes();
    await users.createIndex({ email: 1, _id: 1 }, { name: "email" });
    await users.createIndex({ at: 1 }, { name: "_idx_at_asc" });
    const { indexes } = await status();
    assertEquals(
      indexes?.issues.map(({ path, type }) => [path, type]),
      [
        ["email", "outdated"],
        ["key", "missing"],
        ["_idx_at_asc", "orphaned"],
      ],
    );
  });
});
