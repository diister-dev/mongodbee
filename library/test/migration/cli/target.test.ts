/** A command never guesses which database it works on. */
import { mkdir, writeFile } from "node:fs/promises";
import { test } from "../../+harness.ts";
import { assertEquals, assertRejects } from "../../+assert.ts";
import { baselineCommand } from "../../../src/migration/cli/commands/baseline.ts";
import { runCheck } from "../../../src/migration/cli/commands/check.ts";
import { extractCommand } from "../../../src/migration/cli/commands/extract.ts";
import { generateCommand } from "../../../src/migration/cli/commands/generate.ts";
import { historyCommand } from "../../../src/migration/cli/commands/history.ts";
import { migrateCommand } from "../../../src/migration/cli/commands/migrate.ts";
import { rollbackCommand } from "../../../src/migration/cli/commands/rollback.ts";
import { seedCommand } from "../../../src/migration/cli/commands/seed.ts";
import { statusCommand } from "../../../src/migration/cli/commands/status.ts";
import { syncCommand } from "../../../src/migration/cli/commands/sync.ts";
import { databaseTarget } from "../../../src/migration/cli/utils/project.ts";
import { withTempDir } from "./shared.ts";

const UNREACHABLE = "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200";

/**
 * A project of one migration. Its configuration is JSON, read again at each
 * command; a .ts one would stay the first version the process imported.
 */
async function withProject(
  database: unknown,
  work: (cwd: string) => Promise<void>,
): Promise<void> {
  await withTempDir(async (cwd) => {
    await mkdir(`${cwd}/migrations`);
    await writeFile(
      `${cwd}/schemas.ts`,
      `export const schemas = { collections: {} };\n`,
    );
    await writeFile(
      `${cwd}/mongodbee.config.json`,
      JSON.stringify({ database, paths: { migrations: "./migrations" } }),
    );
    await generateCommand({ name: "first", cwd });
    await work(cwd);
  });
}

const commands = [
  baselineCommand,
  historyCommand,
  migrateCommand,
  rollbackCommand,
  statusCommand,
  syncCommand,
];

test("cli target: a command refuses a configuration that names no server or no database", async () => {
  for (const [database, missing] of [
    [{ connection: { uri: UNREACHABLE } }, "database.name not set"],
    [{ name: "shop" }, "database.connection.uri not set"],
    [undefined, "database.connection.uri and database.name not set"],
  ] as const) {
    await withProject(database, async (cwd) => {
      for (const run of commands) {
        await assertRejects(() => run({ cwd, force: true }), Error, missing);
      }
      await assertRejects(
        () => seedCommand({ cwd, scenario: "./absent.ts" }),
        Error,
        missing,
      );
    });
  }
});

test("cli target: extract refuses a source without a server", async () => {
  await withProject({ name: "shop" }, async (cwd) => {
    await assertRejects(
      () => extractCommand({ cwd, toDb: "copy" }),
      Error,
      "extract requires --from",
    );
  });
});

test("cli target: check without a database name says so, and fails only when the database is required", async () => {
  await withProject({ connection: { uri: UNREACHABLE } }, async (cwd) => {
    const quiet = { log: () => {}, write: () => {} };
    const report = await runCheck({ cwd, mode: "quick" }, quiet);
    assertEquals(report.database, {
      reachable: false,
      reason: "database.name is not set in the configuration",
    });
    assertEquals(report.failure, undefined);
    const required = await runCheck(
      { cwd, mode: "quick", requireDatabase: true },
      quiet,
    );
    assertEquals(required.failure instanceof Error, true);
  });
});

test("cli target: what the caller names wins over the configuration", () => {
  const config = { database: { connection: { uri: "a" }, name: "b" } };
  assertEquals(databaseTarget(config), { uri: "a", dbName: "b" });
  assertEquals(databaseTarget(config, { dbName: "c" }), {
    uri: "a",
    dbName: "c",
  });
  assertEquals(databaseTarget({}, { uri: "d", dbName: "e" }), {
    uri: "d",
    dbName: "e",
  });
});
