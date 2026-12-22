import { type ChildProcess, spawn } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import process from "node:process";
import { test } from "../+harness.ts";
import { assert, assertEquals, assertRejects } from "../+assert.ts";
import { TEST_URI, withDatabase } from "../+shared.ts";
import { type Db, MongoClient } from "../../src/mongodb.ts";
import { baselineCommand } from "../../src/migration/cli/commands/baseline.ts";
import { migrateCommand } from "../../src/migration/cli/commands/migrate.ts";
import { rollbackCommand } from "../../src/migration/cli/commands/rollback.ts";
import { syncCommand } from "../../src/migration/cli/commands/sync.ts";
import { runCheck } from "../../src/migration/cli/commands/check.ts";
import { statusCommand } from "../../src/migration/cli/commands/status.ts";
import {
  MIGRATION_LOCK_COLLECTION,
  MigrationLockedError,
  MigrationLockLostError,
  withMigrationLock,
} from "../../src/migration/migration-lock.ts";
import { getAllOperations } from "../../src/migration/history.ts";
import { withTempDir } from "./cli/shared.ts";

const SRC = new URL("../../src/", import.meta.url).href;
const BASE = "2026_01_01_0900_BASE0001@base";
const TENFOLD = "2026_01_02_0900_TENFOLD1@tenfold";
const ROUNDS = Number(process.env.MONGODBEE_LOCK_ROUNDS ?? 2);
const DOCUMENTS = 30;

interface Item {
  _id: string;
  n: number;
}

interface Project {
  readonly db: Db;
  readonly cwd: string;
  readonly items: () => Promise<number[]>;
}

/** A database at BASE holding items at n = 1, and a pending migration that
 *  multiplies them by ten. `duringUp` runs in its `up`, on the real item 0. */
async function withPending(
  work: (project: Project) => Promise<void>,
  duringUp = "",
): Promise<void> {
  await withTempDir(async (cwd) => {
    const name = `mongodbee_test_lock_${crypto.randomUUID().slice(0, 8)}`;
    const client = new MongoClient(TEST_URI);
    const db = client.db(name);
    const migration = (id: string, parent: string | null, steps: string) => `
import * as v from "${SRC}schema.ts";
import { migrationDefinition } from "${SRC}migration/definition.ts";
${parent ? `import parent from "./${parent}.ts";` : ""}
export default migrationDefinition(${JSON.stringify(id)}, ${JSON.stringify(id.split("@")[1])}, {
  parent: ${parent ? "parent" : "null"},
  schemas: { collections: { items: { _id: v.string(), n: v.number() } } },
  migrate: (b) => b${steps}.compile(),
});
`;
    await mkdir(`${cwd}/migrations`, { recursive: true });
    await writeFile(
      `${cwd}/mongodbee.config.ts`,
      `export default { database: { connection: { uri: ${JSON.stringify(TEST_URI)} }, name: ${JSON.stringify(name)} }, paths: { migrations: "./migrations", schemas: "./schemas.ts" }, migration: { validation: { frozen: false } } };`,
    );
    await writeFile(
      `${cwd}/schemas.ts`,
      `import * as v from "${SRC}schema.ts";\nexport const schemas = { collections: { items: { _id: v.string(), n: v.number() } } };\n`,
    );
    await writeFile(
      `${cwd}/migrations/${BASE}.ts`,
      migration(BASE, null, `.createCollection("items").end()`),
    );
    const items = db.collection<Item>("items");
    try {
      await migrateCommand({ cwd, force: true });
      await items.insertMany(
        Array.from({ length: DOCUMENTS }, (_, i) => ({
          _id: `real:${i}`,
          n: 1,
        })),
      );
      await writeFile(
        `${cwd}/migrations/${TENFOLD}.ts`,
        migration(
          TENFOLD,
          BASE,
          `.collection("items").transform({ up: (doc) => { if (doc._id === "real:0") { ${duringUp} } return { ...doc, n: doc.n * 10 }; }, down: (doc) => ({ ...doc, n: doc.n / 10 }) }).end()`,
        ),
      );
      await work({
        db,
        cwd,
        items: async () => [
          ...new Set((await items.find({}).toArray()).map(({ n }) => n)),
        ],
      });
    } finally {
      await db.dropDatabase();
      await client.close();
    }
  });
}

async function appliedRecords(db: Db): Promise<string[]> {
  return (await getAllOperations(db)).map(
    ({ migrationId, operation }) => `${operation} ${migrationId}`,
  );
}

const LEASE_MS = 1_500;
const RUN_ARGS = "Deno" in globalThis ? ["run", "-A", "--no-check"] : [];

/** A `migrate` in a process of its own, with a short lease. */
async function migrateElsewhere(cwd: string): Promise<{
  readonly child: ChildProcess;
  readonly output: () => string;
  readonly exited: Promise<number | null>;
}> {
  const script = `${cwd}/run-${crypto.randomUUID()}.ts`;
  await writeFile(
    script,
    `import { migrateCommand } from "${SRC}migration/cli/commands/migrate.ts";
await migrateCommand({ cwd: ${JSON.stringify(cwd)}, force: true, lock: { leaseMs: ${LEASE_MS} } }).catch(() => process.exit(3));
process.exit(0);
`,
  );
  const child = spawn(process.execPath, [...RUN_ARGS, script], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout?.on("data", (chunk) => {
    output += chunk;
  });
  child.stderr?.on("data", (chunk) => {
    output += chunk;
  });
  return {
    child,
    output: () => output,
    exited: new Promise((resolve) => child.on("exit", resolve)),
  };
}

async function until(condition: () => boolean, label: string): Promise<void> {
  const deadline = Date.now() + 30_000;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`timed out: ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

for (const runs of [2, 5]) {
  test({
    name: `migration lock: ${runs} migrate runs at once apply the migration once`,
    timeout: 60_000 + ROUNDS * 20_000,
    fn: async () => {
      for (let round = 0; round < ROUNDS; round++) {
        await withPending(async ({ db, cwd, items }) => {
          await Promise.all(
            Array.from({ length: runs }, () =>
              migrateCommand({ cwd, force: true }),
            ),
          );
          assertEquals(await items(), [10]);
          assertEquals(await appliedRecords(db), [
            `applied ${BASE}`,
            `applied ${TENFOLD}`,
          ]);
        });
      }
    },
  });
}

test({
  name: "migration lock: a killed run frees the database by itself, and the next one applies the migration",
  timeout: 60_000,
  fn: async () => {
    await withPending(async ({ cwd, items }) => {
      const killed = await migrateElsewhere(cwd);
      await until(() => killed.output().includes("AT WORK"), "the first run");
      killed.child.kill("SIGKILL");
      await killed.exited;
      assertEquals(await items(), [1]);
      const started = Date.now();
      await migrateCommand({ cwd, force: true });
      assert(Date.now() - started < 15_000);
      assertEquals(await items(), [10]);
    }, `if (process.argv[1]?.includes("run-")) { process.getBuiltinModule("node:fs").writeSync(1, "AT WORK"); Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0); }`);
  },
});

test({
  name: "migration lock: a run paused past its lease stops at its next write once another has taken over",
  timeout: 60_000,
  fn: async () => {
    await withPending(async ({ db, cwd, items }) => {
      const paused = await migrateElsewhere(cwd);
      await until(() => paused.output().includes("AT WORK"), "the first run");
      await migrateCommand({ cwd, force: true });
      assertEquals(await items(), [10]);
      paused.child.kill("SIGCONT");
      assertEquals(await paused.exited, 3);
      assertEquals(paused.output().includes("lost the migration lock"), true);
      assertEquals(await items(), [10]);
      assertEquals(await appliedRecords(db), [
        `applied ${BASE}`,
        `applied ${TENFOLD}`,
      ]);
    }, `if (process.argv[1]?.includes("run-")) { process.getBuiltinModule("node:fs").writeSync(1, "AT WORK"); process.kill(process.pid, "SIGSTOP"); }`);
  },
});

test({
  name: "migration lock: a rollback racing a migrate leaves documents and history in agreement",
  timeout: 120_000,
  fn: async () => {
    for (let round = 0; round < ROUNDS; round++) {
      await withPending(async ({ db, cwd, items }) => {
        await migrateCommand({ cwd, force: true });
        await Promise.all([
          rollbackCommand({ cwd, force: true }),
          migrateCommand({ cwd, force: true }),
        ]);
        const last = (await appliedRecords(db)).at(-1);
        assertEquals(await items(), last === `applied ${TENFOLD}` ? [10] : [1]);
      });
    }
  },
});

test("migration lock: a run that fails releases it at once", async (t) => {
  await withDatabase(t.name, async (db) => {
    await assertRejects(
      () =>
        withMigrationLock(db, "migrate", async () => {
          throw new Error("migration failure");
        }),
      Error,
      "migration failure",
    );
    assertEquals(
      await withMigrationLock(db, "migrate", async () => "ran", { waitMs: 0 }),
      "ran",
    );
  });
});

test("migration lock: every command that writes gives up after its wait, naming the holder, and those that read go through", async () => {
  await withPending(async ({ db, cwd, items }) => {
    await withMigrationLock(db, "elsewhere", async () => {
      const lock = { waitMs: 0 };
      for (const run of [
        () => migrateCommand({ cwd, force: true, lock }),
        () => rollbackCommand({ cwd, force: true, lock }),
        () => syncCommand({ cwd, force: true, lock }),
        () => baselineCommand({ cwd, force: true, lock }),
        () =>
          migrateCommand({ cwd, force: true, "lock-timeout": "0" } as never),
      ]) {
        const error = await assertRejects(run, MigrationLockedError);
        assert(error.message.includes(`pid ${process.pid}`));
        assert(error.message.includes("mongodbee elsewhere"));
        assertEquals(error.holder.pid, process.pid);
      }
      await statusCommand({ cwd });
      await migrateCommand({ cwd, dryRun: true });
      await runCheck({ cwd });
    });
    assertEquals(await items(), [1]);
  });
});

test("migration lock: the server refuses a write sent before the lease ran out and started after", async (t) => {
  await withDatabase(t.name, async (db) => {
    const items = db.collection<Item>("items");
    await items.insertMany([
      { _id: "a", n: 1 },
      { _id: "b", n: 1 },
    ]);
    const writes: ((locked: Db) => Promise<unknown>)[] = [
      (locked: Db) =>
        locked.collection<Item>("items").updateMany({}, { $inc: { n: 1 } }),
      (locked: Db) => locked.collection<Item>("items").deleteMany({}),
      (locked: Db) =>
        locked.collection<Item>("items").bulkWrite(
          [
            {
              updateOne: { filter: { _id: "a" }, update: { $inc: { n: 1 } } },
            },
          ],
          { ordered: false },
        ),
    ];
    for (const write of writes) {
      await assertRejects(
        () =>
          withMigrationLock(slowToSend(db, 900), "migrate", write, {
            leaseMs: 600,
          }),
        MigrationLockLostError,
      );
    }
    assertEquals(await items.find({}).sort({ _id: 1 }).toArray(), [
      { _id: "a", n: 1 },
      { _id: "b", n: 1 },
    ]);
  });
});

test("migration lock: a run that fails releases only once its other writes have landed", async (t) => {
  await withDatabase(t.name, async (db) => {
    const items = db.collection<Item>("items");
    await items.insertOne({ _id: "a", n: 1 });
    await assertRejects(
      () =>
        withMigrationLock(slowToSend(db, 700), "migrate", async (locked) => {
          await Promise.all([
            locked.collection<Item>("items").updateMany({}, { $set: { n: 2 } }),
            Promise.reject(new Error("a sibling failed")),
          ]);
        }),
      Error,
      "a sibling failed",
    );
    await withMigrationLock(db, "migrate", async () => {
      assertEquals((await items.findOne({ _id: "a" }))?.n, 2);
    });
  });
});

test("migration lock: a long write under a lease that is renewed goes through", async (t) => {
  await withDatabase(t.name, async (db) => {
    const items = db.collection<Item>("items");
    await items.insertOne({ _id: "a", n: 1 });
    await withMigrationLock(
      db,
      "migrate",
      async (locked) => {
        for (let i = 0; i < 8; i++) {
          await new Promise((resolve) => setTimeout(resolve, 150));
          await locked
            .collection<Item>("items")
            .updateOne({ _id: "a" }, { $inc: { n: 1 } });
        }
      },
      { leaseMs: 300 },
    );
    assertEquals((await items.findOne({ _id: "a" }))?.n, 9);
    const held = await db.collection(MIGRATION_LOCK_COLLECTION).findOne({});
    assertEquals(Object.keys(held ?? {}), ["_id"]);
  });
});

/** `db`, whose writes to `items` leave `ms` after they were decided. */
function slowToSend(db: Db, ms: number): Db {
  return new Proxy(db, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if (property !== "collection") {
        return typeof value === "function" ? value.bind(target) : value;
      }
      return (name: string, options?: object) => {
        const collection = target.collection(name, options);
        if (name !== "items") return collection;
        for (const method of ["updateMany", "deleteMany", "bulkWrite"]) {
          const original = Reflect.get(collection, method).bind(collection);
          Reflect.set(collection, method, async (...args: unknown[]) => {
            await new Promise((resolve) => setTimeout(resolve, ms));
            return await Reflect.apply(original, collection, args);
          });
        }
        return collection;
      };
    },
  });
}
