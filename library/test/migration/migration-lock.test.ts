import { type ChildProcess, spawn } from "node:child_process";
import { mkdir, rm, writeFile } from "node:fs/promises";
import process from "node:process";
import type { Collection, Document } from "mongodb";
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
  MigrationInterruptedError,
  MigrationLockedError,
  MigrationLockLostError,
  recordApplying,
  withMigrationLock,
} from "../../src/migration/migration-lock.ts";
import { getAllOperations } from "../../src/migration/state.ts";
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
  duringEveryUp = "",
  duringDown = "",
  renamed = "items",
): Promise<void> {
  await withTempDir(async (cwd) => {
    const name = `mongodbee_test_lock_${crypto.randomUUID().slice(0, 8)}`;
    const client = new MongoClient(TEST_URI);
    const db = client.db(name);
    const migration = (
      id: string,
      parent: string | null,
      steps: string,
      collection = "items",
    ) => `
import * as v from "${SRC}schema.ts";
import { migrationDefinition } from "${SRC}migration/definition.ts";
${parent ? `import parent from "./${parent}.ts";` : ""}
const block = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
export default migrationDefinition(${JSON.stringify(id)}, ${JSON.stringify(id.split("@")[1])}, {
  parent: ${parent ? "parent" : "null"},
  schemas: { collections: { ${collection}: { _id: v.string(), n: v.number() } } },
  migrate: (b) => b${steps}.compile(),
});
`;
    await mkdir(`${cwd}/migrations`, { recursive: true });
    await writeFile(
      `${cwd}/mongodbee.config.ts`,
      `export default { database: { connection: { uri: ${JSON.stringify(TEST_URI)} }, name: ${JSON.stringify(name)} }, paths: { migrations: "./migrations", schemas: "./schemas.ts" }, migration: { validation: { frozen: false } } };`,
    );
    const writeSchemas = (collection: string) =>
      writeFile(
        `${cwd}/schemas.ts`,
        `import * as v from "${SRC}schema.ts";\nexport const schemas = { collections: { ${collection}: { _id: v.string(), n: v.number() } } };\n`,
      );
    await writeSchemas("items");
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
          `${renamed === "items" ? "" : `.renameCollection("items", "${renamed}")`}.collection("${renamed}").transform({ up: (doc) => { if (doc._id === "real:0") { ${duringUp} } ${duringEveryUp} return { ...doc, n: doc.n * 10 }; }, down: (doc) => { ${duringDown} return { ...doc, n: doc.n / 10 }; } }).end()`,
          renamed,
        ),
      );
      await writeSchemas(renamed);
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
const SHORT = { leaseMs: LEASE_MS };
const RUN_ARGS = "Deno" in globalThis ? ["run", "-A", "--no-check"] : [];

/** A `migrate` in a process of its own, with a short lease. */
async function migrateElsewhere(
  cwd: string,
  prelude = "",
  leaseMs = LEASE_MS,
): Promise<{
  readonly child: ChildProcess;
  readonly output: () => string;
  readonly exited: Promise<number | null>;
}> {
  const script = `${cwd}/run-${crypto.randomUUID()}.ts`;
  await writeFile(
    script,
    `import { MongoClient } from "${SRC}mongodb.ts";
import { migrateCommand } from "${SRC}migration/cli/commands/migrate.ts";
${prelude}
await migrateCommand({ cwd: ${JSON.stringify(cwd)}, force: true, lock: { leaseMs: ${leaseMs} } }).catch(() => process.exit(3));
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

const elsewhereOnly = (code: string) =>
  `if (process.argv[1]?.includes("run-")) { process.stdout.write("AT WORK"); ${code} }`;

test({
  name: "migration lock: a run waiting for one that dies in the middle of a migration refuses to go on; a later one goes on",
  timeout: 60_000,
  fn: async () => {
    await withPending(async ({ cwd, items }) => {
      const killed = await migrateElsewhere(cwd);
      await until(() => killed.output().includes("AT WORK"), "the first run");
      const waiting = migrateCommand({ cwd, force: true, lock: SHORT });
      await new Promise((resolve) => setTimeout(resolve, 500));
      killed.child.kill("SIGKILL");
      await killed.exited;
      const error = await assertRejects(
        () => waiting,
        MigrationInterruptedError,
      );
      assertEquals(error.migration, TENFOLD);
      assertEquals(await items(), [1]);
      await migrateCommand({ cwd, force: true, lock: SHORT });
      assertEquals(await items(), [10]);
    }, elsewhereOnly("block(60_000);"));
  },
});

test({
  name: "migration lock: a run that wakes up after a waiting one refused to take over finishes the migration",
  timeout: 60_000,
  fn: async () => {
    await withPending(async ({ db, cwd, items }) => {
      const paused = await migrateElsewhere(cwd);
      await until(() => paused.output().includes("AT WORK"), "the first run");
      await assertRejects(
        () => migrateCommand({ cwd, force: true, lock: SHORT }),
        MigrationInterruptedError,
      );
      paused.child.kill("SIGCONT");
      assertEquals(await paused.exited, 0);
      assertEquals(await items(), [10]);
      assertEquals(await appliedRecords(db), [
        `applied ${BASE}`,
        `applied ${TENFOLD}`,
      ]);
    }, elsewhereOnly(`process.kill(process.pid, "SIGSTOP");`));
  },
});

test({
  name: "migration lock: the restart of a run killed between two pages waits for its lock, then says what a second run does to the first page",
  timeout: 60_000,
  fn: async () => {
    await withPending(
      async ({ db, cwd, items }) => {
        await db.collection<Item>("items").insertMany(
          Array.from({ length: 1_000 }, (_, i) => ({
            _id: `real:later:${i}`,
            n: 1,
          })),
        );
        // The restart must start before the lease ends, however loaded the machine.
        const leaseMs = 9_000;
        const killed = await migrateElsewhere(cwd, "", leaseMs);
        await until(() => killed.output().includes("AT WORK"), "the first run");
        killed.child.kill("SIGKILL");
        await killed.exited;
        const halfWay = [10, 1];
        assertEquals(await items(), halfWay);

        const restarted = await migrateElsewhere(cwd, "", leaseMs);
        assertEquals(await restarted.exited, 3);
        for (const said of [
          "Waiting for mongodbee migrate",
          "If it is dead, its lock frees itself within 12 s",
          `process ${killed.child.pid} on`,
          "the next run does not refuse",
          "first put the documents it writes back as they were",
        ]) {
          assert(restarted.output().includes(said), restarted.output());
        }
        assertEquals(await items(), halfWay);

        await migrateCommand({ cwd, force: true, lock: SHORT });
        assertEquals(await items(), [100, 10]);
      },
      "",
      `if (doc._id === "real:later:999") { ${elsewhereOnly("block(60_000);")} }`,
    );
  },
});

test({
  name: "migration lock: a migration interrupted after it renamed a collection says how to undo that, and then runs again",
  timeout: 60_000,
  fn: async () => {
    await withPending(
      async ({ db, cwd }) => {
        const killed = await migrateElsewhere(cwd);
        await until(() => killed.output().includes("AT WORK"), "the first run");
        killed.child.kill("SIGKILL");
        await killed.exited;
        for (const said of [
          "give the collections it has renamed their old name back",
          'collection items does not exist, but things does. If an interrupted run renamed it, undo that, then run the command again: db.getCollection("things").renameCollection("items")',
        ]) {
          const refused = await migrateElsewhere(cwd, "globalThis.again = 1;");
          assertEquals(await refused.exited, 3);
          assert(refused.output().includes(said), refused.output());
        }
        await db.collection("things").rename("items");
        const again = await migrateElsewhere(cwd, "globalThis.again = 1;");
        assertEquals(await again.exited, 0, again.output());
        const things = db.collection<Item>("things");
        assertEquals(await things.countDocuments({ n: 10 }), DOCUMENTS);
      },
      `if (!globalThis.again) ${elsewhereOnly("block(60_000);")}`,
      "",
      "",
      "things",
    );
  },
});

test({
  name: "migration lock: a run paused past its lease stops at its next write once another has taken over",
  timeout: 60_000,
  fn: async () => {
    await withPending(async ({ db, cwd, items }) => {
      const paused = await migrateElsewhere(cwd);
      await until(() => paused.output().includes("AT WORK"), "the first run");
      await new Promise((resolve) => setTimeout(resolve, LEASE_MS * 1.5));
      await migrateCommand({ cwd, force: true, lock: SHORT });
      assertEquals(await items(), [10]);
      paused.child.kill("SIGCONT");
      assertEquals(await paused.exited, 3);
      assert(paused.output().includes("lost the migration lock"));
      assertEquals(await items(), [10]);
      assertEquals(await appliedRecords(db), [
        `applied ${BASE}`,
        `applied ${TENFOLD}`,
      ]);
    }, elsewhereOnly(`process.kill(process.pid, "SIGSTOP");`));
  },
});

/** Freezes the process at its first commit after `globalThis.transformed`. */
const STOPPED_AT_COMMIT = `const { startSession } = MongoClient.prototype;
MongoClient.prototype.startSession = function (...args) {
  const session = startSession.apply(this, args);
  const commit = session.commitTransaction.bind(session);
  session.commitTransaction = (...options) => {
    if (globalThis.transformed) {
      globalThis.transformed = false;
      process.stdout.write("AT COMMIT");
      process.kill(process.pid, "SIGSTOP");
    }
    return commit(...options);
  };
  return session;
};`;

test({
  name: "migration lock: nobody takes over from a run frozen as it commits a document written alone",
  timeout: 60_000,
  fn: async () => {
    await withPending(async ({ db, cwd, items }) => {
      // Too large for a statement that carries it twice.
      await db
        .collection<Item>("items")
        .updateOne({ _id: "real:0" }, { $set: { body: "x".repeat(8 << 20) } });
      await db.collection<Item>("items").deleteMany({ _id: { $ne: "real:0" } });
      const paused = await migrateElsewhere(cwd, STOPPED_AT_COMMIT);
      await until(() => paused.output().includes("AT COMMIT"), "the commit");
      await new Promise((resolve) => setTimeout(resolve, LEASE_MS * 1.5));
      const error = await assertRejects(
        () =>
          withMigrationLock(db, "other", async () => {}, {
            ...SHORT,
            waitMs: 0,
          }),
        MigrationLockedError,
      );
      assertEquals(error.holder.pid, paused.child.pid);
      assertEquals(await items(), [1]);
      paused.child.kill("SIGCONT");
      assertEquals(await paused.exited, 0, paused.output());
      assertEquals(await items(), [10]);
      await migrateCommand({ cwd, force: true, lock: SHORT });
      assertEquals(await items(), [10]);
    }, `globalThis.transformed = true;`);
  },
});

const HELD_WRITES: Readonly<
  Record<string, (items: Collection<Item>) => Promise<unknown>>
> = {
  insertOne: (items) => items.insertOne({ _id: "new", n: 1 }),
  insertMany: (items) => items.insertMany([{ _id: "new", n: 1 }]),
  replaceOne: (items) =>
    items.replaceOne({ _id: "new" }, { n: 1 }, { upsert: true }),
  bulkWrite: (items) =>
    items.bulkWrite([
      {
        replaceOne: {
          filter: { _id: "new" },
          replacement: { n: 1 },
          upsert: true,
        },
      },
    ]),
};

const TAKEN_OVER = [{ $set: { owner: "another run" } }];

test("migration lock: a run takes over before an insert or an upsert, or after it, never during", async (t) => {
  await withDatabase(t.name, async (db) => {
    const items = db.collection<Item>("items");
    const locks = db.collection(MIGRATION_LOCK_COLLECTION);
    for (const [method, write] of Object.entries(HELD_WRITES)) {
      let refusal: unknown;
      const contended = withCollection(db, "items", (collection) => {
        const original = Reflect.get(collection, method).bind(collection);
        Reflect.set(collection, method, async (...args: unknown[]) => {
          refusal = await locks
            .updateOne({}, TAKEN_OVER, { maxTimeMS: 200 })
            .catch(({ code }) => code);
          return await Reflect.apply(original, collection, args);
        });
      });
      await withMigrationLock(contended, "migrate", (locked) =>
        write(locked.collection<Item>("items")),
      );
      assertEquals(refusal, 50, method);
      assertEquals(await items.find({}).toArray(), [{ _id: "new", n: 1 }]);
      await items.deleteMany({});

      await assertRejects(
        () =>
          withMigrationLock(db, "migrate", async (locked) => {
            await locks.updateOne({}, TAKEN_OVER);
            await write(locked.collection<Item>("items"));
          }),
        MigrationLockLostError,
      );
      assertEquals(await items.countDocuments(), 0, method);
      await locks.deleteMany({});
    }
  });
});

const DESTRUCTIVE: ((locked: Db) => Promise<unknown>)[] = [
  (locked) => locked.collection("items").drop(),
  (locked) => locked.collection("items").rename("gone"),
  (locked) => locked.collection("items").dropIndex("n_1"),
  (locked) => locked.dropCollection("items"),
  (locked) => locked.renameCollection("items", "gone"),
];

test("migration lock: a drop or a rename asks the server who holds the lock, however fresh the lease", async (t) => {
  await withDatabase(t.name, async (db) => {
    const items = db.collection("items");
    await items.createIndex({ n: 1 });
    for (const destroy of DESTRUCTIVE) {
      const error = await assertRejects(
        () =>
          withMigrationLock(db, "migrate", async (locked) => {
            await db
              .collection(MIGRATION_LOCK_COLLECTION)
              .updateOne({}, TAKEN_OVER);
            await destroy(locked);
          }),
        MigrationLockLostError,
      );
      assert(error.message.includes("Run mongodbee sync once"), error.message);
      assertEquals((await items.indexes()).length, 2);
      await db.collection(MIGRATION_LOCK_COLLECTION).deleteMany({});
    }
  });
});

test("migration lock: a transaction begun before another run took over does not commit", async (t) => {
  await withDatabase(t.name, async (db) => {
    const items = db.collection<Item>("items");
    await items.insertOne({ _id: "a", n: 1 });
    await assertRejects(
      () =>
        withMigrationLock(db, "migrate", async (locked) => {
          await db.client.withSession((session) =>
            session.withTransaction(async () => {
              await items.findOne({ _id: "a" }, { session });
              await db
                .collection(MIGRATION_LOCK_COLLECTION)
                .updateOne({}, TAKEN_OVER);
              await locked
                .collection<Item>("items")
                .updateOne({ _id: "a" }, { $set: { n: 2 } }, { session });
            }),
          );
        }),
      MigrationLockLostError,
    );
    assertEquals((await items.findOne({ _id: "a" }))?.n, 1);
  });
});

test({
  name: "migration lock: a run nobody else wants the database of goes on, however long it was held up",
  timeout: 60_000,
  fn: async () => {
    await withPending(
      async ({ cwd, items }) => {
        const slow = await migrateElsewhere(cwd);
        assertEquals(await slow.exited, 0);
        assertEquals(await items(), [10]);
      },
      elsewhereOnly(`block(${LEASE_MS * 2});`),
    );
  },
});

test({
  name: "migration lock: slow transforms keep it alive for the run that waits",
  timeout: 60_000,
  fn: async () => {
    await withPending(
      async ({ cwd, items }) => {
        const slow = await migrateElsewhere(cwd);
        await until(() => slow.output().includes("AT WORK"), "the first run");
        await migrateCommand({ cwd, force: true, lock: SHORT });
        assertEquals(await slow.exited, 0);
        assertEquals(await items(), [10]);
      },
      elsewhereOnly("globalThis.slow = true;"),
      "if (globalThis.slow) block(120);",
    );
  },
});

test({
  name: "migration lock: a simulation longer than the lease costs neither of two runs the lock",
  timeout: 60_000,
  fn: async () => {
    await withPending(
      async ({ cwd, items }) => {
        const [first, second] = [
          await migrateElsewhere(cwd),
          await migrateElsewhere(cwd),
        ];
        assertEquals(
          [await first.exited, await second.exited],
          [0, 0],
          first.output() + second.output(),
        );
        assertEquals(await items(), [10]);
      },
      "",
      `if (process.argv[1]?.includes("run-") && !doc._id.startsWith("real:") && !globalThis.held) { globalThis.held = true; block(${LEASE_MS * 2}); }`,
    );
  },
});

async function interruptions(db: Db): Promise<Document[]> {
  const lock = await db.collection(MIGRATION_LOCK_COLLECTION).findOne({});
  return lock?.applying ?? [];
}

/** Two runs at once, again and again, each time after the interruption the
 *  database now holds; nothing is pending. */
async function deployTwiceAtOnce(db: Db, cwd: string): Promise<void> {
  const left = await interruptions(db);
  assertEquals(left.length, 1);
  for (let round = 0; round < ROUNDS; round++) {
    await db
      .collection(MIGRATION_LOCK_COLLECTION)
      .updateOne({}, { $set: { applying: left } });
    await Promise.all([
      migrateCommand({ cwd, force: true }),
      migrateCommand({ cwd, force: true }),
    ]);
    assertEquals(await interruptions(db), []);
  }
}

test({
  name: "migration lock: a rollback that failed does not make the deploys after it fail",
  timeout: 60_000 + ROUNDS * 5_000,
  fn: async () => {
    await withPending(
      async ({ db, cwd, items }) => {
        await migrateCommand({ cwd, force: true });
        Reflect.set(globalThis, "refuseDown", true);
        try {
          await assertRejects(() => rollbackCommand({ cwd, force: true }));
        } finally {
          Reflect.deleteProperty(globalThis, "refuseDown");
        }
        await deployTwiceAtOnce(db, cwd);
        assertEquals(await items(), [10]);
      },
      "",
      "",
      `if (globalThis.refuseDown) throw new Error("no way back");`,
    );
  },
});

const FAILS_ONCE = `if (globalThis.failOnce) { delete globalThis.failOnce; throw new Error("half-way"); }`;

async function failMigrating(cwd: string): Promise<void> {
  Reflect.set(globalThis, "failOnce", true);
  await assertRejects(
    () => migrateCommand({ cwd, force: true }),
    Error,
    "half-way",
  );
}

test({
  name: "migration lock: a failed migration withdrawn from the chain does not make the deploys after it fail",
  timeout: 60_000 + ROUNDS * 5_000,
  fn: async () => {
    await withPending(async ({ db, cwd, items }) => {
      await failMigrating(cwd);
      await rm(`${cwd}/migrations/${TENFOLD}.ts`);
      await deployTwiceAtOnce(db, cwd);
      assertEquals(await items(), [1]);
    }, FAILS_ONCE);
  },
});

test({
  name: "migration lock: a run does not refuse for what a run before the one it waited for left",
  timeout: 60_000 + ROUNDS * 5_000,
  fn: async () => {
    for (let round = 0; round < ROUNDS; round++) {
      await withPending(async ({ db, cwd, items }) => {
        await failMigrating(cwd);
        await Promise.all([
          migrateCommand({ cwd, force: true }),
          migrateCommand({ cwd, force: true }),
        ]);
        assertEquals(await items(), [10]);
        assertEquals(await interruptions(db), []);
      }, FAILS_ONCE);
    }
  },
});

test("migration lock: a run that waited for one that touched no migration applies the one an earlier run left", async () => {
  await withPending(async ({ db, cwd, items }) => {
    await failMigrating(cwd);
    let waiting: Promise<void> | undefined;
    await withMigrationLock(db, "elsewhere", async () => {
      waiting = migrateCommand({ cwd, force: true });
      await new Promise((resolve) => setTimeout(resolve, 2_000));
    });
    await waiting;
    assertEquals(await items(), [10]);
    assertEquals(await interruptions(db), []);
  }, FAILS_ONCE);
});

test("migration lock: an interrupted migration still pending is not hidden by a run that did something else", async () => {
  await withPending(async ({ db, cwd }) => {
    await failMigrating(cwd);
    await syncCommand({ cwd, force: true });
    await withMigrationLock(db, "elsewhere", async (locked) => {
      await recordApplying(locked, { migration: BASE, direction: "up" });
      await recordApplying(locked, {
        migration: TENFOLD,
        direction: "up",
        instance: "shop:1",
      });
    });
    assertEquals(
      (await interruptions(db)).map(({ migration }) => migration),
      [TENFOLD],
    );
  }, FAILS_ONCE);
});

test("migration lock: a run waiting for one that fails in the middle of a migration refuses, without calling it frozen", async () => {
  await withPending(async ({ db, cwd, items }) => {
    let refused: Promise<Error> | undefined;
    await assertRejects(
      () =>
        withMigrationLock(db, "elsewhere", async (locked) => {
          await recordApplying(locked, { migration: TENFOLD, direction: "up" });
          refused = assertRejects(
            () => migrateCommand({ cwd, force: true }),
            MigrationInterruptedError,
          );
          await new Promise((resolve) => setTimeout(resolve, 2_000));
          throw new Error("half-way");
        }),
      Error,
      "half-way",
    );
    const error = await refused;
    assert(error?.message.includes("from its first operation"));
    assert(error?.message.includes("the next run does not refuse"));
    assert(!error?.message.includes("is really gone"));
    assertEquals(await items(), [1]);
  });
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

const LATE_WRITES: ((locked: Db) => Promise<unknown>)[] = [
  (locked) =>
    locked.collection<Item>("items").updateMany({}, { $inc: { n: 1 } }),
  (locked) => locked.collection<Item>("items").deleteMany({ _id: "b" }),
  (locked) =>
    locked
      .collection<Item>("items")
      .bulkWrite(
        [{ updateOne: { filter: { _id: "a" }, update: { $inc: { n: 1 } } } }],
        {
          ordered: false,
        },
      ),
  (locked) =>
    locked.collection<Item>("items").bulkWrite([
      {
        updateOne: {
          filter: { _id: "a" },
          update: [{ $set: { n: { $add: ["$n", 1] } } }],
        },
      },
    ]),
  (locked) =>
    locked.collection<Item>("items").bulkWrite([
      {
        updateOne: {
          filter: { _id: "a" },
          update: [{ $set: { n: { $add: ["$n", 1] } } }],
          upsert: true,
        },
      },
    ]),
  (locked) =>
    locked
      .collection<Item>("items")
      .updateOne({ _id: "a" }, [{ $set: { n: { $add: ["$n", 1] } } }], {
        upsert: true,
      }),
];

test({
  name: "migration lock: a write that reaches the server after its lease is refused, then sent again under a new one",
  timeout: 30_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      const items = db.collection<Item>("items");
      await items.insertMany([
        { _id: "a", n: 1 },
        { _id: "b", n: 1 },
      ]);
      for (const write of LATE_WRITES) {
        await withMigrationLock(slowToSend(db, 900, 1), "migrate", write, {
          leaseMs: 600,
        });
      }
      assertEquals(await items.find({}).toArray(), [{ _id: "a", n: 6 }]);
    });
  },
});

test({
  name: "migration lock: a write that reaches the server after another run took over is refused for good",
  timeout: 30_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      const items = db.collection<Item>("items");
      await items.insertMany([
        { _id: "a", n: 1 },
        { _id: "b", n: 1 },
      ]);
      for (const write of LATE_WRITES) {
        await assertRejects(
          () =>
            withMigrationLock(
              slowToSend(db, 900, 1, () =>
                db
                  .collection(MIGRATION_LOCK_COLLECTION)
                  .updateOne({}, [{ $set: { owner: "another run" } }]),
              ),
              "migrate",
              write,
              { leaseMs: 600 },
            ),
          MigrationLockLostError,
        );
        await db.collection(MIGRATION_LOCK_COLLECTION).deleteMany({});
      }
      assertEquals(await items.countDocuments({ n: 1 }), 2);
    });
  },
});

test("migration lock: a dead run's database is only taken a third of a lease after the lease", async (t) => {
  await withDatabase(t.name, async (db) => {
    const leaseMs = 3_000;
    const abandon = () =>
      db.collection<{ _id: string }>(MIGRATION_LOCK_COLLECTION).updateOne(
        { _id: "migration" },
        [
          {
            $set: {
              owner: "dead",
              holder: { command: "migrate", host: "h", pid: 1, since: "$$NOW" },
              expiresAt: "$$NOW",
            },
          },
        ],
        { upsert: true },
      );
    await abandon();
    await assertRejects(
      () =>
        withMigrationLock(db, "migrate", async () => {}, {
          leaseMs,
          waitMs: 600,
        }),
      MigrationLockedError,
    );
    await abandon();
    assertEquals(
      await withMigrationLock(db, "migrate", async () => "ran", { leaseMs }),
      "ran",
    );
  });
});

test({
  name: "migration lock: a server that never confirms the lock's writes does not hang the run",
  timeout: 60_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      const silent = withCollection(db, MIGRATION_LOCK_COLLECTION, (locks) => {
        const updateOne = locks.updateOne.bind(locks);
        Reflect.set(locks, "updateOne", (...args: unknown[]) => {
          Reflect.apply(updateOne, locks, args);
          return new Promise(() => {});
        });
      });
      assertEquals(
        await withMigrationLock(silent, "migrate", async () => "ran"),
        "ran",
      );
      const held = await db.collection(MIGRATION_LOCK_COLLECTION).findOne({});
      assertEquals(Object.keys(held ?? {}), ["_id"]);
    });
  },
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

/** `db`, where `alter` edits the handle of one collection. */
function withCollection(
  db: Db,
  altered: string,
  alter: (collection: Collection) => void,
): Db {
  return new Proxy(db, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if (property !== "collection") {
        return typeof value === "function" ? value.bind(target) : value;
      }
      return (name: string, options?: object) => {
        const collection = target.collection(name, options);
        if (name === altered) alter(collection);
        return collection;
      };
    },
  });
}

/** `db`, whose first writes to `items` leave `ms` after they were decided. */
function slowToSend(
  db: Db,
  ms: number,
  times = Number.POSITIVE_INFINITY,
  meanwhile: () => Promise<unknown> = async () => {},
): Db {
  let sent = 0;
  return withCollection(db, "items", (collection) => {
    for (const method of [
      "updateOne",
      "updateMany",
      "deleteMany",
      "bulkWrite",
    ]) {
      const original = Reflect.get(collection, method).bind(collection);
      Reflect.set(collection, method, async (...args: unknown[]) => {
        if (sent++ < times) {
          await meanwhile();
          await new Promise((resolve) => setTimeout(resolve, ms));
        }
        return await Reflect.apply(original, collection, args);
      });
    }
  });
}
