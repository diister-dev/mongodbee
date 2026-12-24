/**
 * What a migration knows of each multi-model instance: which ones it must
 * reach, and what it writes in their history.
 */
import { test } from "../+harness.ts";
import { assertEquals, assertRejects } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import type { Db } from "../../src/mongodb.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { migrationBuilder } from "../../src/migration/builder.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import {
  createMultiCollectionInfo,
  discoverMultiCollectionInstances,
  getMultiCollectionMigrations,
  multiCollectionInstanceExists,
  shouldInstanceReceiveMigrationFromChain,
} from "../../src/migration/multicollection-registry.ts";
import { detectInstancesNeedingCatchUp } from "../../src/migration/catch-up.ts";
import { catchUpInstances } from "../../src/migration/cli/utils/catch-up.ts";
import { markMigrationAsApplied } from "../../src/migration/state.ts";
import * as v from "../../src/schema.ts";

const schemas = {
  collections: {},
  multiModels: { shop: { item: { _id: v.string(), price: v.number() } } },
};

const created = migrationDefinition("2026_01_01_0000_A@created", "created", {
  parent: null,
  schemas,
  migrate: (b) => b.compile(),
});

const doubled = migrationDefinition("2026_01_02_0000_B@doubled", "doubled", {
  parent: created,
  schemas,
  migrate: (b) => {
    const items = b.multiModelInstances("shop").type("item");
    items.transform({
      up: (doc) => ({ ...doc, price: Number(doc.price) * 2 }),
      down: (doc) => ({ ...doc, price: Number(doc.price) / 2 }),
    });
    items.seed([{ _id: "item:seeded", price: 1 }]);
    return b.compile();
  },
});

const operationsOf = (migration: typeof doubled) =>
  migration.migrate(migrationBuilder({ schemas })).operations;

const run = (db: Db, direction: "up" | "down" = "up") =>
  createMongodbApplier(db, doubled, {
    currentMigrationId: doubled.id,
  }).applyMigration(operationsOf(doubled), direction);

async function addInstance(db: Db, name: string): Promise<void> {
  await createMultiCollectionInfo(db, name, "shop", created.id);
  await db
    .collection(name)
    .insertOne({ _id: "item:1", _type: "item", price: 10 } as never);
}

const priceIn = async (db: Db, name: string) =>
  (await db.collection(name).findOne({ _id: "item:1" } as never))?.price;

const historyOf = async (db: Db, name: string) =>
  (await getMultiCollectionMigrations(db, name))?.appliedMigrations.map(
    ({ id, operation }) => `${operation} ${id}`,
  );

/** `db`, whose next read of the `type` document of `collection` fails. */
function failingRead(
  db: Db,
  collection: string,
  type: string,
  error: Error,
): Db {
  let failed = false;
  const wrap = <T extends object>(target: T, overrides: object): T =>
    new Proxy(target, {
      get(_, key) {
        if (key in overrides) return overrides[key as keyof typeof overrides];
        const value = Reflect.get(target, key, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
  return wrap(db, {
    collection: (name: string, options: never) => {
      const real = db.collection(name, options);
      if (name !== collection) return real;
      return wrap(real, {
        findOne: (filter: { _type?: string }, ...rest: never[]) => {
          if (failed || filter._type !== type) {
            return real.findOne(filter, ...rest);
          }
          failed = true;
          return Promise.reject(error);
        },
      });
    },
  });
}

test("a read error on an instance's history stops the migration, which the next run completes", async (t) => {
  await withDatabase(t.name, async (db) => {
    await addInstance(db, "shop:paris");
    const lost = new Error("connection reset");

    await assertRejects(
      () => run(failingRead(db, "shop:paris", "_migrations", lost)),
      Error,
      "connection reset",
    );
    assertEquals(await priceIn(db, "shop:paris"), 10);
    assertEquals(await historyOf(db, "shop:paris"), [`applied ${created.id}`]);

    await run(db);
    assertEquals(await priceIn(db, "shop:paris"), 20);
  });
});

test("a migration is recorded once on each instance: applied, reverted, then caught up", async (t) => {
  await withDatabase(t.name, async (db) => {
    await addInstance(db, "shop:paris");
    await run(db);
    const applied = [`applied ${created.id}`, `applied ${doubled.id}`];
    assertEquals(await historyOf(db, "shop:paris"), applied);
    await run(db, "down");
    assertEquals(await historyOf(db, "shop:paris"), [
      ...applied,
      `reverted ${doubled.id}`,
    ]);

    await addInstance(db, "shop:lyon");
    for (const migration of [created, doubled]) {
      await markMigrationAsApplied(db, migration.id, migration.name);
    }
    const chain = [created, doubled];
    await catchUpInstances(
      db,
      chain,
      await detectInstancesNeedingCatchUp(db, chain),
    );
    assertEquals(await priceIn(db, "shop:lyon"), 20);
    assertEquals(await historyOf(db, "shop:lyon"), applied);
  });
});

test("an instance a migration creates or marks holds that migration once in its history", async (t) => {
  await withDatabase(t.name, async (db) => {
    await db.createCollection("corner_store");
    const { operations } = migrationBuilder({ schemas })
      .createMultiModelInstance("shop:paris", "shop")
      .end()
      .markMultiModelType("corner_store", "shop")
      .end()
      .compile();
    await createMongodbApplier(db, created, {
      currentMigrationId: created.id,
    }).applyMigration(operations, "up");
    for (const name of ["shop:paris", "corner_store"]) {
      assertEquals(await historyOf(db, name), [`applied ${created.id}`]);
    }
  });
});

test("a read error on an instance's marker is not read as 'not an instance'", async (t) => {
  await withDatabase(t.name, async (db) => {
    const lost = new Error("connection reset");
    for (const name of ["shop:paris", "corner_store"]) {
      await addInstance(db, name);
      const failing = () => failingRead(db, name, "_information", lost);
      await assertRejects(() => run(failing()), Error, "connection reset");
      assertEquals(await priceIn(db, name), 10);
      await assertRejects(
        () =>
          discoverMultiCollectionInstances(failing(), "shop", {
            onUnverifiedPrefixMatch: "skip",
          }),
        Error,
        "connection reset",
      );
      await assertRejects(
        () => multiCollectionInstanceExists(failing(), name),
        Error,
        "connection reset",
      );
      await assertRejects(
        () =>
          shouldInstanceReceiveMigrationFromChain(
            failingRead(db, name, "_migrations", lost),
            name,
            doubled,
          ),
        Error,
        "connection reset",
      );
    }
  });
});

test("a collection the user may not read, or a view, is left out of the instances", async (t) => {
  await withDatabase(t.name, async (db) => {
    await addInstance(db, "shop:paris");
    await db.createCollection("private");
    const denied = Object.assign(new Error("not authorized"), { code: 13 });
    assertEquals(
      await discoverMultiCollectionInstances(
        failingRead(db, "private", "_information", denied),
        "shop",
      ),
      ["shop:paris"],
    );

    await db.createCollection("broken_view", {
      viewOn: "private",
      pipeline: [{ $set: { x: { $divide: [1, 0] } } }],
    });
    await db.collection("private").insertOne({ x: 1 });
    assertEquals(await discoverMultiCollectionInstances(db, "shop"), [
      "shop:paris",
    ]);
  });
});
