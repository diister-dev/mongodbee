import { mkdir, writeFile } from "node:fs/promises";
import process from "node:process";
import { assertEquals } from "../../+assert.ts";
import { test } from "../../+harness.ts";
import { migrateCommand } from "../../../src/migration/cli/commands/migrate.ts";
import {
  createMultiCollectionInfo,
  getMultiModelAppliedMigrationIds,
} from "../../../src/migration/multicollection-registry.ts";
import { type Db, MongoClient } from "../../../src/mongodb.ts";
import { withTempDir } from "./shared.ts";

const TEST_URI =
  process.env.TEST_MONGODB_URI ||
  process.env.MONGODBEE_TEST_URI ||
  "mongodb://localhost:27017";
const SRC = new URL("../../../src/", import.meta.url).href;
const BASE = "2026_01_01_0900_BASE0001@base";
const CHANGE = "2026_01_02_0900_CHANGE01@change";

const WITH_DRAFT = `shop: { product: { price: v.number() }, draft: { price: v.number() } }`;
const WITHOUT_DRAFT = `shop: { product: { price: v.number() } }`;

const CENTS = `.multiModelInstances("shop").type("product").transform({ up: (doc) => ({ ...doc, price: doc.price * 100 }), down: (doc) => ({ ...doc, price: doc.price / 100 }) }).end().end()`;
const DROP_DRAFTS = `.multiModelInstances("shop").deleteType("draft").end()`;
const CLEAR_DRAFTS = `.multiModelInstances("shop").type("draft").deleteWhere({}).end().end()`;
const PUBLISH_DRAFTS = `.multiModelInstances("shop").renameType("draft", "product").end()`;

function migration(
  id: string,
  parent: string | null,
  models: string,
  steps: string,
): string {
  return `
import * as v from "${SRC}schema.ts";
import { migrationDefinition } from "${SRC}migration/definition.ts";
${parent ? `import parent from "./${parent}.ts";` : ""}
export default migrationDefinition(${JSON.stringify(id)}, ${JSON.stringify(id.split("@")[1])}, {
  parent: ${parent ? "parent" : "null"},
  schemas: { collections: {}, multiModels: { ${models} } },
  migrate: (b) => b${steps}.compile(),
});
`;
}

async function withCaughtUpInstance(
  change: string,
  models: string,
  work: (db: Db) => Promise<void>,
  beforeCatchUp: (db: Db) => Promise<void> = async () => {},
): Promise<void> {
  await withTempDir(async (dir) => {
    const dbName = `mongodbee_test_catchup_${crypto.randomUUID().replace(/-/g, "").slice(0, 8)}`;
    await mkdir(`${dir}/migrations`, { recursive: true });
    await writeFile(
      `${dir}/mongodbee.config.ts`,
      `export default { database: { connection: { uri: ${JSON.stringify(TEST_URI)} }, name: ${JSON.stringify(dbName)} }, paths: { migrations: "./migrations", schemas: "./schemas.ts" }, migration: { validation: { frozen: false } } };`,
    );
    await writeFile(
      `${dir}/schemas.ts`,
      `import * as v from "${SRC}schema.ts";\nexport const schemas = { collections: {}, multiModels: { ${models} } };\n`,
    );
    await writeFile(
      `${dir}/migrations/${BASE}.ts`,
      migration(BASE, null, WITH_DRAFT, ""),
    );
    await writeFile(
      `${dir}/migrations/${CHANGE}.ts`,
      migration(CHANGE, BASE, models, change),
    );
    const client = new MongoClient(TEST_URI);
    try {
      const db = client.db(dbName);
      const instance = async (name: string) => {
        await createMultiCollectionInfo(db, name, "shop", BASE);
        await db
          .collection<{ _id: string; _type: string; price: number }>(name)
          .insertMany([
            { _id: "product:1", _type: "product", price: 1 },
            { _id: "draft:2", _type: "draft", price: 2 },
          ]);
      };
      await instance("shop:early");
      await migrateCommand({ cwd: dir, force: true });
      await instance("shop:late");
      await beforeCatchUp(db);
      await migrateCommand({ cwd: dir, autoSync: true });
      await work(db);
      assertEquals(await getMultiModelAppliedMigrationIds(db, "shop:late"), [
        BASE,
        CHANGE,
      ]);
    } finally {
      await client.db(dbName).dropDatabase();
      await client.close();
    }
  });
}

async function documentsOf(db: Db, name: string) {
  return await db
    .collection<{ _id: string; _type: string; price: number }>(name)
    .find({ _type: { $in: ["product", "draft"] } })
    .sort({ _id: 1 })
    .toArray();
}

test({
  name: "catch-up transforms the late instance and leaves the ones already migrated alone",
  timeout: 60_000,
  fn: async () => {
    await withCaughtUpInstance(CENTS, WITH_DRAFT, async (db) => {
      for (const name of ["shop:late", "shop:early"]) {
        assertEquals(await documentsOf(db, name), [
          { _id: "draft:2", _type: "draft", price: 2 },
          { _id: "product:1", _type: "product", price: 100 },
        ]);
      }
    });
  },
});

for (const [label, change] of [
  ["deleteType", DROP_DRAFTS],
  ["deleteWhere", CLEAR_DRAFTS],
] as const) {
  test({
    name: `catch-up runs a ${label} the late instance missed`,
    timeout: 60_000,
    fn: async () => {
      const models = label === "deleteType" ? WITHOUT_DRAFT : WITH_DRAFT;
      await withCaughtUpInstance(change, models, async (db) => {
        assertEquals(await documentsOf(db, "shop:late"), [
          { _id: "product:1", _type: "product", price: 1 },
        ]);
      });
    },
  });
}

test({
  name: "catch-up runs a renameType the late instance missed",
  timeout: 60_000,
  fn: async () => {
    await withCaughtUpInstance(PUBLISH_DRAFTS, WITHOUT_DRAFT, async (db) => {
      assertEquals(await documentsOf(db, "shop:late"), [
        { _id: "product:1", _type: "product", price: 1 },
        { _id: "product:2", _type: "product", price: 2 },
      ]);
    });
  },
});

test({
  name: "catch-up renames then transforms a late instance that already has the current validator, and leaves it on",
  timeout: 60_000,
  fn: async () => {
    const validation = async (db: Db, name: string) => {
      const [info] = await db.listCollections({ name }).toArray();
      const { validator, validationLevel } =
        (info as { options?: Record<string, unknown> }).options ?? {};
      return { validator, validationLevel };
    };
    const label = `.multiModelInstances("shop").type("product").transform({ up: (doc) => ({ ...doc, price: String(doc.price) }), down: (doc) => ({ ...doc, price: Number(doc.price) }) }).end().end()`;
    await withCaughtUpInstance(
      PUBLISH_DRAFTS + label,
      "shop: { product: { price: v.string() } }",
      async (db) => {
        assertEquals(
          (await documentsOf(db, "shop:late")).map((doc) => doc as unknown),
          [
            { _id: "product:1", _type: "product", price: "1" },
            { _id: "product:2", _type: "product", price: "2" },
          ],
        );
        assertEquals(
          await validation(db, "shop:late"),
          await validation(db, "shop:early"),
        );
      },
      async (db) => {
        await db.command({
          collMod: "shop:late",
          ...(await validation(db, "shop:early")),
        });
      },
    );
  },
});
