import { test } from "../+harness.ts";
import { assertEquals, assertRejects } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import type { Db } from "../../src/mongodb.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import type { MigrationRule } from "../../src/migration/types.ts";

interface Price {
  readonly _id: string;
  readonly cents?: number;
  readonly euros?: number;
  readonly note?: string;
}

function applier(db: Db, batchSize: number) {
  const migration = migrationDefinition("001", "concurrent", {
    parent: null,
    schemas: { collections: {} },
    migrate: (b) => b.compile(),
  });
  return createMongodbApplier(db, migration, { batchSize });
}

/** The database a migration sees when `write` lands in `collectionName`
 *  between the reads of its pages and their `bulkWrite`. */
function withWriterBeforeBulkWrite(
  db: Db,
  collectionName: string,
  write: (bulkWrites: number) => Promise<void>,
): Db {
  let bulkWrites = 0;
  return new Proxy(db, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if (property !== "collection") {
        return typeof value === "function" ? value.bind(target) : value;
      }
      return (name: string, options?: object) => {
        const collection = target.collection(name, options);
        if (name !== collectionName) return collection;
        const bulkWrite = collection.bulkWrite.bind(collection);
        collection.bulkWrite = async (...args) => {
          bulkWrites++;
          await write(bulkWrites);
          return await bulkWrite(...args);
        };
        return collection;
      };
    },
  });
}

const CENTS_TO_EUROS: MigrationRule = {
  type: "transform_collection",
  collectionName: "prices",
  schema: {},
  up: ({ cents, ...rest }) => ({ ...rest, euros: Number(cents) / 100 }),
  down: (doc) => doc,
};

test("transform: a document written while its page is being transformed keeps that write", async (t) => {
  await withDatabase(t.name, async (db) => {
    const prices = db.collection<Price>("prices");
    await prices.insertMany(
      Array.from({ length: 5 }, (_, i) => ({ _id: `p:${i}`, cents: 100 })),
    );
    const contended = withWriterBeforeBulkWrite(db, "prices", async (n) => {
      if (n === 1) {
        await prices.updateOne(
          { _id: "p:1" },
          { $set: { cents: 250, note: "written by the app" } },
        );
      }
    });
    await applier(contended, 3).applyOperation(CENTS_TO_EUROS);
    assertEquals(await prices.find({}).sort({ _id: 1 }).toArray(), [
      { _id: "p:0", euros: 1 },
      { _id: "p:1", note: "written by the app", euros: 2.5 },
      { _id: "p:2", euros: 1 },
      { _id: "p:3", euros: 1 },
      { _id: "p:4", euros: 1 },
    ]);
  });
});

test("transform: a document that keeps changing does not stop the others from being transformed once", async (t) => {
  await withDatabase(t.name, async (db) => {
    const prices = db.collection<Price & { edits?: number }>("prices");
    await prices.insertMany(
      Array.from({ length: 20 }, (_, i) => ({
        _id: `p:${String(i).padStart(2, "0")}`,
        cents: 100,
      })),
    );
    const contended = withWriterBeforeBulkWrite(db, "prices", async (n) => {
      if (n <= 5) {
        await prices.updateOne({ _id: "p:00" }, { $inc: { edits: 1 } });
      }
    });
    await applier(contended, 16).applyOperation(CENTS_TO_EUROS);
    assertEquals(await prices.countDocuments({ euros: 1 }), 20);
    assertEquals((await prices.findOne({ _id: "p:00" }))?.edits, 5);
  });
});

test("renameType of instances: a document whose new _id is taken is refused, not deleted", async (t) => {
  await withDatabase(t.name, async (db) => {
    const instance = db.collection<{
      _id: string;
      _type: string;
      collectionType?: string;
    }>("shop:1");
    const documents = [
      { _id: "item:1", _type: "item" },
      { _id: "product:1", _type: "product" },
    ];
    await instance.insertMany([
      { _id: "_information", _type: "_information", collectionType: "shop" },
      ...documents,
    ]);
    await assertRejects(() =>
      applier(db, 10).applyOperation({
        type: "rename_multimodel_instances_type",
        schema: {},
        modelType: "shop",
        oldTypeName: "item",
        newTypeName: "product",
      }),
    );
    assertEquals(
      await instance
        .find({ _type: { $ne: "_information" } })
        .sort({ _id: 1 })
        .toArray(),
      documents,
    );
  });
});
