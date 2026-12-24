import * as m from "mongodb";
import { test } from "../+harness.ts";
import { assert, assertEquals, assertRejects } from "../+assert.ts";
import { TEST_URI, withDatabase } from "../+shared.ts";
import { type Db, MongoClient } from "../../src/mongodb.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { withMigrationLock } from "../../src/migration/migration-lock.ts";
import type { MigrationRule } from "../../src/migration/types.ts";

type Doc = Record<string, unknown>;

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
  return withWriterBefore(db, collectionName, "bulkWrite", write);
}

function withWriterBefore(
  db: Db,
  collectionName: string,
  method: "bulkWrite" | "replaceOne" | "deleteOne",
  write: (
    calls: number,
    operations: unknown,
    options: unknown,
  ) => Promise<void>,
): Db {
  let calls = 0;
  return new Proxy(db, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if (property !== "collection") {
        return typeof value === "function" ? value.bind(target) : value;
      }
      return (name: string, options?: object) => {
        const collection = target.collection(name, options);
        if (name !== collectionName) return collection;
        const original = Reflect.get(collection, method).bind(collection);
        Reflect.set(collection, method, async (...args: unknown[]) => {
          calls++;
          await write(calls, args[0], args[1]);
          return await Reflect.apply(original, collection, args);
        });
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

test("transform: only the documents it changes are written", async (t) => {
  await withDatabase(t.name, async (db) => {
    const prices = db.collection<Price>("prices");
    await prices.insertMany([
      { _id: "p:0", euros: 1 },
      { _id: "p:1", cents: 100 },
    ]);
    const written: unknown[] = [];
    const observed = withWriterBefore(
      db,
      "prices",
      "bulkWrite",
      async (_, operations) => {
        written.push(
          ...(operations as { updateOne: { filter: { _id: string } } }[]).map(
            ({ updateOne }) => updateOne.filter._id,
          ),
        );
      },
    );
    await applier(observed, 10).applyOperation({
      ...CENTS_TO_EUROS,
      up: (doc) =>
        "cents" in doc ? { _id: doc._id, euros: Number(doc.cents) / 100 } : doc,
    } as MigrationRule);
    assertEquals(written, ["p:1"]);
    assertEquals(await prices.find({}).sort({ _id: 1 }).toArray(), [
      { _id: "p:0", euros: 1 },
      { _id: "p:1", euros: 1 },
    ]);
  });
});

test("transform: a binary edited in place is written", async (t) => {
  await withDatabase(t.name, async (db) => {
    const files = db.collection<{ _id: string; hash: m.Binary }>("prices");
    await files.insertOne({
      _id: "f:1",
      hash: new m.Binary(new Uint8Array([1, 2, 3])),
    });
    let runs = 0;
    await applier(db, 10).applyOperation({
      ...CENTS_TO_EUROS,
      up: (doc) => {
        runs++;
        (doc.hash as m.Binary).buffer.fill(9);
        return doc;
      },
    } as MigrationRule);
    const stored = await files.findOne({ _id: "f:1" });
    assertEquals([...(stored?.hash.buffer ?? [])], [9, 9, 9]);
    assertEquals(runs, 1);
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

for (const operation of [
  {
    type: "flow",
    from: { collection: "inbox" },
    into: { collection: "archive" },
    map: (doc) => ({ label: doc.label }),
    sourceDisposition: "consume",
    irreversible: true,
  },
  {
    type: "flow_to_scope",
    from: { kind: "collection", name: "inbox" },
    into: { collection: "archive" },
    scope: () => "tenant:1",
    toType: () => "message",
    sourceDisposition: "consume",
  },
] satisfies MigrationRule[]) {
  test(`${operation.type} consume: a document written in the source behind the cursor is moved too`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const inbox = db.collection<{ _id: string; label: string }>("inbox");
      await inbox.insertMany([
        { _id: "m:2", label: "two" },
        { _id: "m:3", label: "three" },
      ]);
      const contended = withWriterBeforeBulkWrite(db, "archive", async (n) => {
        if (n === 1) await inbox.insertOne({ _id: "m:1", label: "late" });
      });
      await applier(contended, 10).applyOperation(operation);
      assertEquals(
        (await db.collection("archive").find({}).toArray())
          .map((doc) => doc.label)
          .sort(),
        ["late", "three", "two"],
      );
      assertEquals(await inbox.countDocuments({}), 0);
    });
  });
}

test("flow consume: two documents whose _id print the same are two documents in the target", async (t) => {
  await withDatabase(t.name, async (db) => {
    const ids: unknown[] = [
      4,
      "4",
      "string:4",
      new m.ObjectId("66e0c8a80000000000000001"),
      "66e0c8a80000000000000001",
      { day: 1 },
      { day: 2 },
      new Date(1_000),
      new Date(1_001),
      m.Long.fromString("9007199254740993"),
      m.Long.fromString("9007199254740994"),
    ];
    const inbox = db.collection("inbox");
    await inbox.insertMany(ids.map((_id, n) => ({ _id, n })) as never);
    await applier(db, 3).applyOperation({
      type: "flow",
      from: { collection: "inbox" },
      into: { collection: "archive" },
      map: ({ n }) => ({ n }),
      sourceDisposition: "consume",
      irreversible: true,
    });
    const moved = await db.collection("archive").find({}).toArray();
    assertEquals(
      moved.map(({ n }) => n).sort((a, b) => a - b),
      ids.map((_, n) => n),
    );
    assertEquals(await inbox.countDocuments({}), 0);
  });
});

test("flow consume: a document changed, copied again, then changed back is in the target as it was last", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = db.collection<{ _id: string; label: string }>("inbox");
    const write = (label: string) =>
      inbox.replaceOne({ _id: "m:1" }, { label }, { upsert: true });
    await write("first");
    let copies = 0;
    let deletions = 0;
    const contended = withWriterBeforeBulkWrite(
      withWriterBeforeBulkWrite(db, "archive", async () => {
        if (++copies === 1) await write("second");
      }),
      "inbox",
      async () => {
        if (++deletions === 1) await write("first");
      },
    );
    await applier(contended, 10).applyOperation({
      type: "flow",
      from: { collection: "inbox" },
      into: { collection: "archive" },
      map: ({ label }) => ({ label }),
      sourceDisposition: "consume",
      irreversible: true,
    });
    assertEquals(await inbox.countDocuments({}), 0);
    assertEquals(
      (await db.collection("archive").find({}).toArray()).map(
        ({ label }) => label,
      ),
      ["first"],
    );
  });
});

test("flow consume: a document written again as it was, once its copy was deleted from the target, is copied again", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = db.collection<{ _id: string; label: string }>("inbox");
    const archive = db.collection("archive");
    await inbox.insertMany([
      { _id: "m:1", label: "first" },
      { _id: "m:2", label: "second" },
    ]);
    let deletions = 0;
    const contended = withWriterBeforeBulkWrite(db, "inbox", async () => {
      if (++deletions !== 2) return;
      await archive.deleteOne({ label: "first" });
      await inbox.insertOne({ _id: "m:1", label: "first" });
    });
    await applier(contended, 1).applyOperation({
      type: "flow",
      from: { collection: "inbox" },
      into: { collection: "archive" },
      map: ({ label }) => ({ label }),
      sourceDisposition: "consume",
      irreversible: true,
    });
    assertEquals(await inbox.countDocuments({}), 0);
    assertEquals(await archive.distinct("label"), ["first", "second"]);
  });
});

for (const onConflict of ["error", "skip"] as const) {
  test(`flow_to_scope consume, ${onConflict}: a document written just before the source is dropped is not dropped with it`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const validator = { label: { $type: "string" } };
      await db.createCollection("inbox", { validator });
      const inbox = db.collection<{ _id: string; label: string }>("inbox");
      await inbox.insertOne({ _id: "m:1", label: "first" });
      if (onConflict === "skip") {
        await db
          .collection<{ _id: string }>("archive")
          .insertOne({ _id: "m:2" });
      }
      const attempts: string[] = [];
      const write = async (_id: string) => {
        await inbox.insertOne({ _id, label: "late" }).then(
          () => attempts.push("written"),
          () => attempts.push("refused"),
        );
      };
      const contended = new Proxy(db, {
        get(target, property) {
          const value = Reflect.get(target, property, target);
          if (typeof value !== "function") return value;
          if (property === "command") {
            return async (command: Doc) => {
              if (attempts.length === 0) await write("m:2");
              return await target.command(command);
            };
          }
          if (property !== "collection") return value.bind(target);
          return (name: string, options?: object) => {
            const collection = target.collection(name, options);
            const drop = collection.drop.bind(collection);
            collection.drop = async () => {
              await write("m:3");
              return await drop();
            };
            return collection;
          };
        },
      });
      await applier(contended, 10).applyOperation({
        type: "flow_to_scope",
        from: { kind: "collection", name: "inbox" },
        into: { collection: "archive" },
        scope: () => "tenant:1",
        toType: () => "message",
        onConflict,
        sourceDisposition: "consume",
      });
      if (onConflict === "error") {
        assertEquals(attempts, ["written", "refused"]);
        assertEquals(await db.collection("archive").countDocuments(), 2);
        assertEquals(await db.listCollections({ name: "inbox" }).toArray(), []);
        return;
      }
      // The late one meets a document of the target: it stays, and so does the
      // source, open again under its own validator.
      assertEquals(attempts, ["written"]);
      assertEquals(await inbox.find({}).toArray(), [
        { _id: "m:2", label: "late" },
      ]);
      await inbox.insertOne({ _id: "m:4", label: "after" });
      await assertRejects(() =>
        inbox.insertOne({ _id: "m:5", label: 5 } as never),
      );
    });
  });
}

const INBOX_TO_ARCHIVE = {
  type: "flow_to_scope",
  from: { kind: "collection", name: "inbox" },
  into: { collection: "archive" },
  scope: () => "tenant:1",
  toType: () => "message",
  sourceDisposition: "consume",
} satisfies MigrationRule;

for (const [target, options, padding] of [
  ["plain", {}, 0],
  ["scoped", {}, 0],
  ["collated", { collation: { locale: "en", strength: 2 } }, 0],
  ["heavy", {}, 8_500_000],
] as const) {
  for (const stage of ["delete", "commit", "committed"] as const) {
    // It cannot tell its own earlier copy any more: a conflict, and no loss.
    if (target === "scoped" && stage === "commit") continue;
    test({
      name: `flow consume, ${target} target: a busy document whose transaction fails (${stage}) is copied as it is before it goes`,
      timeout: 60_000,
      fn: async () => {
        await withDatabase(`undone ${target} ${stage}`, async (db) => {
          await db.createCollection("archive", options);
          const inbox = db.collection<{ _id: string }>("inbox");
          const pad = "x".repeat(padding);
          let version = 1;
          await inbox.insertOne({ _id: "m:1", version, pad } as never);
          const write = async () => {
            await inbox.updateOne(
              { _id: "m:1" },
              { $set: { version: ++version } },
            );
          };
          let failures = 0;
          const unreliable = withWriterBefore(
            withWriterBeforeBulkWrite(db, "inbox", write),
            "inbox",
            "deleteOne",
            async (_calls, _filter, options) => {
              const { session } = options as { session: m.ClientSession };
              if (failures++ > 0) return;
              const lost = new m.MongoNetworkError("connection closed");
              lost.addErrorLabel("TransientTransactionError");
              if (stage === "delete") throw lost;
              const commit = session.commitTransaction.bind(session);
              session.commitTransaction = async () => {
                session.commitTransaction = commit;
                if (stage === "committed") await commit();
                else await session.abortTransaction();
                throw lost;
              };
            },
          );
          await applier(unreliable, 1).applyOperation(
            target === "scoped"
              ? INBOX_TO_ARCHIVE
              : {
                  type: "flow",
                  from: { collection: "inbox" },
                  into: { collection: "archive" },
                  map: ({ version }) => ({ version, pad }),
                  sourceDisposition: "consume",
                  irreversible: true,
                },
          );
          assert(failures > 0);
          assertEquals(await inbox.countDocuments({}), 0);
          assertEquals(await db.collection("archive").distinct("version"), [
            version,
          ]);
        });
      },
    });
  }
}

test("flow_to_scope consume: a copy whose commit was not answered is not taken for the one another document had there", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = db.collection<{ _id: string }>("inbox");
    const archive = db.collection<{ _id: string }>("archive");
    const first = { slot: "note:1", label: "first" };
    await inbox.insertMany([
      { _id: "a", ...first },
      { _id: "busy", slot: "note:2", label: "busy" },
    ] as never);
    let writes = 0;
    const contended = withWriterBefore(
      db,
      "inbox",
      "bulkWrite",
      async (_calls, operations) => {
        const [{ deleteOne }] = operations as {
          deleteOne: { filter: { _id: string } };
        }[];
        if (deleteOne.filter._id !== "busy") return;
        const last = ++writes === 21;
        if (last) await archive.deleteOne({ _id: "note:1" });
        await inbox.updateOne(
          { _id: "busy" },
          { $set: last ? first : { label: `busy ${writes}` } },
        );
      },
    );
    const unanswered = withWriterBefore(
      contended,
      "inbox",
      "deleteOne",
      async (_calls, _filter, options) => {
        const { session } = options as { session: m.ClientSession };
        const commit = session.commitTransaction.bind(session);
        session.commitTransaction = async () => {
          await commit();
          await inbox.insertOne({
            _id: "a",
            slot: "note:1",
            label: "second",
          } as never);
          const lost = new m.MongoNetworkError("connection closed");
          lost.addErrorLabel("TransientTransactionError");
          throw lost;
        };
      },
    );
    await applier(unanswered, 1).applyOperation({
      ...INBOX_TO_ARCHIVE,
      map: ({ slot, label }: Doc) => ({ _id: slot, label }),
      onConflict: "skip",
    });
    assertEquals(writes, 21);
    assertEquals(await archive.distinct("label"), ["first"]);
    assertEquals(await inbox.distinct("label"), ["second"]);
  });
});

test("flow_to_scope consume: a document the application writes in the target under an _id about to be written is not overwritten", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = db.collection<{ _id: string; label: string }>("inbox");
    const archive = db.collection<{ _id: string; label: string }>("archive");
    await inbox.insertOne({ _id: "m:1", label: "moved" });
    const contended = withWriterBeforeBulkWrite(db, "archive", async (n) => {
      if (n === 1) await archive.insertOne({ _id: "m:1", label: "theirs" });
    });
    await assertRejects(
      () => applier(contended, 10).applyOperation(INBOX_TO_ARCHIVE),
      Error,
      "conflict on (tenant:1, message, m:1)",
    );
    await applier(db, 10).applyOperation({
      ...INBOX_TO_ARCHIVE,
      onConflict: "skip",
    });
    assertEquals(await archive.find({}).toArray(), [
      { _id: "m:1", label: "theirs" },
    ]);
    assertEquals(await inbox.find({}).toArray(), [
      { _id: "m:1", label: "moved" },
    ]);
  });
});

for (const locked of [false, true]) {
  test(`flow_to_scope consume: an _id taken in the target ${locked ? "under the migration lock" : "without the lock"} holds back its document alone`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const inbox = db.collection<{ _id: string; label: string }>("inbox");
      const archive = db.collection<{ _id: string; label: string }>("archive");
      await inbox.insertMany(
        ["m:1", "m:2", "m:3"].map((_id) => ({ _id, label: "moved" })),
      );
      const contended = withWriterBeforeBulkWrite(db, "archive", async (n) => {
        if (n === 1) await archive.insertOne({ _id: "m:2", label: "theirs" });
      });
      const flow = (db: Db) =>
        applier(db, 10).applyOperation({
          ...INBOX_TO_ARCHIVE,
          onConflict: "skip",
        });
      await (locked
        ? withMigrationLock(contended, "test", flow)
        : flow(contended));
      const labels = await archive.find({}).sort({ _id: 1 }).toArray();
      assertEquals(
        labels.map(({ _id, label }) => [_id, label]),
        [
          ["m:1", "moved"],
          ["m:2", "theirs"],
          ["m:3", "moved"],
        ],
      );
      assertEquals(await inbox.find({}).toArray(), [
        { _id: "m:2", label: "moved" },
      ]);
    });
  });
}

test("flow_to_scope consume, merge: a target document deleted before it is written is written whole", async (t) => {
  await withDatabase(t.name, async (db) => {
    await db
      .collection<{ _id: string; label: string }>("inbox")
      .insertOne({ _id: "m:1", label: "moved" });
    const archive = db.collection<{ _id: string; note: string }>("archive");
    await archive.insertOne({ _id: "m:1", note: "theirs" });
    const contended = withWriterBeforeBulkWrite(db, "archive", async (n) => {
      if (n === 1) await archive.deleteOne({ _id: "m:1" });
    });
    await applier(contended, 10).applyOperation({
      ...INBOX_TO_ARCHIVE,
      onConflict: "merge",
    });
    assertEquals(await archive.find({}).toArray(), [
      { _id: "m:1", label: "moved", _type: "message", _scope: "tenant:1" },
    ] as never);
  });
});

test("flow_to_scope: two documents with one ObjectId are a conflict", async (t) => {
  await withDatabase(t.name, async (db) => {
    const _id = new m.ObjectId();
    await db.collection("inbox").insertOne({ _id, label: "moved" });
    await db.collection("archive").insertOne({ _id, label: "theirs" });
    await assertRejects(
      () => applier(db, 10).applyOperation(INBOX_TO_ARCHIVE),
      Error,
      "conflict on",
    );
    assertEquals(await db.collection("inbox").countDocuments({}), 1);
    assertEquals(
      (await db.collection("archive").findOne({ _id }))?.label,
      "theirs",
    );
  });
});

test("flow_to_scope consume: a run interrupted after its copy is finished by the next one", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = db.collection<{ _id: string; label: string }>("inbox");
    await inbox.insertMany([
      { _id: "m:1", label: "one" },
      { _id: "m:2", label: "two" },
    ]);
    const dying = withWriterBeforeBulkWrite(db, "inbox", async () => {
      throw new Error("killed");
    });
    await assertRejects(
      () => applier(dying, 10).applyOperation(INBOX_TO_ARCHIVE),
      Error,
      "killed",
    );
    await applier(db, 10).applyOperation(INBOX_TO_ARCHIVE);
    assertEquals(await db.collection("archive").countDocuments(), 2);
    assertEquals(await db.listCollections({ name: "inbox" }).toArray(), []);
  });
});

test("flow consume: a document that stops matching after its copy stays in the source, and one that changes is copied again", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = db.collection<{ _id: string; label: string; open: boolean }>(
      "inbox",
    );
    await inbox.insertMany(
      ["m:1", "m:2", "m:3"].map((_id) => ({ _id, label: "old", open: true })),
    );
    const contended = withWriterBeforeBulkWrite(db, "archive", async (n) => {
      if (n !== 1) return;
      await inbox.updateOne({ _id: "m:1" }, { $set: { open: false } });
      await inbox.updateOne({ _id: "m:2" }, { $set: { label: "new" } });
    });
    await applier(contended, 10).applyOperation({
      type: "flow",
      from: { collection: "inbox", where: { open: true } },
      into: { collection: "archive" },
      map: (doc) => ({ source: doc._id, label: doc.label }),
      sourceDisposition: "consume",
      irreversible: true,
    });
    assertEquals(await inbox.find({}).toArray(), [
      { _id: "m:1", label: "old", open: false },
    ]);
    const moved = await db
      .collection("archive")
      .find({ source: { $in: ["m:2", "m:3"] } })
      .sort({ source: 1 })
      .toArray();
    assertEquals(
      moved.map(({ label }) => label),
      ["new", "old"],
    );
  });
});

test("flow consume: a document changed between the check and its deletion is copied again", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = db.collection<{ _id: string; label: string }>("inbox");
    await inbox.insertOne({ _id: "m:1", label: "old" });
    const contended = withWriterBeforeBulkWrite(db, "inbox", async (n) => {
      if (n === 1) {
        await inbox.updateOne({ _id: "m:1" }, { $set: { label: "new" } });
      }
    });
    await applier(contended, 10).applyOperation({
      type: "flow_to_scope",
      from: { kind: "collection", name: "inbox" },
      into: { collection: "archive" },
      scope: () => "tenant:1",
      toType: () => "message",
      sourceDisposition: "consume",
    });
    assertEquals(await inbox.countDocuments({}), 0);
    assertEquals(await db.collection("archive").find({}).toArray(), [
      { _id: "m:1", label: "new", _type: "message", _scope: "tenant:1" },
    ] as never);
  });
});

test({
  name: "transform: a document an application transaction holds for seconds is waited for",
  timeout: 60_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      const prices = db.collection<Price>("prices");
      await prices.insertMany(
        Array.from({ length: 5 }, (_, i) => ({ _id: `p:${i}`, cents: 100 })),
      );
      const session = db.client.startSession();
      session.startTransaction();
      await prices.updateOne(
        { _id: "p:2" },
        { $set: { cents: 300 } },
        { session },
      );
      const migrating = applier(db, 10).applyOperation(CENTS_TO_EUROS);
      await new Promise((resolve) => setTimeout(resolve, 8_000));
      await session.commitTransaction();
      await session.endSession();
      await migrating;
      assertEquals(
        (await prices.find({}).sort({ _id: 1 }).toArray()).map((p) => p.euros),
        [1, 1, 3, 1, 1],
      );
    });
  },
});

test({
  name: "transform: a document eight writers never stop changing is transformed once and loses none of their writes",
  timeout: 60_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      const prices = db.collection<Price & { edits?: number }>("prices");
      await prices.insertOne({ _id: "p:1", cents: 100, edits: 0 });
      let writing = true;
      let written = 0;
      const writers = Array.from({ length: 8 }, async () => {
        while (writing) {
          await prices.updateOne({ _id: "p:1" }, { $inc: { edits: 1 } });
          written++;
        }
      });
      try {
        await new Promise((resolve) => setTimeout(resolve, 100));
        await applier(db, 10).applyOperation(CENTS_TO_EUROS);
      } finally {
        writing = false;
        await Promise.all(writers);
      }
      assertEquals(await prices.findOne({ _id: "p:1" }), {
        _id: "p:1",
        edits: written,
        euros: 1,
      });
    });
  },
});

const DOUBLED = (collectionName: string): MigrationRule => ({
  type: "transform_collection",
  collectionName,
  schema: {},
  up: (doc) => ({ ...doc, n: Number(doc.n) * 2 }),
  down: (doc) => doc,
});

test("transform: values, keys and sizes the guarded write must carry are rewritten once", async (t) => {
  await withDatabase(t.name, async (db) => {
    const documents = [
      { _id: 1, n: 1, not: Number.NaN, zero: -0 },
      { _id: 2, n: 1, big: m.Long.fromString("9007199254740993") },
      { _id: 3, n: 1, nested: { "a.b": 1, $c: 2 }, order: { b: 1, a: 2 } },
      { _id: 4, n: 1, re: new m.BSONRegExp("a", "sx"), symbol: symbol("s") },
      { _id: "$name", n: 1, text: "$n" },
      { _id: 5, n: 1, at: new m.Timestamp({ t: 0, i: 0 }) },
      { _id: 6, n: 1, text: "x".repeat(10 * 1024 * 1024) },
    ];
    await db.collection("odd").insertMany(documents as never);
    await applier(db, 10).applyOperation(DOUBLED("odd"));
    assertEquals(await db.collection("odd").countDocuments({ n: 2 }), 7);
    const order = await db.collection("odd").findOne({ _id: 3 } as never);
    assertEquals(Object.keys(order?.order), ["b", "a"]);
    assertEquals(order?.nested, { "a.b": 1, $c: 2 });
  });
});

function symbol(value: string): m.BSONSymbol {
  return new m.BSONSymbol(value);
}

test("transform: a capped collection is transformed", async (t) => {
  await withDatabase(t.name, async (db) => {
    const capped = await db.createCollection("events", {
      capped: true,
      size: 100_000,
    });
    await capped.insertMany([{ n: 1 }, { n: 1 }]);
    await applier(db, 10).applyOperation(DOUBLED("events"));
    assertEquals(await capped.countDocuments({ n: 2 }), 2);
  });
});

test("transform: a write that only changes case is kept in a case-insensitive collection", async (t) => {
  await withDatabase(t.name, async (db) => {
    const tags = await db.createCollection<{ _id: string; name: string }>(
      "tags",
      { collation: { locale: "en", strength: 2 } },
    );
    await tags.insertOne({ _id: "t:1", name: "vip" });
    let calls = 0;
    const contended = withWriterBeforeBulkWrite(db, "tags", async () => {
      if (calls++ === 0) {
        await tags.updateOne({ _id: "t:1" }, { $set: { name: "VIP" } });
      }
    });
    await applier(contended, 10).applyOperation({
      type: "transform_collection",
      collectionName: "tags",
      schema: {},
      up: (doc) => ({ ...doc, seen: true }),
      down: (doc) => doc,
    });
    assertEquals(await tags.findOne({ _id: "t:1" }), {
      _id: "t:1",
      name: "VIP",
      seen: true,
    } as never);
  });
});

test("renameType of instances: works on a standalone server when the type has a unique index", async (t) => {
  await withDatabase(t.name, async (db) => {
    const client = new MongoClient(TEST_URI);
    const command = standaloneCommand();
    const standalone = client.db(db.databaseName);
    const probe = client.db();
    client.db = () => probe;
    probe.command = command;
    standalone.command = command;
    try {
      const shop = db.collection<Doc & { _id: string }>("shop:1");
      await shop.insertMany([
        { _id: "_information", _type: "_information", collectionType: "shop" },
        { _id: "item:1", _type: "item", sku: "a" },
        { _id: "item:2", _type: "item", sku: "b" },
      ]);
      await shop.createIndex(
        { sku: 1 },
        { unique: true, partialFilterExpression: { sku: { $exists: true } } },
      );
      await applier(standalone, 10).applyOperation({
        type: "rename_multimodel_instances_type",
        schema: {},
        modelType: "shop",
        oldTypeName: "item",
        newTypeName: "product",
      });
      assertEquals(
        await shop.find({ _type: "product" }).sort({ _id: 1 }).toArray(),
        [
          { _id: "product:1", _type: "product", sku: "a" },
          { _id: "product:2", _type: "product", sku: "b" },
        ],
      );
    } finally {
      await client.close();
    }
  });
});

/** What a standalone server answers when asked whether it has transactions. */
function standaloneCommand(): Db["command"] {
  return async () => ({ ok: 1, process: "mongod" });
}

test({
  name: "flow consume: under the migration lock, a document written before every attempt is copied while it is locked",
  timeout: 30_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      const prices = db.collection<Price & { edits: number }>("prices");
      await prices.insertOne({ _id: "p:1", cents: 100, edits: 0 });
      const contended = withWriterBeforeBulkWrite(db, "prices", async () => {
        await prices.updateOne({ _id: "p:1" }, { $inc: { edits: 1 } });
      });
      await withMigrationLock(contended, "test", (locked) =>
        applier(locked, 10).applyOperation({
          type: "flow_to_scope",
          from: { kind: "collection", name: "prices" },
          into: { collection: "archive" },
          scope: () => "tenant:1",
          toType: () => "price",
          sourceDisposition: "consume",
        }),
      );
      assertEquals(await prices.countDocuments(), 0);
      const [moved] = await db.collection("archive").find({}).toArray();
      assertEquals([moved.cents, moved.edits], [100, 21]);
    });
  },
});

for (const refused of [false, true]) {
  test(`transform: a document written before every attempt is locked, then ${refused ? "left as it was when its transform refuses it" : "transformed"}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const prices = db.collection<Price & { edits: number }>("prices");
      await prices.insertOne({ _id: "p:1", cents: 100, edits: 0 });
      let edits = 0;
      const contended = withWriterBeforeBulkWrite(db, "prices", async () => {
        await prices.updateOne({ _id: "p:1" }, { $inc: { edits: 1 } });
        edits++;
      });
      const migration = migrationDefinition("001", "locked", {
        parent: null,
        schemas: { collections: {} },
        migrate: (b) => b.compile(),
      });
      await createMongodbApplier(contended, migration, {
        strictValidation: false,
      }).applyOperation({
        type: "transform_collection",
        collectionName: "prices",
        schema: {},
        up: (doc) => {
          if (refused && Number(doc.edits) >= 21) throw new Error("refused");
          return { ...doc, seen: true };
        },
        down: (doc) => doc,
      });
      assertEquals(edits, 21);
      assertEquals(await prices.findOne({ _id: "p:1" }), {
        _id: "p:1",
        cents: 100,
        edits,
        ...(!refused && { seen: true }),
      } as never);
    });
  });
}

const SHIFTED: Extract<MigrationRule, { type: "transform_collection" }> = {
  type: "transform_collection",
  collectionName: "rows",
  schema: {},
  up: (doc) => ({ ...doc, pos: Number(doc.pos) - 1 }),
  down: (doc) => doc,
};

for (const busy of [false, true]) {
  test({
    name: `transform: values handed from one document to the next pass a unique index${busy ? ", even when one of them changes meanwhile" : ""}`,
    timeout: 60_000,
    fn: async (t) => {
      await withDatabase(t.name, async (db) => {
        const rows = db.collection<{ _id: number; pos: number; note?: string }>(
          "rows",
        );
        await rows.insertMany(
          Array.from({ length: 1000 }, (_, i) => ({ _id: i, pos: i + 1 })),
        );
        await rows.createIndex({ pos: 1 }, { unique: true });
        const contended = withWriterBeforeBulkWrite(db, "rows", async (n) => {
          if (busy && n === 1) {
            await rows.updateOne({ _id: 100 }, { $set: { note: "kept" } });
          }
        });
        await applier(contended, 1000).applyOperation(SHIFTED);
        assertEquals(
          (await rows.find({}).sort({ _id: 1 }).toArray()).every(
            ({ _id, pos }) => pos === _id,
          ),
          true,
        );
        assertEquals(await rows.countDocuments({ note: "kept" }), busy ? 1 : 0);
      });
    },
  });
}

/** 1,000 rows at pos = _id, moved by `to` as one page whose bulks reach the
 *  server in a random order, with `meanwhile` before the first. */
async function movePositions(
  db: Db,
  to: (pos: number) => number,
  meanwhile: () => Promise<void> = async () => {},
): Promise<number[]> {
  const rows = db.collection<{ _id: number; pos: number }>("rows");
  await rows.deleteMany({});
  await rows.insertMany(
    Array.from({ length: 1000 }, (_, i) => ({ _id: i, pos: i })),
  );
  await rows.createIndex({ pos: 1 }, { unique: true });
  const delayed = withWriterBeforeBulkWrite(db, "rows", async (n) => {
    if (n === 1) await meanwhile();
    await new Promise((resolve) => setTimeout(resolve, Math.random() * 15));
  });
  await applier(delayed, 1000).applyOperation({
    ...SHIFTED,
    up: (doc) => ({ ...doc, pos: to(Number(doc.pos)) }),
  });
  const moved = await rows.find({}).sort({ _id: 1 }).toArray();
  return moved.map(({ pos }) => pos);
}

const CHAIN = new Map([
  [240, 241],
  [241, 300],
  [300, -1],
]);

for (const [name, to] of [
  ["three documents of two bulks", (pos: number) => CHAIN.get(pos) ?? pos],
  ["all the documents of a page", (pos: number) => pos + 1],
] as const) {
  test({
    name: `transform: unique values handed from ${name} to the one before pass, whatever order the server sees them in`,
    timeout: 60_000,
    fn: async (t) => {
      await withDatabase(t.name, async (db) => {
        const expected = Array.from({ length: 1000 }, (_, i) => to(i));
        for (let round = 0; round < 4; round++) {
          assertEquals(await movePositions(db, to), expected);
        }
      });
    },
  });
}

test({
  name: "transform: under the migration lock, documents written one by one do not refuse each other",
  timeout: 60_000,
  fn: async (t) => {
    await withDatabase(t.name, async (db) => {
      const stamps = db.collection<{ _id: number; n: number }>("stamps");
      await stamps.insertMany(
        Array.from({ length: 200 }, (_, i) => ({ _id: i, n: 1 })),
      );
      const client = new MongoClient(TEST_URI, { monitorCommands: true });
      const failures: string[] = [];
      client.on("commandFailed", ({ commandName }) => {
        failures.push(commandName);
      });
      try {
        await withMigrationLock(client.db(db.databaseName), "test", (locked) =>
          applier(locked, 100).applyOperation({
            ...SHIFTED,
            collectionName: "stamps",
            // The server fills an empty timestamp in, but not in a pipeline.
            up: (doc) => ({ ...doc, n: 2, at: new m.Timestamp(0n) }),
          }),
        );
      } finally {
        await client.close();
      }
      assertEquals(await stamps.countDocuments({ n: 2 }), 200);
      assertEquals(failures, []);
    });
  },
});

test("transform: a unique value held by a document that changes meanwhile is waited for, however long the chain", async (t) => {
  await withDatabase(t.name, async (db) => {
    const positions = await movePositions(
      db,
      (pos) => CHAIN.get(pos) ?? pos,
      async () => {
        await db
          .collection<{ _id: number }>("rows")
          .updateOne({ _id: 300 }, { $set: { note: "kept" } });
      },
    );
    assertEquals(
      [positions[240], positions[241], positions[300]],
      [241, 300, -1],
    );
  });
});

for (const [name, to, said] of [
  [
    "documents that exchange unique values",
    new Map([
      [10, 700],
      [400, 10],
      [700, 400],
    ]),
    'each taking the one of the next, and none can be written first: {"_id":{"$numberInt":"10"}}, {"_id":{"$numberInt":"700"}}, {"_id":{"$numberInt":"400"}}.',
  ],
  [
    "two documents that end with the same unique value",
    new Map([
      [10, -5],
      [900, -5],
    ]),
    'Two documents end with the same unique value: {"_id":{"$numberInt":"10"}} and {"_id":{"$numberInt":"900"}}.',
  ],
  [
    "a document that waits for one whose unique value is taken",
    new Map([
      [10, 900],
      [900, 500],
    ]),
    'Two documents end with the same unique value: {"_id":{"$numberInt":"500"}} and {"_id":{"$numberInt":"900"}}.',
  ],
] as const) {
  test(`transform: ${name} are refused, and named`, async (t) => {
    await withDatabase(t.name, async (db) => {
      for (let round = 0; round < 5; round++) {
        const error = await assertRejects(
          () => movePositions(db, (pos) => to.get(pos as never) ?? pos),
          Error,
          "E11000 duplicate key",
        );
        assert(error.message.includes(said), error.message);
      }
    });
  });
}

test("transform: what is stored is compared as the client's options store it", async (t) => {
  await withDatabase(t.name, async (db) => {
    const client = new MongoClient(TEST_URI, {
      ignoreUndefined: true,
      serializeFunctions: true,
    });
    try {
      const notes = db.collection<Doc & { _id: number }>("notes");
      await notes.insertMany([
        { _id: 1, a: null },
        { _id: 2, a: { b: null, c: 1 } },
        { _id: 3 },
      ]);
      await applier(client.db(db.databaseName), 10).applyOperation({
        ...SHIFTED,
        collectionName: "notes",
        up: ({ _id, a }) => {
          if (_id === 1) return { _id, a: undefined };
          if (_id === 2) return { _id, a: { ...(a as Doc), b: undefined } };
          return { _id, a: () => 1 };
        },
      });
      const [first, second, third] = await notes
        .find({})
        .sort({ _id: 1 })
        .toArray();
      assertEquals([first, second], [{ _id: 1 }, { _id: 2, a: { c: 1 } }]);
      assert(third.a instanceof m.Code);
    } finally {
      await client.close();
    }
  });
});

test("transform: a page and a bulk are bounded by their size, not only by their number of documents", async (t) => {
  await withDatabase(t.name, async (db) => {
    const files = db.collection<{ _id: number; n: number; body: string }>(
      "files",
    );
    for (let i = 0; i < 40; i += 10) {
      await files.insertMany(
        Array.from({ length: 10 }, (_, j) => ({
          _id: i + j,
          n: 1,
          body: "x".repeat(1024 * 1024),
        })),
      );
    }
    let read = 0;
    const largest = { page: 0, bulk: 0 };
    const seen = withWriterBefore(
      db,
      "files",
      "bulkWrite",
      async (_calls, operations) => {
        largest.bulk = Math.max(
          largest.bulk,
          m.BSON.calculateObjectSize({ operations }),
        );
        largest.page = Math.max(largest.page, read);
        read = 0;
      },
    );
    await applier(seen, 1000).applyOperation({
      type: "transform_collection",
      collectionName: "files",
      schema: {},
      up: (doc) => {
        read++;
        return { ...doc, n: 2 };
      },
      down: (doc) => doc,
    });
    assertEquals(await files.countDocuments({ n: 2 }), 40);
    assert(largest.page <= 16, `${largest.page} documents in a page`);
    assert(largest.bulk < 16 * 1024 * 1024, `${largest.bulk} bytes in a bulk`);
  });
});
