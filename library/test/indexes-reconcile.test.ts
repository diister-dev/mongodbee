import {
  applyCollectionIndexes,
  applyMultiCollectionIndexes,
  applyScopedMultiCollectionIndexes,
} from "../src/indexes-applier.ts";
import {
  type CompositeIndexDescriptor,
  type IndexMetadata,
  withIndex,
} from "../src/indexes.ts";
import type * as m from "mongodb";
import * as v from "../src/schema.ts";
import { assertEquals } from "./+assert.ts";
import { test } from "./+harness.ts";
import { withDatabase } from "./+shared.ts";

type Entries = Record<string, v.GenericSchema>;

type Apply = (
  collection: m.Collection,
  entries: Entries,
  composites?: readonly CompositeIndexDescriptor[],
) => Promise<void>;

const FAMILIES: Record<string, Apply> = {
  collection: (collection, entries, composites) =>
    applyCollectionIndexes(collection, v.object(entries), { composites }),
  multiCollection: (collection, entries, composites = []) =>
    applyMultiCollectionIndexes(
      collection,
      { user: v.object(entries) },
      { composites: { user: composites } },
    ),
  scopedMultiCollection: (collection, entries, composites = []) =>
    applyScopedMultiCollectionIndexes(
      collection,
      { user: v.object(entries) },
      { composites: { user: composites } },
    ),
};

const UNIQUE_EMAIL: CompositeIndexDescriptor = {
  key: { email: 1 },
  unique: true,
};
const plain = { email: v.string() };
const indexed = (metadata: IndexMetadata) => ({
  email: withIndex(v.string(), metadata),
});

async function uniqueIndexes(collection: m.Collection): Promise<string[]> {
  const indexes = await collection.indexes();
  return indexes.filter(({ unique }) => unique).map(({ name }) => `${name}`);
}

for (const [family, apply] of Object.entries(FAMILIES)) {
  test(`${family}: a unique index survives a change of its declaration's name`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const collection = await db.createCollection("users");
      const declarations: [Entries, CompositeIndexDescriptor[]][] = [
        [plain, [UNIQUE_EMAIL]],
        [indexed({ unique: true }), []],
        [plain, [{ ...UNIQUE_EMAIL, name: "one" }]],
        [plain, [{ ...UNIQUE_EMAIL, name: "two" }]],
      ];
      for (const [entries, composites] of declarations) {
        await apply(collection, entries, composites);
        assertEquals((await uniqueIndexes(collection)).length, 1);
      }
    });
  });
}

test("a field index added beside a composite on the same key leaves the composite in place", async (t) => {
  await withDatabase(t.name, async (db) => {
    const collection = await db.createCollection("users");
    const insensitive = { ...UNIQUE_EMAIL, insensitive: true };
    await FAMILIES.collection(collection, plain, [insensitive]);
    await FAMILIES.collection(collection, indexed({ unique: true }), [
      insensitive,
    ]);
    assertEquals((await uniqueIndexes(collection)).sort(), [
      "_idx_email_asc",
      "email",
    ]);
  });
});

for (const collation of [
  { locale: "fr" },
  { locale: "simple" },
  { locale: "fr", strength: 1 },
]) {
  test(`an index is not rebuilt at each boot: collation ${JSON.stringify(collation)}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const collection = await db.createCollection("users");
      const entries = indexed({ unique: true, collation });
      await FAMILIES.collection(collection, entries);
      const dropped: string[] = [];
      await applyCollectionIndexes(
        {
          collectionName: collection.collectionName,
          indexes: (options) => collection.indexes(options),
          createIndexes: (specs) => collection.createIndexes(specs),
          dropIndex: (name) => {
            dropped.push(name);
            return collection.dropIndex(name);
          },
        },
        v.object(entries),
      );
      assertEquals(dropped, []);
    });
  });
}

const PARENTS: Record<string, (item: v.GenericSchema) => v.GenericSchema> = {
  "an object": (item) => item,
  "an optional object": (item) => v.optional(item),
  "a nullable object": (item) => v.nullable(item),
  "an array": (item) => v.array(item),
  "a union branch": (item) => v.union([v.object({ none: v.literal(1) }), item]),
};

for (const [parent, wrap] of Object.entries(PARENTS)) {
  test(`an index no longer declared is dropped under ${parent}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const collection = await db.createCollection("users");
      const contact = (entries: Entries) => ({
        contact: wrap(v.object(entries)),
      });
      await FAMILIES.collection(collection, contact(indexed({ unique: true })));
      assertEquals(await uniqueIndexes(collection), ["contact.email"]);
      await FAMILIES.collection(collection, contact(plain));
      assertEquals(await uniqueIndexes(collection), []);
    });
  });
}

test("the index of a type with a dash in its name is dropped with its declaration", async (t) => {
  await withDatabase(t.name, async (db) => {
    const collection = await db.createCollection("people");
    const declare = (types: Record<string, Entries>) =>
      applyMultiCollectionIndexes(
        collection,
        Object.fromEntries(
          Object.entries(types).map(([type, entries]) => [
            type,
            v.object(entries),
          ]),
        ),
      );
    await declare({ "user-profile": indexed({ unique: true }) });
    assertEquals(await uniqueIndexes(collection), ["userprofile_email"]);
    await declare({ "user-profile": plain });
    assertEquals(await uniqueIndexes(collection), []);

    await declare({ "user-profile": indexed({ unique: true }) });
    await declare({ admin: plain });
    assertEquals(await uniqueIndexes(collection), []);
  });
});

test("two union branches declaring the same index share one", async (t) => {
  await withDatabase(t.name, async (db) => {
    const collection = await db.createCollection("users");
    const branch = (kind: string) =>
      v.object({ kind: v.literal(kind), ...indexed({ unique: true }) });
    await FAMILIES.collection(collection, {
      contact: v.variant("kind", [branch("person"), branch("company")]),
    });
    assertEquals(await uniqueIndexes(collection), ["contact.email"]);
  });
});
