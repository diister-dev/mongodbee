import {
  applyCollectionIndexes,
  applyMultiCollectionIndexes,
  applyScopedMultiCollectionIndexes,
  UniqueIndexBlockedError,
} from "../src/indexes-applier.ts";
import {
  type CompositeIndexDescriptor,
  type IndexMetadata,
  withIndex,
} from "../src/indexes.ts";
import type * as m from "mongodb";
import * as v from "../src/schema.ts";
import { setLogSink } from "../src/utils/logger.ts";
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

async function namesOf(collection: m.Collection): Promise<string[]> {
  const names = (await collection.indexes()).map(({ name }) => `${name}`);
  return names.filter((name) => name !== "_id_" && name !== "_type_1").sort();
}

for (const [family, apply] of Object.entries(FAMILIES)) {
  test(`${family}: a field index and a composite of the same spec share one index`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const beside = await db.createCollection("beside");
      await apply(beside, plain, [UNIQUE_EMAIL]);
      const before = await namesOf(beside);
      await apply(beside, indexed({ unique: true }), [UNIQUE_EMAIL]);
      assertEquals(await namesOf(beside), before);

      const fresh = await db.createCollection("fresh");
      for (let boot = 0; boot < 2; boot++) {
        await apply(fresh, indexed({ unique: true }), [UNIQUE_EMAIL]);
        assertEquals((await uniqueIndexes(fresh)).length, 1);
      }
      await apply(fresh, plain, [UNIQUE_EMAIL]);
      assertEquals((await uniqueIndexes(fresh)).length, 1);
    });
  });
}

test("an index shared by two declarations is rebuilt when the one it is named after changes", async (t) => {
  await withDatabase(t.name, async (db) => {
    const collection = await db.createCollection("users");
    await FAMILIES.collection(collection, plain, [UNIQUE_EMAIL]);
    await FAMILIES.collection(collection, indexed({ unique: true }), [
      { ...UNIQUE_EMAIL, insensitive: true },
    ]);
    assertEquals(await namesOf(collection), ["_idx_email_asc", "email"]);
  });
});

test("the composite of a type with a dash in its name goes with the type, or with its move to scopes", async (t) => {
  await withDatabase(t.name, async (db) => {
    const profile = { "user-profile": v.object(plain) };
    const composites = { "user-profile": [UNIQUE_EMAIL] };
    const removed = await db.createCollection("removed");
    await applyMultiCollectionIndexes(removed, profile, { composites });
    assertEquals(await namesOf(removed), ["user-profile__idx_email_asc"]);
    await applyMultiCollectionIndexes(removed, { admin: v.object(plain) });
    assertEquals(await namesOf(removed), []);

    const scoped = await db.createCollection("scoped");
    await applyMultiCollectionIndexes(scoped, profile, { composites });
    await applyScopedMultiCollectionIndexes(scoped, profile);
    assertEquals(await uniqueIndexes(scoped), []);
  });
});

const ofType = (type: string) => ({
  partialFilterExpression: { _type: { $eq: type } },
});

const HAND_MADE: Record<
  string,
  [m.IndexSpecification, m.CreateIndexesOptions]
> = {
  "a nested path without the _id suffix": [
    { "profile.email": 1 },
    { name: "profile.email" },
  ],
  "a compound key under a field's name": [
    { "profile.email": 1, at: -1 },
    { name: "profile.email", unique: true },
  ],
  "a sparse index under a field's name": [
    { "profile.email": 1 },
    { name: "profile.email", unique: true, sparse: true },
  ],
  "a key inside a record": [
    { "meta.email": 1 },
    { name: "meta.email", unique: true },
  ],
  "a declared name over another key": [{ at: 1 }, { name: "nick" }],
  "a declared key under another name": [{ nick: 1, _id: 1 }, { unique: true }],
};

for (const [name, [key, options]] of Object.entries(HAND_MADE)) {
  test(`a hand-made index is kept: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const collection = await db.createCollection("users");
      const handMade = await collection.createIndex(key, options);
      for (let boot = 0; boot < 2; boot++) {
        await FAMILIES.collection(collection, {
          nick: withIndex(v.string()),
          profile: v.optional(v.object(plain)),
          meta: v.record(v.string(), v.object(plain)),
        });
      }
      const kept = (await collection.indexes()).find(
        (index) => index.name === handMade,
      );
      assertEquals(kept?.key, key);
    });
  });
}

const HAND_MADE_TYPED: Record<
  string,
  [m.IndexSpecification, m.CreateIndexesOptions]
> = {
  "a name that only starts like a dashed type": [
    { email: 1 },
    {
      name: "userprofile_email_custom",
      unique: true,
      ...ofType("user-profile"),
    },
  ],
  "a type's prefix without its filter": [
    { email: 1 },
    { name: "user_email", unique: true },
  ],
  "a type's prefix with another type's filter": [
    { email: 1 },
    { name: "user_email", unique: true, ...ofType("admin") },
  ],
  "a declared key filtered on another type": [
    { email: 1 },
    { name: "mine", unique: true, ...ofType("admin") },
  ],
};

for (const [name, [key, options]] of Object.entries(HAND_MADE_TYPED)) {
  test(`a hand-made index of a multi-collection is kept: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const collection = await db.createCollection("people");
      const handMade = await collection.createIndex(key, options);
      const types = {
        user: v.object(plain),
        "user-profile": v.object(plain),
        admin: v.object(plain),
      };
      const composites = (index: string) => ({
        composites: { user: [{ ...UNIQUE_EMAIL, name: index }] },
      });
      await applyMultiCollectionIndexes(collection, types, composites("one"));
      await applyMultiCollectionIndexes(collection, types, composites("two"));
      assertEquals(
        await namesOf(collection),
        [handMade, "user__idx_two"].sort(),
      );
      await applyScopedMultiCollectionIndexes(collection, types);
      assertEquals((await namesOf(collection)).includes(handMade), true);
    });
  });
}

test("a collation change that is not rebuilt is logged with the index's name", async (t) => {
  await withDatabase(t.name, async (db) => {
    const collection = await db.createCollection("users");
    const boot = async (collation: m.CollationOptions) => {
      const warnings: string[] = [];
      setLogSink((entry) => {
        if (entry.level === "warn") warnings.push(entry.message);
      });
      try {
        await FAMILIES.collection(collection, indexed({ collation }));
      } finally {
        setLogSink(undefined);
      }
      return warnings;
    };
    assertEquals(await boot({ locale: "fr" }), []);
    assertEquals(await boot({ locale: "fr" }), []);
    const [warning, ...others] = await boot({
      locale: "fr",
      numericOrdering: true,
    });
    assertEquals(others, []);
    assertEquals(/"email".*numericOrdering/.test(warning), true);
    const [{ collation }] = (await collection.indexes()).filter(
      ({ name }) => name === "email",
    );
    assertEquals(collation?.numericOrdering, false);
  });
});

for (const [family, apply] of Object.entries(FAMILIES)) {
  test(`${family}: a unique index a hand-made one blocks fails, before anything changes`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const collection = await db.createCollection("users");
      await apply(collection, indexed({ unique: true }));
      const [declared] = await uniqueIndexes(collection);
      await collection.dropIndex(declared);
      await collection.createIndex({ email: 1, at: 1 }, { name: declared });
      const before = await namesOf(collection);

      const failure = await apply(collection, {
        email: withIndex(v.string(), { unique: true }),
        nick: withIndex(v.string()),
      }).then(
        () => undefined,
        (error: unknown) => error,
      );
      assertEquals(failure instanceof UniqueIndexBlockedError, true);
      const { message } = failure as UniqueIndexBlockedError;
      for (const part of ['"users"', `"${declared}"`, '{"email":1,"at":1}']) {
        assertEquals(message.includes(part), true, message);
      }
      assertEquals(await namesOf(collection), before);

      await collection.dropIndex(declared);
      await apply(collection, indexed({ unique: true }));
      assertEquals(await uniqueIndexes(collection), [declared]);
    });
  });
}
