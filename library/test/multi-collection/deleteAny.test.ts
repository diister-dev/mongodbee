import { test } from "../+harness.ts";
import * as v from "../../src/schema.ts";
import { assertEquals, assertRejects } from "../+assert.ts";
import { collection } from "../../src/collection.ts";
import { multiCollection } from "../../src/multi-collection.ts";
import { scopedMultiCollection } from "../../src/scoped-multi-collection.ts";
import { withDatabase } from "../+shared.ts";
import { defineModel } from "../../src/multi-collection-model.ts";

test("deleteAny - basic functionality", async (t) => {
  await withDatabase(t.name, async (db) => {
    const model = defineModel("test", {
      schema: {
        user: { name: v.string(), active: v.boolean() },
        group: { name: v.string(), active: v.boolean() },
      },
    });

    const collection = await multiCollection(db, "test", model);

    // Insert test data
    await collection.insertOne("user", { name: "John", active: false });
    await collection.insertOne("user", { name: "Jane", active: true });
    await collection.insertOne("group", { name: "Admins", active: false });
    await collection.insertOne("group", { name: "Users", active: true });

    // Delete all inactive items regardless of type
    const deletedCount = await collection.deleteAny({ active: false });
    assertEquals(deletedCount, 2);

    // Verify only active items remain
    const remainingUsers = await collection.find("user");
    assertEquals(remainingUsers.length, 1);
    assertEquals(remainingUsers[0].name, "Jane");

    const remainingGroups = await collection.find("group");
    assertEquals(remainingGroups.length, 1);
    assertEquals(remainingGroups[0].name, "Users");
  });
});

test("safeDelete: every kind refuses a filter that says nothing, unless opted out", async (t) => {
  await withDatabase(t.name, async (db) => {
    const types = { user: { name: v.string() }, group: { name: v.string() } };
    const inScopes = { scope: v.string(), types };
    const people = await collection(db, "people", types.user);
    const safe = await multiCollection(db, "test", types);
    const scoped = (await scopedMultiCollection(db, "scoped", inScopes)).scope(
      "a",
    );
    await people.insertOne({ name: "Jane" });
    const jane = await safe.insertOne("user", { name: "Jane" });
    const scopedJane = await scoped.insertOne("user", { name: "Jane" });
    for (const target of [safe, scoped]) {
      await target.insertOne("user", { name: "John" });
      await target.insertOne("group", { name: "Admins" });
    }

    for (const filter of [
      {},
      undefined,
      { tenant: undefined },
      { _id: undefined },
      { $and: [{}] },
      { $or: [{ name: "Jane" }, {}] },
      { $and: [{ $or: [{ tenant: undefined }] }] },
      { tenant: { $exists: undefined } },
      { tenant: { $eq: undefined } },
      { tenant: { $not: { $eq: undefined } } },
      { $comment: "cleanup" },
    ]) {
      const given = filter as never;
      for (const deletion of [
        () => people.deleteMany(given),
        () => safe.deleteAny(given),
        () => safe.deleteMany("user", given),
        ...(filter && Object.keys(filter).length === 0
          ? []
          : [() => scoped.deleteMany("user", given)]),
      ]) {
        await assertRejects(deletion, Error, "Filter is empty");
      }
    }
    assertEquals(await people.countDocuments({}), 1);
    assertEquals(await safe.countDocuments("user"), 2);
    assertEquals(await scoped.countDocuments("user"), 2);

    for (const filter of [
      { $or: [{ name: "Nobody" }, { name: null }] },
      { name: undefined, _type: "nothing" },
      { $nor: [{}] },
      { name: { $exists: false } },
    ]) {
      const given = filter as never;
      assertEquals((await people.deleteMany(given)).deletedCount, 0);
      assertEquals(await safe.deleteMany("user", given), 0);
      assertEquals(await scoped.deleteMany("user", given), 0);
    }
    assertEquals(await safe.deleteMany("user", { _id: jane }), 1);
    assertEquals(await scoped.deleteMany("user", { _id: scopedJane }), 1);

    const safeDelete = false;
    const unsafe = await multiCollection(db, "test", types, { safeDelete });
    assertEquals(await unsafe.deleteMany("user", {}), 1);
    assertEquals(await unsafe.deleteAny({ tenant: undefined } as never), 1);
    const unsafeScopes = await scopedMultiCollection(db, "scoped", {
      ...inScopes,
      safeDelete,
    });
    const nothing = { tenant: undefined } as never;
    assertEquals(await unsafeScopes.scope("a").deleteMany("user", nothing), 1);
  });
});

test("safeDelete: `{}` deletes a whole type of a scope, and nothing else", async (t) => {
  await withDatabase(t.name, async (db) => {
    const scoped = await scopedMultiCollection(db, "scoped", {
      scope: v.string(),
      types: { user: { name: v.string() }, group: { name: v.string() } },
    });
    const [a, b] = [scoped.scope("a"), scoped.scope("b")];
    for (const view of [a, b]) {
      await view.insertOne("user", { name: "Jane" });
      await view.insertOne("group", { name: "Admins" });
    }
    assertEquals(await a.deleteMany("user", {}), 1);
    assertEquals(await a.countDocuments("group"), 1);
    assertEquals(await b.countDocuments("user"), 1);
  });
});

test("deleteAny - by _type field", async (t) => {
  await withDatabase(t.name, async (db) => {
    const model = defineModel("test", {
      schema: {
        user: { name: v.string() },
        group: { name: v.string() },
      },
    });

    const collection = await multiCollection(db, "test", model);

    // Insert test data
    await collection.insertOne("user", { name: "John" });
    await collection.insertOne("user", { name: "Jane" });
    await collection.insertOne("group", { name: "Admins" });

    // Delete all users using _type filter (dangerous operation)
    const deletedCount = await collection.deleteAny({ _type: "user" });
    assertEquals(deletedCount, 2);

    // Verify only groups remain
    const remainingUsers = await collection.find("user");
    assertEquals(remainingUsers.length, 0);

    const remainingGroups = await collection.find("group");
    assertEquals(remainingGroups.length, 1);
  });
});

test("deleteAny - complex filter", async (t) => {
  await withDatabase(t.name, async (db) => {
    const model = defineModel("test", {
      schema: {
        user: { name: v.string(), age: v.number() },
        group: { name: v.string(), memberCount: v.number() },
      },
    });

    const collection = await multiCollection(db, "test", model);

    // Insert test data
    await collection.insertOne("user", { name: "John", age: 25 });
    await collection.insertOne("user", { name: "Jane", age: 30 });
    await collection.insertOne("group", { name: "Small", memberCount: 5 });
    await collection.insertOne("group", { name: "Large", memberCount: 100 });

    // Delete items using $or query (either young users or small groups)
    const deletedCount = await collection.deleteAny({
      $or: [
        { _type: "user", age: { $lt: 30 } },
        { _type: "group", memberCount: { $lt: 10 } },
      ],
    });
    assertEquals(deletedCount, 2);

    // Verify only Jane and Large group remain
    const remainingUsers = await collection.find("user");
    assertEquals(remainingUsers.length, 1);
    assertEquals(remainingUsers[0].name, "Jane");

    const remainingGroups = await collection.find("group");
    assertEquals(remainingGroups.length, 1);
    assertEquals(remainingGroups[0].name, "Large");
  });
});

test("deleteAny - no matches", async (t) => {
  await withDatabase(t.name, async (db) => {
    const model = defineModel("test", {
      schema: {
        user: { name: v.string() },
      },
    });

    const collection = await multiCollection(db, "test", model);

    // Insert test data
    await collection.insertOne("user", { name: "John" });

    // Try to delete non-existent records
    const deletedCount = await collection.deleteAny({ name: "NonExistent" });
    assertEquals(deletedCount, 0);

    // Verify no users were deleted
    const remainingUsers = await collection.find("user");
    assertEquals(remainingUsers.length, 1);
  });
});
