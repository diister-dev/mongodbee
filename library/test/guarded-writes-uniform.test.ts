/**
 * Guarded writes behave the same across `collection`, `multiCollection` and
 * the scoped views (the scoped side lives in
 * `scoped-multi-collection-guarded-writes.test.ts`): the guard is part of the
 * atomic write, value operators are validated against the schema, and an
 * upsert never mints a document its schema would refuse.
 */
import { test } from "./+harness.ts";
import { assert, assertEquals, assertRejects } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import { collection } from "../src/collection.ts";
import { multiCollection } from "../src/multi-collection.ts";
import { defineModel } from "../src/multi-collection-model.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { removeField } from "../src/sanitizer.ts";
import { increment } from "../src/update-operators.ts";
import * as v from "../src/schema.ts";

const inboxModel = defineModel("inbox", {
  schema: {
    counter: {
      owner: v.string(),
      seenUpTo: v.string(),
      muted: v.boolean(),
    },
    entry: {
      title: v.string(),
      supersededAt: v.nullable(v.date()),
      engagement: v.object({
        readAt: v.nullable(v.date()),
        archivedAt: v.nullable(v.date()),
      }),
    },
  },
});

const fresh = (title: string) => ({
  title,
  supersededAt: null,
  engagement: { readAt: null, archivedAt: null },
});

// -------- multiCollection ------------------------------------------------

test("multiCollection updateWhere: a guarded miss is counted, not thrown", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = await multiCollection(db, "inbox", inboxModel);
    const id = await inbox.insertOne("entry", fresh("a"));

    assertEquals(
      await inbox.updateWhere(
        "entry",
        { _id: id, supersededAt: null },
        { title: "b" },
      ),
      { matched: 1, modified: 1, upsertedId: null },
    );
    await inbox.updateOne("entry", id, { supersededAt: new Date() });
    assertEquals(
      await inbox.updateWhere(
        "entry",
        { _id: id, supersededAt: null },
        { title: "c" },
      ),
      { matched: 0, modified: 0, upsertedId: null },
    );
    assertEquals((await inbox.getById("entry", id)).title, "b");
  });
});

test("multiCollection updateWhere: max moves forward, upsert mints a valid document once", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = await multiCollection(db, "inbox", inboxModel);

    const first = await inbox.updateWhere(
      "counter",
      { owner: "alice" },
      {},
      { max: { seenUpTo: "k" }, upsert: true, setOnInsert: { muted: false } },
    );
    const upsertedId = first.upsertedId;
    assert(
      upsertedId !== null && upsertedId.startsWith("counter:"),
      "the _id is minted like insertOne",
    );

    await inbox.updateWhere(
      "counter",
      { owner: "alice" },
      {},
      {
        max: { seenUpTo: "c" },
        upsert: true,
        setOnInsert: { muted: false },
      },
    );
    await inbox.updateWhere(
      "counter",
      { owner: "alice" },
      { muted: true },
      {
        upsert: true,
        setOnInsert: { seenUpTo: "" },
      },
    );

    const stored = await inbox.getById("counter", upsertedId);
    assertEquals(
      stored.owner,
      "alice",
      "the filter equality is copied into the insert",
    );
    assertEquals(stored.seenUpTo, "k");
    assertEquals(stored.muted, true);
    assertEquals(await inbox.countDocuments("counter", {}), 1);
  });
});

test("multiCollection updateWhere: an upsert its schema would refuse writes nothing", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = await multiCollection(db, "inbox", inboxModel);
    await assertRejects(() =>
      inbox.updateWhere(
        "counter",
        { owner: "bob" },
        { muted: true },
        { upsert: true },
      ),
    );
    assertEquals(await inbox.countDocuments("counter", {}), 0);
  });
});

test("multiCollection updateWhere: every upsert call must be able to create — even when the document exists", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = await multiCollection(db, "inbox", inboxModel);
    await inbox.insertOne("counter", {
      owner: "carol",
      seenUpTo: "",
      muted: false,
    });
    await assertRejects(() =>
      inbox.updateWhere(
        "counter",
        { owner: "carol" },
        { muted: true },
        { upsert: true },
      ),
    );
    assertEquals(
      await inbox.updateWhere("counter", { owner: "carol" }, { muted: true }),
      { matched: 1, modified: 1, upsertedId: null },
      "a write to a document known to exist does not ask for an upsert",
    );
  });
});

test("multiCollection updateWhere: the multi-collection's own fields cannot be written", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = await multiCollection(db, "inbox", inboxModel);
    await assertRejects(
      () =>
        inbox.updateWhere("counter", { owner: "alice" }, {
          _id: "counter:x",
        } as never),
      Error,
      "cannot be written",
    );
  });
});

test("multiCollection updateWhere: removeField() and dotted paths go through the guard", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = await multiCollection(db, "inbox", inboxModel);
    const id = await inbox.insertOne("entry", fresh("a"));
    const at = new Date("2026-01-01T00:00:00Z");

    await inbox.updateWhere("entry", { _id: id }, {
      "engagement.readAt": at,
    } as never);
    const stored = await inbox.getById("entry", id);
    assertEquals(stored.engagement.readAt?.getTime(), at.getTime());
    assertEquals(
      stored.engagement.archivedAt,
      null,
      "a dotted write keeps its siblings",
    );

    const tags = await multiCollection(
      db,
      "tags",
      defineModel("tags", {
        schema: { tag: { name: v.string(), group: v.optional(v.string()) } },
      }),
    );
    const tagId = await tags.insertOne("tag", { name: "a", group: "g" });
    await tags.updateWhere(
      "tag",
      { _id: tagId, group: "g" },
      { group: removeField() },
    );
    assert(!("group" in (await tags.getById("tag", tagId))));
  });
});

test("multiCollection findOneAndUpdate: before, after, null — and one winner per race", async (t) => {
  await withDatabase(t.name, async (db) => {
    const inbox = await multiCollection(db, "inbox", inboxModel);
    const id = await inbox.insertOne("entry", fresh("head"));
    const at = new Date("2026-01-01T00:00:00Z");

    const before = await inbox.findOneAndUpdate(
      "entry",
      { _id: id, supersededAt: null },
      { supersededAt: at },
      {
        returnDocument: "before",
      },
    );
    assertEquals(before?.supersededAt, null);
    assertEquals(
      await inbox.findOneAndUpdate(
        "entry",
        { _id: id, supersededAt: null },
        { title: "x" },
      ),
      null,
    );
    assertEquals(
      (await inbox.findOneAndUpdate("entry", { _id: id }, { title: "y" }))
        ?.title,
      "y",
    );

    await inbox.insertOne("entry", fresh("next"));
    const retire = () =>
      inbox.findOneAndUpdate(
        "entry",
        { title: "next", supersededAt: null },
        { supersededAt: new Date() },
        {
          returnDocument: "before",
        },
      );
    const [a, b] = await Promise.all([retire(), retire()]);
    assertEquals([a, b].filter((won) => won !== null).length, 1);
  });
});

// -------- collection -----------------------------------------------------

const accountFields = {
  owner: v.string(),
  balance: v.pipe(v.number(), v.minValue(0)),
  plan: v.picklist(["free", "pro"]),
  tags: v.optional(v.array(v.string()), () => []),
};

test("collection: a value operator is validated against the schema before the write", async (t) => {
  await withDatabase(t.name, async (db) => {
    const accounts = await collection(db, "accounts", accountFields);
    await accounts.insertOne({ owner: "alice", balance: 10, plan: "free" });

    await assertRejects(() =>
      accounts.updateOne(
        { owner: "alice" },
        { $set: { plan: "gold" as never } },
      ),
    );
    await assertRejects(() =>
      accounts.updateOne({ owner: "alice" }, { $max: { balance: -1 } }),
    );
    await assertRejects(() =>
      accounts.findOneAndUpdate({ owner: "alice" }, { $set: { balance: -5 } }),
    );
    await assertRejects(() =>
      accounts.updateMany(
        { owner: "alice" },
        { $min: { plan: "gold" as never } },
      ),
    );

    const stored = await accounts.findOne({ owner: "alice" });
    assertEquals(stored?.plan, "free");
    assertEquals(stored?.balance, 10);
  });
});

test("collection: an upsert validates the document it would insert and fills its defaults", async (t) => {
  await withDatabase(t.name, async (db) => {
    const accounts = await collection(db, "accounts", accountFields);

    await assertRejects(() =>
      accounts.updateOne(
        { owner: "bob" },
        { $set: { balance: 5 } },
        { upsert: true },
      ),
    );
    assertEquals(
      await accounts.countDocuments({}),
      0,
      "a document missing its plan is never minted",
    );

    await accounts.updateOne(
      { owner: "bob" },
      { $inc: { balance: 5 }, $setOnInsert: { plan: "free" } },
      {
        upsert: true,
      },
    );
    const stored = await accounts.findOne({ owner: "bob" });
    assertEquals(stored?.balance, 5, "$inc stores its delta on insert");
    assertEquals(stored?.plan, "free");
    assertEquals(stored?.tags, [], "the schema default lands on insert");

    await accounts.updateOne(
      { owner: "bob" },
      { $inc: { balance: 2 }, $setOnInsert: { plan: "pro" } },
      {
        upsert: true,
      },
    );
    const again = await accounts.findOne({ owner: "bob" });
    assertEquals(again?.balance, 7);
    assertEquals(
      again?.plan,
      "free",
      "setOnInsert does not touch an existing document",
    );
  });
});

test("upsert: the equalities under a filter's $and land in the inserted document, before the schema's defaults", async (t) => {
  await withDatabase(t.name, async (db) => {
    const job = {
      queue: v.string(),
      state: v.optional(v.string(), "idle"),
      runs: v.number(),
      target: v.object({ kind: v.string(), id: v.string() }),
    };
    const filter = {
      $and: [
        { queue: "mails" },
        { $and: [{ state: "busy" }, { runs: { $lt: 5 } }] },
        { "target.kind": "user" },
        { "target.id": "u1" },
      ],
    };
    const expected = {
      queue: "mails",
      state: "busy",
      runs: 1,
      target: { kind: "user", id: "u1" },
    };
    const jobs = await collection(db, "jobs", job);
    const multi = await multiCollection(db, "multi", { job });

    for (let round = 0; round < 2; round++) {
      await jobs.updateOne(filter, { $inc: { runs: 1 } }, { upsert: true });
      await multi.updateWhere(
        "job",
        filter,
        { runs: increment(1) },
        { upsert: true },
      );
    }

    for (const stored of [
      await jobs.find({}).toArray(),
      await multi.find("job", {}),
    ]) {
      assertEquals(
        stored.map(({ queue, state, runs, target }) => ({
          queue,
          state,
          runs,
          target,
        })),
        [{ ...expected, runs: 2 }],
        "the second upsert finds what the first one inserted",
      );
    }
  });
});

test("upsert: run twice, it leaves one document, wherever its filter holds the equalities and whatever the schema transforms", async (t) => {
  const plain = v.optional(v.string());
  const lowered = v.optional(v.pipe(v.string(), v.toLowerCase()));
  const filters = {
    topLevel: { email: "A@X" },
    nested: { $and: [{ email: "A@X" }] },
    both: { team: "Red", $and: [{ email: "A@X" }] },
    bothReversed: { $and: [{ team: "Red" }], email: "A@X" },
  };
  await withDatabase(t.name, async (db) => {
    for (const [kind, text] of Object.entries({ plain, lowered })) {
      for (const [name, filter] of Object.entries(filters)) {
        const label = `${kind}_${name}`;
        const fields = { email: text, team: text, hits: v.number() };
        const people = await collection(db, `c_${label}`, fields);
        const multi = await multiCollection(db, `m_${label}`, {
          person: fields,
        });
        const scoped = await scopedMultiCollection(db, `s_${label}`, {
          scope: v.string(),
          types: { person: fields },
        });
        const view = scoped.scope("s");
        const upsert = { upsert: true };
        for (let round = 0; round < 2; round++) {
          await people.updateOne(filter, { $inc: { hits: 1 } }, upsert);
          const hit = { hits: increment(1) };
          await multi.updateWhere("person", filter, hit, upsert);
          await view.findOneAndUpdate("person", filter, hit, upsert);
        }
        for (const target of [people, multi, scoped]) {
          const stored = await target.collection
            .find({ hits: { $exists: true } } as never)
            .toArray();
          assertEquals(
            stored.map((doc) => (doc as { hits?: number }).hits),
            [2],
            label,
          );
        }
      }
    }
  });
});

test("upsert: a regex the schema's default does not match is refused before writing, one it matches or the update answers goes through", async (t) => {
  await withDatabase(t.name, async (db) => {
    const job = {
      state: v.optional(v.string(), "idle"),
      tags: v.optional(v.array(v.string()), ["new"]),
      options: v.optional(v.object({ mode: v.string() }), { mode: "slow" }),
      note: v.optional(v.string()),
      runs: v.number(),
    };
    const jobs = await collection(db, "jobs", job);
    const multi = await multiCollection(db, "multi", { job });
    const scoped = await scopedMultiCollection(db, "scoped", {
      scope: v.string(),
      types: { job },
    });
    const surfaces = [
      {
        raw: jobs.collection,
        run: (filter: object, set: object) =>
          jobs.updateOne(
            filter,
            { $inc: { runs: 1 }, $set: { ...set } },
            { upsert: true },
          ),
      },
      {
        raw: multi.collection,
        run: (filter: object, set: object) =>
          multi.updateWhere(
            "job",
            filter,
            { runs: increment(1), ...set },
            { upsert: true },
          ),
      },
      {
        raw: scoped.collection,
        run: (filter: object, set: object) =>
          scoped
            .scope("s")
            .findOneAndUpdate(
              "job",
              filter,
              { runs: increment(1), ...set },
              { upsert: true },
            ),
      },
    ];
    const written = { runs: { $exists: true } } as never;

    for (const { raw, run } of surfaces) {
      for (const [field, filter] of [
        ["state", { state: /^busy/ }],
        ["state", { $and: [{ runs: 1 }, { $and: [{ state: /^busy/ }] }] }],
        ["state", { state: { $regex: "^BUSY", $options: "i" } }],
        ["tags", { tags: /old/ }],
        ["options.mode", { "options.mode": /fast/ }],
      ] as const) {
        await assertRejects(
          () => run(filter, {}),
          Error,
          `Give "${field}" a value in the update`,
        );
      }
      assertEquals(await raw.countDocuments(written), 0);

      for (const [filter, set] of [
        [{ state: /^IDLE/gi }, {}],
        [{ $and: [{ state: { $regex: "^IDLE", $options: "i" } }] }, {}],
        [{ tags: /^new/ }, {}],
        [{ state: /^busy/ }, { state: "busy" }],
        [{ "options.mode": /fast/ }, { options: { mode: "fast" } }],
      ]) {
        await run(filter, set);
        await run(filter, set);
        const stored = await raw.find(written).toArray();
        assertEquals(
          stored.map((doc) => (doc as { runs?: number }).runs),
          [2],
        );
        await raw.deleteMany(written);
      }
      await run({ note: /x/ }, {});
      assertEquals(await raw.countDocuments(written), 1);
    }
  });
});

test("collection: a pipeline update passes as is", async (t) => {
  await withDatabase(t.name, async (db) => {
    const accounts = await collection(db, "accounts", accountFields);
    await accounts.insertOne({ owner: "alice", balance: 10, plan: "free" });

    await accounts.updateOne({ owner: "alice" }, [
      { $set: { balance: { $add: ["$balance", 1] } } },
    ]);
    assertEquals((await accounts.findOne({ owner: "alice" }))?.balance, 11);
  });
});

test("collection and multiCollection: an upsert filter keyed __proto__ never pollutes Object.prototype", async (t) => {
  await withDatabase(t.name, async (db) => {
    const accounts = await collection(db, "accounts", accountFields);
    const inbox = await multiCollection(db, "inbox", inboxModel);
    const fromRequest = () =>
      JSON.parse('{ "owner": "eve", "__proto__.polluted": "yes" }');
    try {
      await accounts.updateOne(
        fromRequest(),
        { $setOnInsert: { balance: 0, plan: "free" } },
        { upsert: true },
      );
      await inbox.updateWhere(
        "counter",
        fromRequest(),
        { seenUpTo: "a", muted: false },
        { upsert: true },
      );
      assertEquals(({} as Record<string, unknown>).polluted, undefined);
      assertEquals((await accounts.findOne({ owner: "eve" }))?.plan, "free");
    } finally {
      delete (Object.prototype as Record<string, unknown>).polluted;
    }
  });
});
