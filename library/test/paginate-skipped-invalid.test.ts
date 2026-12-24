import { test } from "./+harness.ts";
import * as v from "../src/schema.ts";
import { assert, assertEquals } from "./+assert.ts";
import { collection } from "../src/collection.ts";
import { multiCollection } from "../src/multi-collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { refId } from "../src/ids.ts";
import { type Db, MongoClient } from "../src/mongodb.ts";
import type { Page } from "../src/page.ts";
import type { StoredDocument } from "../src/stored-document.ts";
import { type LogRecord, setLogSink } from "../src/utils/logger.ts";
import { TEST_URI, withDatabase } from "./+shared.ts";

const SECRET = "PII_SENTINEL_SKIPPED_7f3a";
const SCOPE = "exposition:aaaaaaaaaaaaaaaaaaaaaaaaaa";

async function capture<T>(work: () => Promise<T>) {
  const records: LogRecord[] = [];
  setLogSink((record) => records.push(record));
  try {
    return { result: await work(), records };
  } finally {
    setLogSink(undefined);
  }
}

const kinds: {
  kind: string;
  name: string;
  page: (db: Db) => Promise<Page<{ name: unknown }>>;
}[] = [
  {
    kind: "collection",
    name: "people",
    page: async (db) => {
      const people = await collection(db, "people", { name: v.string() });
      await people.insertOne({ name: "Ada" });
      await people.collection.insertOne({ name: 42, note: SECRET } as never, {
        bypassDocumentValidation: true,
      });
      return people.paginate({});
    },
  },
  {
    kind: "multiCollection",
    name: "catalog",
    page: async (db) => {
      const catalog = await multiCollection(
        db,
        "catalog",
        { person: { name: v.string() } },
        { schemaManagement: "auto" },
      );
      await catalog.insertOne("person", { name: "Ada" });
      await db
        .collection<StoredDocument>("catalog")
        .insertOne(
          { _id: "person:invalid", _type: "person", name: 42, note: SECRET },
          { bypassDocumentValidation: true },
        );
      return catalog.paginate("person", {});
    },
  },
  {
    kind: "scopedMultiCollection",
    name: "+expositions",
    page: async (db) => {
      const scoped = await scopedMultiCollection(db, "+expositions", {
        schemaManagement: "auto",
        scope: refId("exposition"),
        types: { person: { name: v.string() } },
      });
      const view = scoped.scope(SCOPE);
      await view.insertOne("person", { name: "Ada" });
      await db.collection<StoredDocument>("+expositions").insertOne(
        {
          _id: "person:invalid",
          _type: "person",
          _scope: SCOPE,
          name: 42,
          note: SECRET,
        },
        { bypassDocumentValidation: true },
      );
      return view.paginate("person", {});
    },
  },
];

for (const { kind, name, page } of kinds) {
  test(`paginate on ${kind}: an invalid stored document is left out, counted and reported`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const { result, records } = await capture(() => page(db));

      assertEquals(
        result.data.map((row) => row.name),
        ["Ada"],
      );
      assertEquals(result.skippedInvalid, 1);

      const warning = records.find((record) =>
        record.message.includes("fail the schema"),
      );
      assert(warning !== undefined, "a warning reports the skipped document");
      assertEquals(warning.level, "warn");
      assert(
        warning.message.includes(name),
        "the warning names the collection",
      );
      assert(
        !JSON.stringify(records).includes(SECRET),
        "no document value reaches the log",
      );
    });
  });
}

test("peek: invalid rows leave no page short and hide no page, on every surface, both ways", async (t) => {
  await withDatabase(t.name, async (db) => {
    const INVALID = new Set([0, 3, 7, 8, 9, 10, 11, 16, 19]);
    const LIMIT = 3;
    const person = { _id: v.string(), name: v.string(), rank: v.number() };
    const rows = Array.from({ length: 20 }, (_, i) => ({
      _id: `person:${String(i).padStart(2, "0")}`,
      name: INVALID.has(i) ? i : `n${i}`,
      rank: Math.floor(i / 4),
    }));
    const fill = (name: string, own: object) =>
      db.collection(name).insertMany(
        rows.map((row) => ({ ...row, ...own }) as never),
        { bypassDocumentValidation: true },
      );
    const people = await collection(db, "people", person);
    const catalog = await multiCollection(db, "catalog", { person });
    const scoped = await scopedMultiCollection(db, "scoped", {
      schemaManagement: "auto",
      scope: v.string(),
      types: { person },
    });
    await fill("people", {});
    await fill("catalog", { _type: "person" });
    await fill("scoped", { _type: "person", _scope: "a" });
    await scoped
      .scope("b")
      .insertOne("person", { _id: "person:99", name: "bob", rank: 0 });

    type Options = {
      limit: number;
      peek: true;
      sort: Record<string, 1 | -1>;
      afterId?: string;
      beforeId?: string;
    };
    const surfaces: [
      string,
      (options: Options) => Promise<Page<{ _id: string }>>,
    ][] = [
      ["collection", (options) => people.paginate({}, options)],
      ["multi", (options) => catalog.paginate("person", {}, options)],
      [
        "scoped",
        (options) => scoped.scope("a").paginate("person", {}, options),
      ],
    ];
    const valid = rows.filter((_, i) => !INVALID.has(i));
    const sorts: Options["sort"][] = [{ _id: 1 }, { rank: -1, _id: 1 }];
    for (const sort of sorts) {
      const expected = valid
        .toSorted((a, b) => ("rank" in sort ? b.rank - a.rank : 0))
        .map((row) => row._id);
      for (const [label, page] of surfaces) {
        for (const [way, order] of [
          ["afterId", expected],
          ["beforeId", expected.toReversed()],
        ] as const) {
          let anchor = way === "afterId" ? undefined : order[0];
          let seen = anchor === undefined ? 0 : 1;
          for (let hasMore = true; hasMore; ) {
            const current = await page({
              limit: LIMIT,
              peek: true,
              sort,
              ...(anchor === undefined ? {} : { [way]: anchor }),
            });
            const ids = current.data.map((row) => row._id);
            if (way === "beforeId") ids.reverse();
            const at = `${label} ${way} ${JSON.stringify(sort)} @${seen}`;
            assertEquals(ids, order.slice(seen, seen + LIMIT), at);
            seen += ids.length;
            assertEquals(current.hasMore, seen < order.length, at);
            hasMore = current.hasMore === true;
            anchor = ids.at(-1);
          }
          assertEquals(seen, order.length);
        }
      }
    }
  });
});

test("paginate: a page replaces its refused rows in a few longer reads, whatever they hold in the sort field", async () => {
  const client = new MongoClient(TEST_URI, { monitorCommands: true });
  const db = client.db(`@TEST_pgrefused@${crypto.randomUUID().slice(0, 8)}`);
  let finds = 0;
  client.on("commandStarted", ({ commandName }) => {
    if (commandName === "find") finds++;
  });
  try {
    const row = { _id: v.string(), rank: v.number() };
    const scoped = await scopedMultiCollection(db, "scoped", {
      schemaManagement: "auto",
      scope: v.string(),
      types: { row },
    });
    const refused = [[1, 2], /a/, { deep: [1] }];
    await db.collection("scoped").insertMany(
      Array.from({ length: 300 }, (_, i) => ({
        _id: `row:${String(i).padStart(3, "0")}`,
        _type: "row",
        _scope: "a",
        rank: i < 295 ? refused[i % 3] : i,
      })) as never[],
      { bypassDocumentValidation: true },
    );
    for (const sort of ["_id", "rank"]) {
      finds = 0;
      const { result: page } = await capture(() =>
        scoped.scope("a").paginate("row", {}, { limit: 3, peek: true, sort }),
      );
      assertEquals([page.data.length, page.hasMore, finds], [3, true, 3]);
    }
  } finally {
    await db.dropDatabase();
    await client.close();
  }
});

test("paginate: a write between two reads of a page loses no row of the walk and shows none twice", async (t) => {
  await withDatabase(t.name, async (db) => {
    const row = { _id: v.string(), name: v.string(), rank: v.number() };
    const people = await collection(db, "people", row);
    const catalog = await multiCollection(db, "catalog", { row });
    const scoped = await scopedMultiCollection(db, "scoped", {
      schemaManagement: "auto",
      scope: v.string(),
      types: { row },
    });
    type Options = {
      limit: number;
      sort: Record<string, 1 | -1>;
      afterId?: string;
      prepare: (doc: { _id: string }) => Promise<{ _id: string }>;
    };
    const surfaces: [
      string,
      object,
      (options: Options) => Promise<Page<{ _id: string }>>,
    ][] = [
      ["people", {}, (options) => people.paginate({}, options)],
      [
        "catalog",
        { _type: "row" },
        (options) => catalog.paginate("row", {}, options),
      ],
      [
        "scoped",
        { _type: "row", _scope: "a" },
        (options) => scoped.scope("a").paginate("row", {}, options),
      ],
    ];
    // The first read takes 0, 1 (refused) and 2; the write lands before the next.
    const writes: Record<string, object> = {
      "delete a row already shown": { deleteOne: { filter: { _id: "row:0" } } },
      "delete the last row read": { deleteOne: { filter: { _id: "row:2" } } },
      "insert among the rows read": {
        insertOne: { document: { _id: "row:1b", name: "late", rank: 1 } },
      },
    };
    for (const [name, own, page] of surfaces) {
      const stored = db.collection<{ _id: string }>(name);
      for (const [label, write] of Object.entries(writes)) {
        for (const way of [1, -1] as const) {
          await stored.deleteMany({});
          await stored.insertMany(
            Array.from({ length: 9 }, (_, i) => ({
              _id: `row:${i}`,
              name: i === 1 ? i : `n${i}`,
              rank: i < 6 ? 1 : 1 + way,
              ...own,
            })) as never[],
            { bypassDocumentValidation: true },
          );
          const seen: string[] = [];
          for (let more = true; more; ) {
            const { data } = await page({
              limit: 3,
              sort: { rank: way, _id: 1 },
              ...(seen.length > 0 && { afterId: seen.at(-1) }),
              prepare: async (doc) => {
                if (doc._id === "row:2") {
                  const [[kind, given]] = Object.entries(write);
                  const document = { ...given.document, ...own };
                  await stored.bulkWrite([
                    {
                      [kind]: kind === "insertOne" ? { document } : given,
                    } as never,
                  ]);
                }
                return doc;
              },
            });
            seen.push(...data.map((doc) => doc._id));
            more = data.length > 0;
          }
          assertEquals(
            seen,
            [0, 2, 3, 4, 5, 6, 7, 8].map((i) => `row:${i}`),
            `${name}, ${label}, rank ${way}`,
          );
        }
      }
    }
  });
});

test("paginate: a clean page carries no skippedInvalid and logs nothing", async (t) => {
  await withDatabase(t.name, async (db) => {
    const people = await collection(db, "people", { name: v.string() });
    await people.insertOne({ name: "Ada" });
    const { result, records } = await capture(() => people.paginate({}));
    assertEquals("skippedInvalid" in result, false);
    assertEquals(
      records.filter((record) => record.message.includes("fail the schema")),
      [],
    );
  });
});
