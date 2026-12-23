// Verrou — paging by a field that holds SEVERAL BSON types must walk the
// whole set in the server's own $sort order.
//
// Regression it guards: query `$gt`/`$lt` are type-bracketed — they never
// compare across BSON brackets — while `$sort` ranks the brackets (null <
// numbers < strings < objects < binData < objectId < bool < dates <
// timestamps). A cursor anchored on a number therefore never reached the
// strings, dates, … above it: the walk silently ended with most of the set
// unvisited. One schema migration that changed a field's type is enough to
// put two brackets in one collection. The rungs now carry a `$type` branch
// for the brackets ranked past the anchor's (see cursorRungBranches).
//
// Ground truth is MongoDB's own `$sort` on the same data — the type-order
// table is locked against the server, not against our reading of the docs.
//
// Anchors that CANNOT participate in a query-operator ladder (arrays: query
// operators match per element while $sort ranks by min/max element; regexes:
// an equality pin would be a pattern match) fail LOUD instead of silently
// corrupting every following page.

import { test } from "./+harness.ts";
import { assertEquals, assertRejects } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import { collection } from "../src/collection.ts";
import { multiCollection } from "../src/multi-collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import * as v from "../src/schema.ts";
import { dbId } from "../src/ids.ts";
import { Binary, Decimal128, Long, ObjectId, Timestamp } from "mongodb";

const ThingSchema = {
  _id: dbId("thing"),
  label: v.string(),
  val: v.optional(v.unknown()),
};

/** One value per BSON bracket, duplicates included — the boundary zoo. */
const VALUES: unknown[] = [
  undefined, // missing
  undefined,
  null,
  null,
  NaN, // $sort ranks it below every number; range operators never match it
  NaN,
  Decimal128.fromString("NaN"),
  1,
  2.5,
  2.5, // duplicate number (tie-break inside a bracket)
  Decimal128.fromString("2.50"),
  Long.fromNumber(3),
  "alpha",
  "beta",
  "alpha", // duplicate string
  { x: 1 },
  { x: 2 },
  new Binary(new Uint8Array([1, 2, 3])),
  new ObjectId("65f000000000000000000001"),
  new ObjectId("65f000000000000000000002"),
  false,
  true,
  new Date(Date.UTC(2026, 0, 1)),
  new Date(Date.UTC(2026, 0, 2)),
  new Date(Date.UTC(2026, 0, 1)), // duplicate date
  Timestamp.fromBits(1, 1),
];

async function seed(db: Parameters<Parameters<typeof withDatabase>[1]>[0]) {
  const things = await collection(db, "things", ThingSchema);
  for (let i = 0; i < VALUES.length; i++) {
    await things.insertOne({
      label: `t-${i}`,
      ...(VALUES[i] === undefined ? {} : { val: VALUES[i] }),
    } as never);
  }
  return things;
}

async function groundTruth(db: any, dir: 1 | -1): Promise<string[]> {
  const rows = await db
    .collection("things")
    .aggregate([{ $sort: { val: dir, _id: dir } }])
    .toArray();
  return (rows as { _id: string }[]).map((r) => String(r._id));
}

test("paginate: a mixed-type sort field walks the whole set in $sort order", async (t) => {
  await withDatabase(t.name, async (db) => {
    const things = await seed(db);

    for (const dir of [1, -1] as const) {
      const truth = await groundTruth(db, dir);
      for (const limit of [1, 3]) {
        const walked: string[] = [];
        let afterId: string | undefined = undefined;
        for (let guard = 0; guard < 60; guard++) {
          const page: any = await things.paginate(
            {},
            {
              sort: { val: dir },
              limit,
              skipTotal: true,
              afterId,
            },
          );
          if (page.data.length === 0) break;
          for (const d of page.data) walked.push(String(d._id));
          afterId = String(page.data[page.data.length - 1]._id);
        }
        assertEquals(
          walked.length,
          truth.length,
          `dir ${dir} limit ${limit}: visited ${walked.length} of ` +
            `${truth.length} — the cursor dead-ended at a type boundary`,
        );
        assertEquals(
          walked,
          truth,
          `dir ${dir} limit ${limit}: walk order diverged from $sort`,
        );
      }
    }
  });
});

test("paginate: a sort path the schema shows to cross an array is refused from page 1, on every surface", async (t) => {
  await withDatabase(t.name, async (db) => {
    const price = v.object({ price: v.number() });
    const order = {
      lines: v.optional(v.array(price)),
      nested: v.nullable(v.object({ parts: v.array(price) })),
      either: v.union([price, v.array(price)]),
      total: price,
    };
    const orders = await collection(db, "orders", order);
    const multi = await multiCollection(db, "multi", { order });
    const scoped = await scopedMultiCollection(db, "scoped", {
      scope: v.string(),
      types: { order },
    });
    const surfaces = {
      collection: (options: object) => orders.paginate({}, options),
      multi: (options: object) => multi.paginate("order", {}, options),
      scoped: (options: object) =>
        scoped.scope("s").paginate("order", {}, options),
    };
    const joined = {
      $lookup: { from: "x", localField: "a", foreignField: "b", as: "who" },
    };
    for (const [surface, page] of Object.entries(surfaces)) {
      for (const [field, array] of [
        ["lines.price", "lines"],
        ["lines.0.price", "lines"],
        ["nested.parts.price", "nested.parts"],
      ]) {
        for (const options of [{}, { sortPipeline: () => [joined] }]) {
          await assertRejects(
            () => page({ sort: { [field]: -1 }, ...options }),
            Error,
            `"${array}" is an ARRAY in the schema`,
          );
        }
      }
      for (const options of [
        { sort: { "total.price": 1 } },
        { sort: { "either.price": 1 } },
        {
          sort: { "lines.price": 1 },
          sortPipeline: () => [{ $unwind: "$lines" }],
        },
        {
          sort: { "lines.price": 1 },
          sortPipeline: () => [{ $set: { lines: { $first: "$lines" } } }],
        },
      ]) {
        assertEquals((await page(options)).data, [], surface);
      }
    }
  });
});

test("paginate: a sort path that crosses an array only the data shows fails loud from page 2, instead of serving page 1 forever", async (t) => {
  await withDatabase(t.name, async (db) => {
    const orders = await collection(db, "orders", {
      _id: dbId("order"),
      buyer: v.string(),
      lines: v.unknown(),
    });
    for (let i = 0; i < 4; i++) {
      await orders.insertOne({
        buyer: `b${i}`,
        lines: Array.from({ length: 1 + (i % 2) }, () => ({ price: i })),
      });
    }
    const buyers = db.collection<{ _id: string; rank: number }>("buyers");
    await buyers.insertMany(
      [0, 1, 2, 3].map((rank) => ({ _id: `b${rank}`, rank })),
    );
    const secondPage = async (options: Record<string, unknown>) => {
      const first = await orders.paginate({}, { limit: 2, ...options });
      const second = await orders.paginate(
        {},
        { limit: 2, ...options, afterId: first.data[1]._id },
      );
      return second.data.map(({ buyer }) => buyer);
    };
    const joined = [
      {
        $lookup: {
          from: "buyers",
          localField: "buyer",
          foreignField: "_id",
          as: "who",
        },
      },
    ];

    for (const field of ["lines.price", "lines.0.price"]) {
      for (const direction of [1, -1]) {
        await assertRejects(
          () => secondPage({ sort: { [field]: direction } }),
          Error,
          '"lines" is an ARRAY in the anchor document',
        );
      }
    }
    await assertRejects(
      () => secondPage({ sort: { "who.rank": 1 }, sortPipeline: () => joined }),
      Error,
      '"who" is an ARRAY',
    );
    assertEquals(
      await secondPage({
        sort: { "who.rank": 1 },
        sortPipeline: () => [...joined, { $unwind: "$who" }],
      }),
      ["b2", "b3"],
    );
  });
});

test("paginate: an array or regex anchor fails loud, not silently wrong", async (t) => {
  await withDatabase(t.name, async (db) => {
    const things = await collection(db, "things", ThingSchema);
    const arrayId = (await things.insertOne({
      label: "arr",
      val: [1, 2],
    } as never)) as string;
    const regexId = (await things.insertOne({
      label: "rx",
      val: /abc/,
    } as never)) as string;

    await assertRejects(
      () => things.paginate({}, { sort: { val: 1 }, afterId: arrayId } as any),
      Error,
      "ARRAY",
    );
    await assertRejects(
      () => things.paginate({}, { sort: { val: 1 }, afterId: regexId } as any),
      Error,
      "REGEX",
    );
  });
});
