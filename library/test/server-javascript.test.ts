import { test } from "./+harness.ts";
import { assert, assertEquals, assertRejects } from "./+assert.ts";
import { TEST_URI, timeSeriesUnsupported, withDatabase } from "./+shared.ts";
import { type Db, MongoClient } from "../src/mongodb.ts";
import * as v from "../src/schema.ts";
import { dbId, refId } from "../src/ids.ts";
import { collection } from "../src/collection.ts";
import { multiCollection } from "../src/multi-collection.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import { timeSeriesCollection } from "../src/time-series-collection.ts";
import { defineTimeSeries } from "../src/time-series.ts";
import { ServerJavaScriptError } from "../src/server-javascript.ts";
import { migrationBuilder } from "../src/migration/builder.ts";
import { AggregationCursor, FindCursor } from "mongodb";

const needs8 = await timeSeriesUnsupported();

const LEAGUE = "league:leagaaaaa01";

const WHERE = { $where: "sleep(100) || true" };
const WHERE_IN_ELEM_MATCH = {
  tags: { $elemMatch: { $or: [{ $where: "true" }] } },
};
const JS_FUNCTION = {
  body: "function () { return true; }",
  args: [],
  lang: "js",
};
const FUNCTION_IN_EXPR = { $expr: { $function: JS_FUNCTION } };
const LOOKUP_STAGE = {
  $lookup: {
    from: "elsewhere",
    as: "joined",
    pipeline: [{ $match: { $where: "true" } }],
  },
};
const FACET_STAGE = { $facet: { page: [{ $match: { $where: "true" } }] } };
const ACCUMULATOR_STAGE = {
  $group: {
    _id: null,
    total: {
      $accumulator: {
        init: "function () { return 0; }",
        accumulate: "function (state) { return state + 1; }",
        accumulateArgs: [],
        merge: "function (a, b) { return a + b; }",
        lang: "js",
      },
    },
  },
};

const personFields = { name: v.string(), tags: v.array(v.string()) };
const ADA = { name: "Ada", tags: ["a"] };

type Sent = string[];

async function withMonitoredDatabase(
  name: string,
  work: (db: Db, sent: Sent) => Promise<void>,
): Promise<void> {
  await withDatabase(name, async (plain) => {
    const client = new MongoClient(TEST_URI, { monitorCommands: true });
    const sent: Sent = [];
    client.on("commandStarted", (event) => sent.push(event.commandName));
    try {
      await work(client.db(plain.databaseName), sent);
    } finally {
      await client.close();
    }
  });
}

type Case = readonly [
  label: string,
  operator: string,
  pathEnd: string,
  call: () => unknown,
];

async function assertRefusedBeforeIO(sent: Sent, cases: readonly Case[]) {
  for (const [label, operator, pathEnd, call] of cases) {
    const before = sent.length;
    const error = await assertRejects(
      async () => {
        await call();
      },
      Error,
      undefined,
      `${label}: expected a refusal`,
    );
    const refusal = error as Error & { operator?: string; path?: string };
    assertEquals(refusal.name, "ServerJavaScriptError", `${label}: ${error}`);
    assertEquals(refusal.operator, operator, label);
    assert(
      refusal.path?.endsWith(pathEnd),
      `${label}: path ${refusal.path} should end with ${pathEnd}`,
    );
    assert(
      refusal.message.includes(operator) && refusal.message.includes(pathEnd),
      `${label}: the message names the operator and the path: ${refusal.message}`,
    );
    assertEquals(
      sent.slice(before),
      [],
      `${label}: nothing reached the server`,
    );
  }
}

test("collection: every filter, update and pipeline entry point refuses $where, $function and $accumulator before any I/O", async (t) => {
  await withMonitoredDatabase(t.name, async (db, sent) => {
    const people = await collection(db, "people", {
      _id: dbId("person"),
      ...personFields,
    });
    const id = await people.insertOne(ADA);

    await assertRefusedBeforeIO(sent, [
      ["find", "$where", "$where", () => people.find(WHERE).toArray()],
      [
        "findOne under $or in $elemMatch",
        "$where",
        "$elemMatch.$or[0].$where",
        () => people.findOne(WHERE_IN_ELEM_MATCH),
      ],
      [
        "findInvalid",
        "$where",
        "$where",
        () => people.findInvalid(WHERE).toArray(),
      ],
      [
        "countDocuments $function in $expr",
        "$function",
        "$expr.$function",
        () => people.countDocuments(FUNCTION_IN_EXPR),
      ],
      ["distinct", "$where", "$where", () => people.distinct("name", WHERE)],
      [
        "paginate filter",
        "$where",
        "$elemMatch.$or[0].$where",
        () => people.paginate(WHERE_IN_ELEM_MATCH),
      ],
      [
        "paginate sortPipeline $lookup.pipeline",
        "$where",
        "$lookup.pipeline[0].$match.$where",
        () => people.paginate({}, { sortPipeline: () => [LOOKUP_STAGE] }),
      ],
      [
        "paginate pipeline $facet",
        "$where",
        "$facet.page[0].$match.$where",
        () => people.paginate({}, { pipeline: () => [FACET_STAGE] }),
      ],
      [
        "aggregate $lookup.pipeline",
        "$where",
        "[0].$lookup.pipeline[0].$match.$where",
        () => people.aggregate([LOOKUP_STAGE]).toArray(),
      ],
      [
        "aggregate $facet",
        "$where",
        "[0].$facet.page[0].$match.$where",
        () => people.aggregate([FACET_STAGE]).toArray(),
      ],
      [
        "aggregate $group $accumulator",
        "$accumulator",
        "[0].$group.total.$accumulator",
        () => people.aggregate([ACCUMULATOR_STAGE]).toArray(),
      ],
      [
        "updateOne filter",
        "$where",
        "$where",
        () => people.updateOne(WHERE, { $set: { name: "x" } }),
      ],
      [
        "updateOne pipeline update",
        "$function",
        "[0].$set.name.$function",
        () =>
          people.updateOne({ _id: id }, [
            { $set: { name: { $function: JS_FUNCTION } } },
          ]),
      ],
      [
        "updateMany filter",
        "$where",
        "$where",
        () => people.updateMany(WHERE, { $set: { name: "x" } }),
      ],
      [
        "replaceOne filter",
        "$where",
        "$where",
        () => people.replaceOne(WHERE, ADA),
      ],
      ["deleteOne filter", "$where", "$where", () => people.deleteOne(WHERE)],
      ["deleteMany filter", "$where", "$where", () => people.deleteMany(WHERE)],
      [
        "findOneAndDelete filter",
        "$where",
        "$where",
        () => people.findOneAndDelete(WHERE),
      ],
      [
        "findOneAndReplace filter",
        "$where",
        "$where",
        () => people.findOneAndReplace(WHERE, ADA),
      ],
      [
        "findOneAndUpdate filter",
        "$where",
        "$where",
        () => people.findOneAndUpdate(WHERE, { $set: { name: "x" } }),
      ],
      [
        "bulkWrite updateOne filter",
        "$where",
        "[0].updateOne.filter.$where",
        () =>
          people.bulkWrite([
            { updateOne: { filter: WHERE, update: { $set: { name: "x" } } } },
          ]),
      ],
      [
        "bulkWrite deleteMany filter",
        "$where",
        "[1].deleteMany.filter.$where",
        () =>
          people.bulkWrite([
            { insertOne: { document: { ...ADA, _id: "person:other" } } },
            { deleteMany: { filter: WHERE } },
          ]),
      ],
      [
        "raw collection find",
        "$where",
        "$where",
        () => people.collection.find(WHERE).toArray(),
      ],
      [
        "raw collection aggregate $facet",
        "$where",
        "$facet.page[0].$match.$where",
        () => people.collection.aggregate([FACET_STAGE]).toArray(),
      ],
    ]);

    assertEquals((await people.getById(id)).name, "Ada");
  });
});

test("multiCollection: every filter and pipeline entry point refuses server-side JavaScript before any I/O", async (t) => {
  await withMonitoredDatabase(t.name, async (db, sent) => {
    const catalog = await multiCollection(db, "catalog", {
      person: personFields,
    });
    await catalog.insertOne("person", ADA);

    await assertRefusedBeforeIO(sent, [
      ["find", "$where", "$where", () => catalog.find("person", WHERE)],
      [
        "findOne under $or in $elemMatch",
        "$where",
        "$elemMatch.$or[0].$where",
        () => catalog.findOne("person", WHERE_IN_ELEM_MATCH),
      ],
      [
        "findProject",
        "$where",
        "$where",
        () => catalog.findProject("person", ["name"], WHERE),
      ],
      ["findAny", "$where", "$where", () => catalog.findAny(WHERE)],
      ["findOneAny", "$where", "$where", () => catalog.findOneAny(WHERE)],
      [
        "distinct",
        "$where",
        "$where",
        () => catalog.distinct("person", "name", WHERE),
      ],
      [
        "countDocuments $function in $expr",
        "$function",
        "$expr.$function",
        () => catalog.countDocuments("person", FUNCTION_IN_EXPR),
      ],
      [
        "paginate filter",
        "$where",
        "$elemMatch.$or[0].$where",
        () => catalog.paginate("person", WHERE_IN_ELEM_MATCH),
      ],
      [
        "paginate sortPipeline $lookup.pipeline",
        "$where",
        "$lookup.pipeline[0].$match.$where",
        () =>
          catalog.paginate(
            "person",
            {},
            { sortPipeline: () => [LOOKUP_STAGE] },
          ),
      ],
      [
        "deleteMany",
        "$where",
        "$where",
        () => catalog.deleteMany("person", WHERE),
      ],
      ["deleteAny", "$where", "$where", () => catalog.deleteAny(WHERE)],
      [
        "updateWhere",
        "$where",
        "$where",
        () => catalog.updateWhere("person", WHERE, { name: "x" }),
      ],
      [
        "findOneAndUpdate",
        "$where",
        "$where",
        () => catalog.findOneAndUpdate("person", WHERE, { name: "x" }),
      ],
      [
        "aggregate match under $or in $elemMatch",
        "$where",
        "$elemMatch.$or[0].$where",
        () =>
          catalog.aggregate((stage) => [
            stage.match("person", WHERE_IN_ELEM_MATCH),
          ]),
      ],
      [
        "aggregate raw $lookup.pipeline",
        "$where",
        "$lookup.pipeline[0].$match.$where",
        () => catalog.aggregate(() => [LOOKUP_STAGE]),
      ],
      [
        "aggregate raw $facet",
        "$where",
        "$facet.page[0].$match.$where",
        () => catalog.aggregate(() => [FACET_STAGE]),
      ],
      [
        "aggregate $group $accumulator",
        "$accumulator",
        "$group.total.$accumulator",
        () => catalog.aggregate(() => [ACCUMULATOR_STAGE]),
      ],
      [
        "raw collection find",
        "$where",
        "$where",
        () => catalog.collection.find(WHERE).toArray(),
      ],
    ]);
  });
});

test("scopedMultiCollection: scoped, multi-scope and unscoped views refuse server-side JavaScript before any I/O", async (t) => {
  await withMonitoredDatabase(t.name, async (db, sent) => {
    const catalog = await scopedMultiCollection(db, "catalog", {
      scope: refId("league"),
      types: { person: personFields },
      allowUnscoped: true,
    });
    const league = catalog.scope(LEAGUE);
    await league.insertOne("person", ADA);

    await assertRefusedBeforeIO(sent, [
      ["find", "$where", "$where", () => league.find("person", WHERE)],
      [
        "findOne under $or in $elemMatch",
        "$where",
        "$elemMatch.$or[0].$where",
        () => league.findOne("person", WHERE_IN_ELEM_MATCH),
      ],
      [
        "findProject",
        "$where",
        "$where",
        () => league.findProject("person", ["name"], WHERE),
      ],
      ["findAny", "$where", "$where", () => league.findAny(WHERE)],
      ["findOneAny", "$where", "$where", () => league.findOneAny(WHERE)],
      [
        "distinct",
        "$where",
        "$where",
        () => league.distinct("person", "name", WHERE),
      ],
      [
        "countDocuments $function in $expr",
        "$function",
        "$expr.$function",
        () => league.countDocuments("person", FUNCTION_IN_EXPR),
      ],
      [
        "paginate filter",
        "$where",
        "$elemMatch.$or[0].$where",
        () => league.paginate("person", WHERE_IN_ELEM_MATCH),
      ],
      [
        "paginate pipeline $facet",
        "$where",
        "$facet.page[0].$match.$where",
        () => league.paginate("person", {}, { pipeline: () => [FACET_STAGE] }),
      ],
      [
        "deleteMany",
        "$where",
        "$where",
        () => league.deleteMany("person", WHERE),
      ],
      [
        "updateWhere",
        "$where",
        "$where",
        () => league.updateWhere("person", WHERE, { name: "x" }),
      ],
      [
        "findOneAndUpdate",
        "$where",
        "$where",
        () => league.findOneAndUpdate("person", WHERE, { name: "x" }),
      ],
      [
        "aggregate raw $lookup.pipeline",
        "$where",
        "$lookup.pipeline[0].$match.$where",
        () => league.aggregate(() => [LOOKUP_STAGE]),
      ],
      [
        "aggregate $group $accumulator",
        "$accumulator",
        "$group.total.$accumulator",
        () => league.aggregate(() => [ACCUMULATOR_STAGE]),
      ],
      [
        "multi-scope find",
        "$where",
        "$where",
        () => catalog.scopes([LEAGUE]).find("person", WHERE),
      ],
      [
        "unscoped find",
        "$where",
        "$where",
        () => catalog.unscoped.find("person", WHERE),
      ],
      [
        "unscoped aggregate $facet",
        "$where",
        "$facet.page[0].$match.$where",
        () => catalog.unscoped.aggregate(() => [FACET_STAGE]),
      ],
      [
        "raw collection countDocuments",
        "$where",
        "$where",
        () => catalog.collection.countDocuments(WHERE),
      ],
    ]);
  });
});

const readings = defineTimeSeries({
  schema: v.object({
    at: v.date(),
    meta: v.object({ sensor: v.string() }),
    value: v.number(),
  }),
  timeField: "at",
  metaField: "meta",
});

test({
  name: "timeSeriesCollection: reads, deletes and pipelines refuse server-side JavaScript before any I/O",
  ignore: needs8,
  fn: async (t) => {
    await withMonitoredDatabase(t.name, async (db, sent) => {
      const series = await timeSeriesCollection(db, "readings", readings, {
        schemaManagement: "auto",
      });
      await assertRefusedBeforeIO(sent, [
        ["find", "$where", "$where", () => series.find(WHERE).toArray()],
        ["findOne", "$where", "$where", () => series.findOne(WHERE)],
        [
          "countDocuments $function in $expr",
          "$function",
          "$expr.$function",
          () => series.countDocuments(FUNCTION_IN_EXPR),
        ],
        [
          "aggregate $facet",
          "$where",
          "$facet.page[0].$match.$where",
          () => series.aggregate([FACET_STAGE]).toArray(),
        ],
        ["deleteMany", "$where", "$where", () => series.deleteMany(WHERE)],
        [
          "withMeta find",
          "$where",
          "$where",
          () => series.withMeta({ sensor: "s" }).find(WHERE).toArray(),
        ],
      ]);
    });
  },
});

test("a string value equal to an operator is data, not a key: it is matched, never refused", async (t) => {
  await withDatabase(t.name, async (db) => {
    const people = await collection(db, "people", {
      _id: dbId("person"),
      ...personFields,
    });
    await people.insertOne({ name: "$where", tags: ["$function"] });

    const found = await people.find({ name: "$where" }).toArray();
    assertEquals(found.length, 1);
    assertEquals(
      await people.countDocuments({
        tags: { $in: ["$accumulator", "$function"] },
      }),
      1,
    );
    assertEquals(
      (
        await people
          .aggregate([{ $match: { name: { $eq: "$where" } } }])
          .toArray()
      ).length,
      1,
    );
  });
});

test("allowServerJavaScript on the definition lets each operator through, on every factory", async (t) => {
  await withDatabase(t.name, async (db) => {
    const people = await collection(
      db,
      "people",
      { _id: dbId("person"), ...personFields },
      { allowServerJavaScript: true },
    );
    await people.insertOne(ADA);
    assertEquals((await people.find(WHERE).toArray()).length, 1);
    assertEquals(await people.countDocuments(FUNCTION_IN_EXPR), 1);
    assertEquals(
      (await people.aggregate([ACCUMULATOR_STAGE]).toArray())[0]?.total,
      1,
    );
    assertEquals((await people.collection.find(WHERE).toArray()).length, 1);

    const catalog = await multiCollection(
      db,
      "catalog",
      { person: personFields },
      { allowServerJavaScript: true },
    );
    await catalog.insertOne("person", ADA);
    assertEquals((await catalog.find("person", WHERE)).length, 1);

    const scoped = await scopedMultiCollection(db, "scoped", {
      scope: refId("league"),
      types: { person: personFields },
      allowServerJavaScript: true,
    });
    await scoped.scope(LEAGUE).insertOne("person", ADA);
    assertEquals(
      await scoped.scope(LEAGUE).countDocuments("person", FUNCTION_IN_EXPR),
      1,
    );
    assertEquals((await scoped.scope(LEAGUE).find("person", WHERE)).length, 1);
  });
});

test("without allowServerJavaScript on the definition, a collection on the same name stays guarded", async (t) => {
  await withDatabase(t.name, async (db) => {
    const open = await collection(
      db,
      "people",
      { _id: dbId("person"), ...personFields },
      { allowServerJavaScript: true },
    );
    const guarded = await collection(db, "people", {
      _id: dbId("person"),
      ...personFields,
    });
    await open.insertOne(ADA);
    assertEquals((await open.find(WHERE).toArray()).length, 1);
    await assertRejects(
      async () => {
        await guarded.find(WHERE).toArray();
      },
      Error,
      "$where",
    );
  });
});

test("a per-call allowServerJavaScript widens nothing: only the definition opts in", async (t) => {
  await withDatabase(t.name, async (db) => {
    const people = await collection(db, "people", {
      _id: dbId("person"),
      ...personFields,
    });
    const perCall = { allowServerJavaScript: true, limit: 1 };
    await assertRejects(
      async () => {
        await people.find(WHERE, perCall).toArray();
      },
      Error,
      "$where",
    );
  });
});

const JS_PROJECTION = { flag: { $function: JS_FUNCTION } };

test("a $where added through FindCursor.filter is refused before the cursor runs, on every chained query method", async (t) => {
  await withMonitoredDatabase(t.name, async (db, sent) => {
    const people = await collection(db, "people", {
      _id: dbId("person"),
      ...personFields,
    });
    await people.insertOne(ADA);
    const raw = people.collection;

    await assertRefusedBeforeIO(sent, [
      [
        "filter",
        "$where",
        "args[0].$where",
        () => raw.find({}).filter(WHERE).toArray(),
      ],
      [
        "project $function",
        "$function",
        "flag.$function",
        () => raw.find({}).project(JS_PROJECTION).toArray(),
      ],
      ["min", "$where", "$where", () => raw.find({}).min(WHERE).toArray()],
      ["max", "$where", "$where", () => raw.find({}).max(WHERE).toArray()],
      ["hint", "$where", "$where", () => raw.find({}).hint(WHERE).toArray()],
      [
        "addQueryModifier $query",
        "$where",
        "args[1].$where",
        () => raw.find({}).addQueryModifier("$query", WHERE).toArray(),
      ],
      [
        "clone then filter",
        "$where",
        "$where",
        () => raw.find({}).clone().filter(WHERE).toArray(),
      ],
      [
        "map then filter",
        "$where",
        "$where",
        () =>
          raw
            .find({})
            .map((doc) => doc)
            .filter(WHERE)
            .toArray(),
      ],
      [
        "limit then filter",
        "$where",
        "$where",
        () => raw.find({}).limit(1).filter(WHERE).toArray(),
      ],
      [
        "library find then filter",
        "$where",
        "$where",
        () =>
          people.collection
            .find({ name: "Ada" })
            .sort({ name: 1 })
            .filter(WHERE)
            .toArray(),
      ],
    ]);

    const legitimate = raw
      .find({})
      .filter({ name: "Ada" })
      .project({ name: 1 });
    assert(
      legitimate instanceof FindCursor,
      "a guarded cursor is still a FindCursor",
    );
    assertEquals(
      (await legitimate.toArray()).map((doc) => doc.name),
      ["Ada"],
    );
  });
});

test("a $where, $function or $accumulator added through an AggregationCursor stage method is refused before the cursor runs", async (t) => {
  await withMonitoredDatabase(t.name, async (db, sent) => {
    const people = await collection(db, "people", {
      _id: dbId("person"),
      ...personFields,
    });
    await people.insertOne(ADA);
    const raw = people.collection;

    await assertRefusedBeforeIO(sent, [
      [
        "match",
        "$where",
        "args[0].$where",
        () => raw.aggregate([]).match(WHERE).toArray(),
      ],
      [
        "addStage $lookup",
        "$where",
        "$lookup.pipeline[0].$match.$where",
        () => raw.aggregate([]).addStage(LOOKUP_STAGE).toArray(),
      ],
      [
        "group $accumulator",
        "$accumulator",
        "total.$accumulator",
        () => raw.aggregate([]).group(ACCUMULATOR_STAGE.$group).toArray(),
      ],
      [
        "project $function",
        "$function",
        "flag.$function",
        () => raw.aggregate([]).project(JS_PROJECTION).toArray(),
      ],
      [
        "lookup",
        "$where",
        "pipeline[0].$match.$where",
        () => raw.aggregate([]).lookup(LOOKUP_STAGE.$lookup).toArray(),
      ],
      [
        "redact $function",
        "$function",
        "$cond[0].$function",
        () =>
          raw
            .aggregate([])
            .redact({
              $cond: [{ $function: JS_FUNCTION }, "$$KEEP", "$$PRUNE"],
            })
            .toArray(),
      ],
      [
        "clone then match",
        "$where",
        "$where",
        () => raw.aggregate([]).clone().match(WHERE).toArray(),
      ],
      [
        "library aggregate then addStage",
        "$where",
        "$facet.page[0].$match.$where",
        () => people.aggregate([]).addStage(FACET_STAGE).toArray(),
      ],
    ]);

    const legitimate = raw.aggregate([]).match({ name: "Ada" });
    assert(legitimate instanceof AggregationCursor);
    assertEquals((await legitimate.toArray()).length, 1);
  });
});

test("initializeOrderedBulkOp and initializeUnorderedBulkOp refuse server-side JavaScript when each operation is added, before execute", async (t) => {
  await withMonitoredDatabase(t.name, async (db, sent) => {
    const people = await collection(db, "people", {
      _id: dbId("person"),
      ...personFields,
    });
    await people.insertOne(ADA);
    const raw = people.collection;
    const SET_BY_FUNCTION = [{ $set: { flag: { $function: JS_FUNCTION } } }];

    for (const initialize of [
      () => raw.initializeOrderedBulkOp(),
      () => raw.initializeUnorderedBulkOp(),
    ]) {
      await assertRefusedBeforeIO(sent, [
        [
          "find",
          "$where",
          "args[0].$where",
          () =>
            initialize()
              .find(WHERE)
              .update({ $set: { name: "x" } }),
        ],
        [
          "updateOne pipeline",
          "$function",
          "$set.flag.$function",
          () => initialize().find({ name: "Ada" }).updateOne(SET_BY_FUNCTION),
        ],
        [
          "upsert().updateOne",
          "$function",
          "$set.flag.$function",
          () =>
            initialize()
              .find({ name: "Ada" })
              .upsert()
              .updateOne(SET_BY_FUNCTION),
        ],
        [
          "arrayFilters",
          "$where",
          "$where",
          () =>
            initialize()
              .find({ name: "Ada" })
              .arrayFilters([WHERE])
              .update({ $set: { "tags.$[t]": "b" } }),
        ],
        [
          "raw updateOne",
          "$where",
          "operations[0].updateOne.filter.$where",
          () =>
            initialize().raw({
              updateOne: { filter: WHERE, update: { $set: { name: "x" } } },
            }),
        ],
        [
          "after an insert, find",
          "$where",
          "$where",
          () =>
            initialize()
              .insert({ ...ADA })
              .find(WHERE)
              .delete(),
        ],
        [
          "after a find, the bulk stays guarded",
          "$where",
          "$where",
          () =>
            initialize()
              .find({ name: "Ada" })
              .deleteOne()
              .find(WHERE)
              .deleteOne(),
        ],
      ]);
    }

    const bulk = raw.initializeOrderedBulkOp();
    bulk.insert({ name: "Grace", tags: [] });
    bulk.find({ name: "Ada" }).updateOne({ $set: { tags: ["b"] } });
    bulk.find({ name: "Grace" }).replaceOne({ name: "Grace", tags: ["c"] });
    const result = await bulk.execute();
    assertEquals([result.insertedCount, result.modifiedCount], [1, 2]);
  });
});

test("a migration deleteWhere, dedupe or flow filter holding server-side JavaScript is refused when the migration is built", () => {
  const build = () => migrationBuilder({ schemas: {} });
  const cases: ReadonlyArray<readonly [string, string, () => unknown]> = [
    [
      "collection deleteWhere",
      "deleteWhere",
      () => build().collection("users").deleteWhere(WHERE),
    ],
    [
      "collection dedupe",
      "dedupe",
      () =>
        build()
          .collection("users")
          .dedupe({ by: ["name"], where: WHERE }),
    ],
    [
      "multiCollection deleteWhere",
      "deleteWhere",
      () =>
        build().multiCollection("catalog").type("person").deleteWhere(WHERE),
    ],
    [
      "multiCollection dedupe",
      "dedupe",
      () =>
        build()
          .multiCollection("catalog")
          .type("person")
          .dedupe({ by: ["name"], where: WHERE }),
    ],
    [
      "multiModelInstance deleteWhere",
      "deleteWhere",
      () =>
        build()
          .multiModelInstance("shop:main", "shop")
          .type("item")
          .deleteWhere(WHERE),
    ],
    [
      "multiModelInstances deleteWhere",
      "deleteWhere",
      () => build().multiModelInstances("shop").type("item").deleteWhere(WHERE),
    ],
    [
      "scopedMultiCollection deleteWhere",
      "deleteWhere",
      () =>
        build()
          .scopedMultiCollection("+league")
          .type("ticket")
          .deleteWhere(FUNCTION_IN_EXPR),
    ],
    [
      "scopedMultiCollection dedupe",
      "dedupe",
      () =>
        build()
          .scopedMultiCollection("+league")
          .type("ticket")
          .dedupe({ by: ["holder"], where: WHERE }),
    ],
    [
      "flow",
      "flow",
      () =>
        build().flow({
          from: { collection: "users", where: WHERE },
          into: { collection: "archived" },
          map: (doc) => doc,
        }),
    ],
    [
      "flowToScope",
      "flowToScope",
      () =>
        build().flowToScope({
          from: {
            kind: "collection",
            name: "users",
            where: WHERE_IN_ELEM_MATCH,
          },
          into: { collection: "+league" },
          toType: () => "ticket",
          scope: () => LEAGUE,
          map: (doc) => doc,
        }),
    ],
  ];
  for (const [label, method, call] of cases) {
    let refusal: unknown;
    try {
      call();
    } catch (error) {
      refusal = error;
    }
    assert(refusal instanceof ServerJavaScriptError, `${label}: ${refusal}`);
    assertEquals(refusal.method, method, label);
    assert(refusal.path.includes("where"), `${label}: ${refusal.path}`);
  }
});

test("allowServerJavaScript on the definition lets chained cursor methods and bulk builders through", async (t) => {
  await withDatabase(t.name, async (db) => {
    const people = await collection(
      db,
      "people",
      { _id: dbId("person"), ...personFields },
      { allowServerJavaScript: true },
    );
    await people.insertOne(ADA);
    const raw = people.collection;
    assertEquals((await raw.find({}).filter(WHERE).toArray()).length, 1);
    assertEquals(
      (await raw.aggregate([]).match(FUNCTION_IN_EXPR).toArray()).length,
      1,
    );
    assertEquals(
      (await raw.aggregate([]).group(ACCUMULATOR_STAGE.$group).toArray())[0]
        ?.total,
      1,
    );
    const bulk = raw.initializeUnorderedBulkOp();
    bulk.find(WHERE).updateOne({ $set: { tags: ["b"] } });
    assertEquals((await bulk.execute()).modifiedCount, 1);
  });
});
