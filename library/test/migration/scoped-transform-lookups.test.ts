/**
 * A scoped transform declaring `lookups` receives, per document, the document
 * of another physical collection its key names, and a lookup can follow the
 * previous one: a player names its booking, the booking names its voucher
 * by code. A key that matches nothing yields `undefined` instead of failing,
 * so a repair over data whose references are gone leaves those documents as
 * they are. Verified on both appliers, across batches.
 */
import { test } from "../+harness.ts";
import { assertEquals, assertRejects, assertThrows } from "../+assert.ts";
import { withDatabase } from "../+shared.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { migrationBuilder } from "../../src/migration/builder.ts";
import { createMemoryApplier } from "../../src/migration/appliers/memory.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { createEmptyDatabaseState } from "../../src/migration/types.ts";
import type {
  TransformLookup,
  TransformScope,
} from "../../src/migration/types.ts";
import { refId } from "../../src/ids.ts";
import * as v from "../../src/schema.ts";

const LEAGUE = "league:leagaaaaa01";

const SCHEMAS = {
  collections: {
    bookings: { voucherCode: v.optional(v.string()) },
    vouchers: { code: v.string(), ownerId: v.string() },
  },
  scopedMultiCollections: {
    league: {
      scope: refId("league"),
      types: {
        player: {
          bookingId: v.optional(v.string()),
          voucherOwner: v.optional(v.string()),
        },
      },
    },
  },
};

const BOOKINGS = [
  { _id: "booking:s1", voucherCode: "CODE-A" },
  { _id: "booking:s2", voucherCode: "CODE-B" },
  { _id: "booking:s3" },
  { _id: "booking:s4", voucherCode: "CODE-GONE" },
];

const VOUCHERS = [
  { _id: "voucher:l1", code: "CODE-A", ownerId: "club:1" },
  { _id: "voucher:l2", code: "CODE-B", ownerId: "club:2" },
];

const PLAYERS = [
  { bookingId: "booking:s1" },
  { bookingId: "booking:s2" },
  { bookingId: "booking:s3" },
  { bookingId: "booking:s4" },
  { bookingId: "booking:expired" },
  {},
];

const EXPECTED_OWNERS = [
  ["-", null],
  ["booking:expired", null],
  ["booking:s1", "club:1"],
  ["booking:s2", "club:2"],
  ["booking:s3", null],
  ["booking:s4", null],
];

const LOOKUPS: readonly TransformLookup[] = [
  {
    as: "booking",
    collection: "bookings",
    key: (doc) =>
      typeof doc.bookingId === "string" ? doc.bookingId : undefined,
  },
  {
    as: "voucher",
    collection: "vouchers",
    field: "code",
    key: (_doc, found) => {
      const code = found.booking?.voucherCode;
      return typeof code === "string" ? code : undefined;
    },
  },
];

function withVoucherOwner(doc: Record<string, unknown>, scope: TransformScope) {
  const owner = scope.found.voucher?.ownerId;
  return typeof owner === "string" ? { ...doc, voucherOwner: owner } : doc;
}

function migrationV1() {
  return migrationDefinition("001", "create", {
    parent: null,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .createCollection("bookings")
        .end()
        .createCollection("vouchers")
        .end()
        .createScopedMultiCollection("league")
        .type("player")
        .seed(LEAGUE, PLAYERS)
        .end()
        .end()
        .compile(),
  });
}

function migrationV2(parent: ReturnType<typeof migrationDefinition>) {
  return migrationDefinition("002", "player-voucher-owner", {
    parent,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .scopedMultiCollection("league")
        .type("player")
        .transform({
          lookups: LOOKUPS,
          up: withVoucherOwner,
          down: ({ voucherOwner: _drop, ...doc }) => doc,
        })
        .end()
        .end()
        .compile(),
  });
}

function ownersByBooking(docs: readonly Record<string, unknown>[]) {
  return docs
    .filter((d) => d._type === "player")
    .map((d) => [String(d.bookingId ?? "-"), d.voucherOwner ?? null])
    .sort((a, b) => String(a[0]).localeCompare(String(b[0])));
}

test("memory: a lookup follows the previous one, and a missing reference leaves the document as it is", async () => {
  const state = createEmptyDatabaseState();
  const m1 = migrationV1();
  const m2 = migrationV2(m1);
  await createMemoryApplier(m1).applyMigration(
    state,
    m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
    "up",
  );
  state.collections.bookings.content.push(...BOOKINGS);
  state.collections.vouchers.content.push(...VOUCHERS);

  const ops2 = m2.migrate(
    migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
  ).operations;
  await createMemoryApplier(m2).applyMigration(state, ops2, "up");
  assertEquals(
    ownersByBooking(state.scopedMultiCollections.league.content),
    EXPECTED_OWNERS,
  );

  await createMemoryApplier(m2).applyMigration(state, ops2, "down");
  assertEquals(
    ownersByBooking(state.scopedMultiCollections.league.content),
    EXPECTED_OWNERS.map(([booking]) => [booking, null]),
  );
});

test("mongodb: a lookup follows the previous one across batches, and a missing reference leaves the document as it is", async () => {
  await withDatabase("scoped-transform-lookups", async (db) => {
    const m1 = migrationV1();
    const m2 = migrationV2(m1);
    await createMongodbApplier(db, m1, {
      currentMigrationId: m1.id,
    }).applyMigration(
      m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
      "up",
    );
    await db.collection("bookings").insertMany(BOOKINGS as never);
    await db.collection("vouchers").insertMany(VOUCHERS as never);

    const ops2 = m2.migrate(
      migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
    ).operations;
    await createMongodbApplier(db, m2, {
      currentMigrationId: m2.id,
      batchSize: 2,
    }).applyMigration(ops2, "up");

    const docs = (await db
      .collection("league")
      .find({} as never)
      .toArray()) as Record<string, unknown>[];
    assertEquals(ownersByBooking(docs), EXPECTED_OWNERS);
  });
});

test("a transform without lookups gets an empty found", async () => {
  const state = createEmptyDatabaseState();
  const m1 = migrationV1();
  await createMemoryApplier(m1).applyMigration(
    state,
    m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
    "up",
  );
  const m2 = migrationDefinition("002", "no-lookups", {
    parent: m1,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .scopedMultiCollection("league")
        .type("player")
        .transform({
          up: (doc, scope) => ({
            ...doc,
            foundKeys: Object.keys(scope.found),
          }),
          down: (doc) => doc,
        })
        .end()
        .end()
        .compile(),
  });
  await createMemoryApplier(m2).applyMigration(
    state,
    m2.migrate(migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }))
      .operations,
    "up",
  );
  for (const doc of state.scopedMultiCollections.league.content) {
    assertEquals(doc.foundKeys, []);
  }
});

function migrationWithLookups(
  parent: ReturnType<typeof migrationDefinition>,
  lookups: readonly TransformLookup[],
) {
  return migrationDefinition("002", "lookups", {
    parent,
    schemas: SCHEMAS,
    migrate: (b) =>
      b
        .scopedMultiCollection("league")
        .type("player")
        .transform({ lookups, up: withVoucherOwner, down: (doc) => doc })
        .end()
        .end()
        .compile(),
  });
}

test("two lookups under one name are refused when the migration is built", () => {
  const m2 = migrationWithLookups(migrationV1(), [
    LOOKUPS[0],
    { ...LOOKUPS[1], as: "booking" },
  ]);
  assertThrows(
    () =>
      m2.migrate(
        migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
      ),
    Error,
    'two lookups are named "booking"',
  );
});

test("a key that throws names its lookup and the document it was computing", async () => {
  const state = createEmptyDatabaseState();
  const m1 = migrationV1();
  await createMemoryApplier(m1).applyMigration(
    state,
    m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
    "up",
  );
  const m2 = migrationWithLookups(m1, [
    {
      as: "booking",
      collection: "bookings",
      key: () => {
        throw new Error("no booking field");
      },
    },
  ]);
  const ops2 = m2.migrate(
    migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
  ).operations;
  const error = await assertRejects(
    async () => {
      await createMemoryApplier(m2).applyMigration(state, ops2, "up");
    },
    Error,
    'lookup "booking" could not compute a key for document',
  );
  assertEquals(error.message.endsWith("no booking field"), true);
});

test("a lookup into the collection the transform rewrites is refused when the migration is built", () => {
  const m2 = migrationWithLookups(migrationV1(), [
    { as: "other", collection: "league", key: () => undefined },
  ]);
  assertThrows(
    () =>
      m2.migrate(
        migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }),
      ),
    Error,
    'lookup "other" reads "league"',
  );
});

test("mongodb, not strict: a document whose key fails is skipped, the others are still rewritten", async () => {
  await withDatabase("scoped-transform-lookups-lenient", async (db) => {
    const m1 = migrationV1();
    await createMongodbApplier(db, m1, {
      currentMigrationId: m1.id,
    }).applyMigration(
      m1.migrate(migrationBuilder({ schemas: SCHEMAS })).operations,
      "up",
    );
    await db.collection("bookings").insertMany(BOOKINGS as never);
    await db.collection("vouchers").insertMany(VOUCHERS as never);
    const m2 = migrationWithLookups(m1, [
      {
        as: "booking",
        collection: "bookings",
        key: (doc) => {
          if (doc.bookingId === "booking:s2") return { not: "a key" } as never;
          return typeof doc.bookingId === "string" ? doc.bookingId : undefined;
        },
      },
      LOOKUPS[1],
    ]);
    await createMongodbApplier(db, m2, {
      currentMigrationId: m2.id,
      strictValidation: false,
    }).applyMigration(
      m2.migrate(migrationBuilder({ schemas: SCHEMAS, parentSchemas: SCHEMAS }))
        .operations,
      "up",
    );
    const docs = (await db
      .collection("league")
      .find({} as never)
      .toArray()) as Record<string, unknown>[];
    const owners = Object.fromEntries(ownersByBooking(docs));
    assertEquals(owners["booking:s1"], "club:1");
    assertEquals(owners["booking:s2"], null);
  });
});
