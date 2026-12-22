import * as v from "../src/schema.ts";
import { toMongoValidator } from "../src/validator.ts";
import { assertEquals } from "./+assert.ts";
import { test } from "./+harness.ts";
import {
  compareAcceptance,
  type FieldSchema,
  type PipeAction,
  piped,
} from "./+mongo-acceptance.ts";
import { withDatabase } from "./+shared.ts";

test("a check before trim describes the input, so the stored trimmed value is not held to it", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { stricter } = await compareAcceptance(
      db,
      "names",
      v.pipe(v.string(), v.minLength(5), v.trim()),
      ["  ab  ", "abcde", "ab"],
    );
    assertEquals(stricter, []);
  });
});

test("a regex before toUpperCase is not applied to the uppercased stored value", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { stricter } = await compareAcceptance(
      db,
      "codes",
      v.pipe(v.string(), v.regex(/^[a-z]+$/), v.toUpperCase()),
      ["abc", "ABC", "a1"],
    );
    assertEquals(stricter, []);
  });
});

test("a bound before a transform is not applied to the transformed number", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { stricter } = await compareAcceptance(
      db,
      "amounts",
      v.pipe(
        v.number(),
        v.minValue(10),
        v.transform((amount) => amount - 5),
      ),
      [9, 10, 12],
    );
    assertEquals(stricter, []);
  });
});

test("checks after the last transformation still reach the validator", () => {
  const x = toMongoValidator(
    v.object({ x: v.pipe(v.string(), v.minLength(9), v.trim(), v.nonEmpty()) }),
  ).$jsonSchema.properties!.x;
  assertEquals(x, {
    minLength: 1,
    bsonType: "string",
    description: "must be a string",
  });
});

test("brand, flavor and readonly leave the value as it is, so checks before them stay", () => {
  const x = toMongoValidator(
    v.object({
      x: v.pipe(
        v.number(),
        v.minValue(1),
        v.brand("Quantity"),
        v.flavor("Count"),
        v.readonly(),
      ),
    }),
  ).$jsonSchema.properties!.x;
  assertEquals(x.minimum, 1);
});

test("a check before a nested pipe that trims is not applied to the trimmed value", async (t) => {
  await withDatabase(t.name, async (db) => {
    const trimmed = v.pipe(v.string(), v.trim());
    const { stricter } = await compareAcceptance(
      db,
      "names",
      v.pipe(v.string(), v.minLength(5), trimmed),
      ["  ab  ", "abcde", "ab"],
    );
    assertEquals(stricter, []);
  });
});

test("a check after a schema that trims still reaches the validator", () => {
  const code = v.pipe(v.string(), v.trim());
  const x = toMongoValidator(v.object({ x: v.pipe(code, v.maxLength(3)) }))
    .$jsonSchema.properties.x;
  assertEquals(x.maxLength, 3);
});

const RETYPED: Record<string, [FieldSchema, readonly unknown[]]> = {
  "a string transformed then checked as a date": [
    v.pipe(
      v.string(),
      v.isoTimestamp(),
      v.transform((iso) => new Date(iso)),
      v.date(),
    ),
    ["2024-01-01T00:00:00.000Z"],
  ],
  "toDate on a string": [
    v.pipe(v.string(), v.toDate()),
    ["2024-01-01T00:00:00.000Z"],
  ],
  "toNumber on a nullable string": [
    v.pipe(v.nullable(v.string()), v.toNumber(), v.minValue(1)),
    ["3"],
  ],
  "an object turned into another one": [
    v.pipe(
      v.object({ first: v.string(), last: v.string() }),
      v.transform(({ first, last }) => ({ full: `${first} ${last}` })),
      v.object({ full: v.string() }),
    ),
    [{ first: "Ada", last: "Lovelace" }],
  ],
  "a nested pipe that changes the type": [
    v.pipe(v.pipe(v.string(), v.toNumber()), v.integer()),
    ["3"],
  ],
};

for (const [name, [field, probes]] of Object.entries(RETYPED)) {
  test(`MongoDB stores the output of a pipe that names its new type: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const { stricter } = await compareAcceptance(db, "values", field, probes);
      assertEquals(stricter, []);
      const wrong = await compareAcceptance(db, "wrong", field, [true]);
      assertEquals(wrong.looser, []);
    });
  });
}

test("a pipe that keeps its type has the validator it always had", () => {
  const { trimmed, slug, roles } = toMongoValidator(
    v.object({
      trimmed: v.pipe(v.string(), v.trim(), v.minLength(1)),
      slug: v.pipe(
        v.string(),
        v.transform((text) => text.replaceAll(" ", "-")),
        v.string(),
        v.maxLength(9),
      ),
      roles: v.pipe(
        v.array(v.string()),
        v.transform((roles) => [...new Set(roles)]),
        v.array(v.string()),
      ),
    }),
  ).$jsonSchema.properties;
  const text = { bsonType: "string", description: "must be a string" };
  assertEquals(trimmed, { minLength: 1, ...text });
  assertEquals(slug, { maxLength: 9, ...text });
  assertEquals(roles, {
    bsonType: "array",
    items: text,
    description: "must be an array",
  });
});

const trimmed = v.pipe(v.string(), v.trim());

for (const [name, nested] of Object.entries({
  optional: v.optional(trimmed),
  "a union": v.union([v.number(), trimmed]),
  lazy: v.lazy(() => trimmed),
})) {
  test(`a check before a pipe that trims under ${name} is not applied to the trimmed value`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const { stricter } = await compareAcceptance(
        db,
        "names",
        piped(v.string(), v.minLength(5), nested as unknown as PipeAction),
        ["  ab  ", "abcde", "ab"],
      );
      assertEquals(stricter, []);
    });
  });
}

test("a pipe that changes the type under an optional stores its output", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { stricter } = await compareAcceptance(
      db,
      "dates",
      piped(
        v.string(),
        v.optional(v.pipe(v.string(), v.toDate())) as unknown as PipeAction,
      ),
      ["2024-01-01T00:00:00.000Z"],
    );
    assertEquals(stricter, []);
  });
});
