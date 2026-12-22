import * as v from "../src/schema.ts";
import { toMongoValidator } from "../src/validator.ts";
import { assertEquals } from "./+assert.ts";
import { test } from "./+harness.ts";
import { compareAcceptance, type FieldSchema } from "./+mongo-acceptance.ts";
import { withDatabase } from "./+shared.ts";

const Mixed = { Auto: "auto", Zero: 0 } as const;

const Aliased = { Ready: 1, Done: 1 } as const;

const FIELDS: Record<string, FieldSchema> = {
  "a picklist starting with a string": v.picklist(["auto", 0]),
  "a picklist starting with a number": v.picklist([0, "auto"]),
  "an enum of strings and numbers": v.enum(Mixed),
  "a picklist naming a value twice": v.picklist(["auto", "b", "auto"]),
  "an enum with two names for one value": v.enum(Aliased),
};

for (const [name, field] of Object.entries(FIELDS)) {
  test(`MongoDB accepts every option valibot does: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const { stricter, looser } = await compareAcceptance(
        db,
        "values",
        field,
        ["auto", "b", 0, 1, "c", true, null],
      );
      assertEquals({ stricter, looser }, { stricter: [], looser: [] });
    });
  });
}

test("options of one type keep a single bsonType", () => {
  const { a, b } = toMongoValidator(
    v.object({ a: v.picklist(["x", "y"]), b: v.picklist([1, 2]) }),
  ).$jsonSchema.properties;
  assertEquals([a.bsonType, b.bsonType], ["string", "number"]);
});
