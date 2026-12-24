import * as v from "../src/schema.ts";
import { assertEquals } from "./+assert.ts";
import { test } from "./+harness.ts";
import { compareAcceptance, type FieldSchema } from "./+mongo-acceptance.ts";
import { withDatabase } from "./+shared.ts";

const ANYTHING = [1, "a", null, true, { a: 1 }, [1, "a"]];

const FIELDS: Record<string, [FieldSchema, readonly unknown[]]> = {
  "nullable unknown": [v.nullable(v.unknown()), ANYTHING],
  "nullish any": [v.nullish(v.any()), ANYTHING],
  "union with unknown": [v.union([v.string(), v.unknown()]), ANYTHING],
  "intersect of unknowns": [
    v.intersect([v.unknown(), v.unknown()]),
    [1, "a", null],
  ],
  "strict object with an unknown field": [
    v.strictObject({ id: v.string(), payload: v.unknown() }),
    [
      { id: "a", payload: 1 },
      { id: "a", payload: null },
      { id: "a", payload: 1, extra: 1 },
      { id: "a" },
    ],
  ],
  "array of unknown": [v.array(v.unknown()), [[], [1, "a", null], "a"]],
  "non-empty array of any": [
    v.pipe(v.array(v.any()), v.minLength(1)),
    [[], [1, "a"]],
  ],
};

for (const [name, [field, probes]] of Object.entries(FIELDS)) {
  test(`a schema holding unknown() or any() accepts what valibot does: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const { stricter, looser } = await compareAcceptance(
        db,
        "values",
        field,
        probes,
      );
      assertEquals({ stricter, looser }, { stricter: [], looser: [] });
    });
  });
}
