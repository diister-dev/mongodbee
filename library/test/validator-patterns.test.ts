import * as v from "../src/schema.ts";
import { toMongoValidator } from "../src/validator.ts";
import { assertEquals } from "./+assert.ts";
import { test } from "./+harness.ts";
import { compareAcceptance, type FieldSchema } from "./+mongo-acceptance.ts";
import { withDatabase } from "./+shared.ts";

async function expectExact(
  t: { name: string },
  field: FieldSchema,
  probes: readonly string[],
) {
  await withDatabase(t.name, async (db) => {
    const { stricter, looser } = await compareAcceptance(
      db,
      "values",
      field,
      probes,
    );
    assertEquals({ stricter, looser }, { stricter: [], looser: [] });
  });
}

test("two regexes may match at different positions, as valibot tests each on its own", (t) =>
  expectExact(t, v.pipe(v.string(), v.regex(/abc/), v.regex(/def/)), [
    "abc def",
    "def abc",
    "x\nabc def",
    "abc",
    "def",
  ]));

test("anchored regexes keep their anchors once combined", (t) =>
  expectExact(
    t,
    v.pipe(v.string(), v.regex(/^[a-z]/), v.regex(/[0-9]$/), v.regex(/b/)),
    ["ab1", "a1", "b1", "1ab", "ab", "xb2"],
  ));

test("the i flag of uuid is honoured, so an uppercase uuid valibot accepts is stored", (t) =>
  expectExact(t, v.pipe(v.string(), v.uuid()), [
    "0E3F5B8A-7C1D-4E2F-9A3B-5C6D7E8F9A0B",
    "0e3f5b8a-7c1d-4e2f-9a3b-5c6d7e8f9a0b",
    "not a uuid",
  ]));

test("the m and s flags keep their meaning", (t) =>
  expectExact(
    t,
    v.pipe(v.string(), v.regex(/^b/m), v.regex(/a.b/s), v.regex(/B/i)),
    ["a\nb", "ab", "b", "xa\nb"],
  ));

test("a sticky regex is left to valibot rather than translated wrongly", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { stricter } = await compareAcceptance(
      db,
      "values",
      v.pipe(v.string(), v.regex(/abc/y)),
      ["abc", "xabc"],
    );
    assertEquals(stricter, []);
  });
});

const DIALECT: Record<string, [RegExp, readonly string[]]> = {
  "a unicode escape": [/^[a-z\u00e0-\u00ff]+$/, ["été", "É", "a1"]],
  "an accented literal": [/^caf[éè]$/, ["café", "cafè", "cafe"]],
  "a code point escape": [/^[\u{1F600}-\u{1F60E}]+$/u, ["😀😎", "a", "🙏"]],
  "a surrogate pair escape": [/^a\uD83D\uDE00$/, ["a😀", "a", "a😎"]],
  "an escaped backslash before u": [/^\\u0041$/, ["\\u0041", "A"]],
  "any character, line breaks included": [
    // biome-ignore lint/correctness/noEmptyCharacterClassInRegex: the case under test
    /^a[^]+[a-z]$/,
    ["a\nb", "axb", "ab", "a\n1"],
  ],
  "brackets inside a class": [/^[a[^]b\][[\]]$/, ["[b][", "ab]]", "^b]]", "b"]],
  "an empty class matches nothing": [
    // biome-ignore lint/correctness/noEmptyCharacterClassInRegex: the case under test
    /^(?:a|[])$/,
    ["a", "", "b"],
  ],
};

for (const [name, [regex, probes]] of Object.entries(DIALECT)) {
  test(`a JavaScript regex keeps its meaning in PCRE: ${name}`, (t) =>
    expectExact(t, v.pipe(v.string(), v.regex(regex)), probes));
}

const PROPERTIES: Record<string, [FieldSchema, readonly string[]]> = {
  "emoji()": [v.pipe(v.string(), v.emoji()), ["😀", "👨‍👩‍👧", "🇫🇷", "a"]],
  "a binary property": [
    v.pipe(v.string(), v.regex(/^\p{Alphabetic}+$/u)),
    ["été", "1"],
  ],
  "a script": [
    v.pipe(v.string(), v.regex(/^\p{Script=Greek}+$/u)),
    ["αβγ", "abc"],
  ],
  "a category by its long name": [
    v.pipe(v.string(), v.regex(/^\P{Letter}+$/u)),
    ["123", "abc"],
  ],
};

for (const [name, [field, probes]] of Object.entries(PROPERTIES)) {
  test(`a property some servers do not know is left to valibot: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const { stricter } = await compareAcceptance(db, "values", field, probes);
      assertEquals(stricter, []);
    });
    assertEquals(
      toMongoValidator(v.object({ x: field })).$jsonSchema.properties.x.pattern,
      undefined,
    );
  });
}

test("a general category is checked by every server", (t) =>
  expectExact(t, v.pipe(v.string(), v.regex(/^\p{Lu}[\p{L}\P{N}]+$/u)), [
    "Été",
    "été",
    "A1",
  ]));

test("a regex holding half a surrogate pair is left to valibot", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { stricter } = await compareAcceptance(
      db,
      "values",
      v.pipe(v.string(), v.regex(/[\uD83D][\uDE00]/)),
      ["😀"],
    );
    assertEquals(stricter, []);
  });
});

test("a group reference keeps pointing at its own regex when several are combined", (t) =>
  expectExact(
    t,
    v.pipe(v.string(), v.regex(/^(a|b)/), v.regex(/(.)\1/), v.regex(/c$/)),
    ["abbc", "aac", "abc", "cbb", "abb"],
  ));

test("two regexes may name a group alike", (t) =>
  expectExact(
    t,
    v.pipe(
      v.string(),
      v.regex(/^(?<letter>[a-z])/),
      v.regex(/(?<letter>[a-z])$/),
    ),
    ["a1b", "ab", "1b", "a1"],
  ));

test("base64() accepts a whole file, not only a short string", async (t) => {
  await withDatabase(t.name, async (db) => {
    const { stricter, looser } = await compareAcceptance(
      db,
      "files",
      v.pipe(v.string(), v.base64()),
      [
        "Zm9v".repeat(500_000),
        `${"Zm9v".repeat(500_000)}Zg==`,
        "",
        "+/z8",
        "Zg==Zm9v",
        "Z===",
        "é",
      ],
    );
    assertEquals({ stricter, looser }, { stricter: [], looser: [] });
  });
});

const KEYS: Record<string, [RegExp, readonly string[]]> = {
  "an accented class": [/^caf[éè]$/, ["café", "cafè", "cafe"]],
  "a count of any character": [/^.{1,3}$/, ["été", "abc", "abcd"]],
  "a letter property": [/^\p{L}+$/u, ["été", "a", "1"]],
  "any one character": [/^.$/, ["é", "a", "ab"]],
  "a negated class": [/^[^a]$/, ["é", "b", "a"]],
  "a negated shorthand": [/^\W$/, ["é", "-", "a"]],
  "plain letters": [/^[a-z]+$/, ["abc", "été", "1"]],
};

for (const [name, [regex, keys]] of Object.entries(KEYS)) {
  test(`the keys of a record are read as characters: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const { stricter, looser } = await compareAcceptance(
        db,
        "values",
        v.record(v.pipe(v.string(), v.regex(regex)), v.number()),
        keys.map((key) => ({ [key]: 1 })),
      );
      assertEquals({ stricter, looser }, { stricter: [], looser: [] });
    });
  });
}

test("a record key pattern on ASCII letters is written as it always was", () => {
  const { x } = toMongoValidator(
    v.object({ x: v.record(v.pipe(v.string(), v.regex(/^[a-z]+$/)), v.any()) }),
  ).$jsonSchema.properties;
  assertEquals(Object.keys(x.patternProperties), ["^[a-z]+$"]);
});

test("slug() accepts long strings, and exactly the same ones", (t) =>
  expectExact(t, v.pipe(v.string(), v.slug()), [
    "ab-".repeat(20_000) + "a",
    "ab-".repeat(20_000),
    "",
    "a",
    "7",
    "a-b_c",
    "a--b",
    "a-_b",
    "-a",
    "a-",
    "_",
    "A",
    "a b",
    "é",
  ]));

const UNITS: Record<string, [RegExp, readonly string[]]> = {
  "a count of any character": [/^.{2}$/, ["😀", "ab", "a"]],
  "a range of any character": [/^.{2,20}$/, ["😀", "a😀", "a"]],
  "two wildcards side by side": [/^.+.$/, ["😀", "ab", "a"]],
  "two negated classes, an optional letter between": [
    /^[^a]+b?[^a]$/,
    ["😀", "cd", "c"],
  ],
  "a repeated group of one wildcard": [/^(?:\W){2}$/, ["😀", "--", "-"]],
  "a refused single character": [/^(?!.$)/, ["😀", "ab", "a"]],
  "a range up to the last unit": [/^[\u0080-\uffff]+$/, ["😀", "é", "a"]],
};

for (const [name, [regex, probes]] of Object.entries(UNITS)) {
  test(`a regex without u counts UTF-16 units, as valibot does: ${name}`, async (t) => {
    await withDatabase(t.name, async (db) => {
      const value = v.pipe(v.string(), v.regex(regex));
      const asValue = await compareAcceptance(db, "values", value, probes);
      const asKey = await compareAcceptance(
        db,
        "keys",
        v.record(value, v.number()),
        probes.map((key) => ({ [key]: 1 })),
      );
      assertEquals(
        [asValue, asKey],
        [
          { stricter: [], looser: [] },
          { stricter: [], looser: [] },
        ],
      );
    });
  });
}

test("a regex whose wildcards never split a character keeps its pattern", () => {
  for (const regex of [
    /^[^@]+@[^@]+$/,
    /^.+$/,
    /^.{1,40}$/,
    /^[^/.][^/]{0,119}$/,
    /^.*.$/,
    /^\/(?:[^/]+\/)*$/,
    /^(?=.*\d)(?!.*--)\S+$/,
    /^.{2}$/u,
  ]) {
    const { x } = toMongoValidator(
      v.object({ x: v.pipe(v.string(), v.regex(regex)) }),
    ).$jsonSchema.properties;
    assertEquals(x.pattern, regex.source);
  }
});
