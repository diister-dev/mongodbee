/**
 * Random schemas and values, compared between valibot and the server: a value
 * valibot accepts must match the generated `$jsonSchema`. A failure prints the
 * smallest schema found; `MONGODBEE_DIFFERENTIAL_SEED` and `_SCHEMAS` replay a
 * seed or widen the search.
 */
import process from "node:process";
import type { Db } from "../src/mongodb.ts";
import { sanitizeForMongoDB } from "../src/sanitizer.ts";
import * as v from "../src/schema.ts";
import { toMongoValidator } from "../src/validator.ts";
import { assertEquals } from "./+assert.ts";
import { test } from "./+harness.ts";
import {
  type FieldSchema,
  type PipeAction,
  piped,
} from "./+mongo-acceptance.ts";
import { withDatabase } from "./+shared.ts";

const SEED = Number(process.env.MONGODBEE_DIFFERENTIAL_SEED ?? 20261222);
const SCHEMAS = Number(process.env.MONGODBEE_DIFFERENTIAL_SCHEMAS ?? 250);
const VALUES_PER_SCHEMA = 24;
const MAX_DEPTH = 3;

type Random = () => number;

function mulberry32(seed: number): Random {
  let state = seed;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const pick = <T>(random: Random, items: readonly T[]): T =>
  items[Math.floor(random() * items.length)];

const some = <T>(random: Random, max: number, make: () => T): T[] =>
  Array.from({ length: Math.floor(random() * (max + 1)) }, make);

type BuildObject = (entries: Record<string, FieldSchema>) => FieldSchema;

/** A schema with what it takes to print it, feed it and shrink it. */
interface Node {
  label: string;
  schema: FieldSchema;
  value: (random: Random) => unknown;
  smaller: () => Node[];
}

interface Action {
  label: string;
  action: PipeAction;
}

const STRINGS = [
  ..."|a|ab|abc|abcd|abcde|ABC|  ab  | a|a1|1|été|É|a\nb|a\n|😀|a😀|😀😀|a😀b|\u00a0|a-b".split(
    "|",
  ),
  "0E3F5B8A-7C1D-4E2F-9A3B-5C6D7E8F9A0B",
  "Zm9v",
  "2024-01-01",
];
const NUMBERS = [
  0,
  -0,
  1,
  -1,
  2,
  3,
  4.5,
  5,
  5.5,
  10,
  1e300,
  -1e300,
  5e-324,
  2 ** 53,
  2 ** 63,
  Number.POSITIVE_INFINITY,
  Number.NEGATIVE_INFINITY,
  Number.NaN,
];
const ANYTHING = [...STRINGS, ...NUMBERS, null, undefined, true, new Date(0)];

const STRING_ACTIONS: readonly Action[] = [
  ...[0, 1, 2, 3].flatMap((n) => [
    { label: `minLength(${n})`, action: v.minLength(n) },
    { label: `maxLength(${n + 1})`, action: v.maxLength(n + 1) },
    { label: `length(${n})`, action: v.length(n) },
  ]),
  { label: "nonEmpty()", action: v.nonEmpty() },
  { label: "trim()", action: v.trim() },
  { label: "toUpperCase()", action: v.toUpperCase() },
  { label: "uuid()", action: v.uuid() },
  { label: "base64()", action: v.base64() },
  { label: "isoDate()", action: v.isoDate() },
  { label: "emoji()", action: v.emoji() },
  { label: 'minValue("b")', action: v.minValue("b") },
  { label: "pipe(string(), trim())", action: v.pipe(v.string(), v.trim()) },
  ...[
    /^[a-z]+$/,
    /b/,
    /^a/i,
    /[éè]/,
    /(.)\1/,
    /^a\u0062$/,
    /^(a|b)/,
    /b$/m,
  ].map((regex) => ({ label: `regex(${regex})`, action: v.regex(regex) })),
] as readonly Action[];

const CHARACTERS = ["a", "b", "1", "-", " ", "\n", "é", "😀", "\uffee"];
const REGEX_ATOMS = [
  "a",
  "b",
  "-",
  ".",
  "\\w",
  "\\W",
  "\\S",
  "\\D",
  "[^a]",
  "[^-]",
  "[ab]",
  "[\\u0080-\\uffff]",
  "(?:.a?)",
  "(?:b|.)",
  "(?:[^a]b)",
  "(?!.a)",
  "(?!a)",
  "(?=.b?)",
  "(.)",
  "😀",
];
const QUANTIFIERS = ["", "", "", "+", "*", "?", "{2}", "{1,3}", "{2,}", "+?"];

function randomRegex(random: Random): Action {
  const atoms = Array.from({ length: 1 + Math.floor(random() * 3) }, () => {
    const atom = pick(random, REGEX_ATOMS);
    return /^\(\?[!=]/.test(atom) ? atom : atom + pick(random, QUANTIFIERS);
  });
  const body = atoms.join(random() < 0.15 ? "|" : "");
  const source = random() < 0.8 ? `^(?:${body})$` : body;
  const regex = new RegExp(source, random() < 0.2 ? "u" : "");
  return {
    label: `regex(${regex})`,
    action: v.regex(regex) as unknown as PipeAction,
  };
}

function randomString(random: Random): string {
  if (random() < 0.4) return pick(random, STRINGS);
  return some(random, 4, () => pick(random, CHARACTERS)).join("");
}

function randomStringAction(random: Random): Action {
  return random() < 0.4 ? randomRegex(random) : pick(random, STRING_ACTIONS);
}

const NUMBER_ACTIONS: readonly Action[] = [
  ...[0, 3, 5].flatMap((n) => [
    { label: `minValue(${n})`, action: v.minValue(n) },
    { label: `maxValue(${n + 5})`, action: v.maxValue(n + 5) },
    { label: `gtValue(${n})`, action: v.gtValue(n) },
    { label: `ltValue(${n + 5})`, action: v.ltValue(n + 5) },
  ]),
  { label: "integer()", action: v.integer() },
  { label: "finite()", action: v.finite() },
  { label: "multipleOf(0.5)", action: v.multipleOf(0.5) },
  { label: "toMaxValue(4)", action: v.toMaxValue(4) },
] as readonly Action[];

const ARRAY_ACTIONS: readonly Action[] = [
  ...[0, 1, 2].flatMap((n) => [
    { label: `minLength(${n})`, action: v.minLength(n) },
    { label: `maxLength(${n})`, action: v.maxLength(n) },
  ]),
  { label: "nonEmpty()", action: v.nonEmpty() },
  {
    label: "filterItems(notNull)",
    action: v.filterItems((item) => item !== null),
  },
] as readonly Action[];

function pipeNode(base: Node, actions: readonly Action[]): Node {
  if (actions.length === 0) return base;
  return {
    label: `pipe(${[base, ...actions].map(({ label }) => label).join(", ")})`,
    schema: piped(base.schema, ...actions.map(({ action }) => action)),
    value: base.value,
    smaller: () =>
      actions.map((_, dropped) =>
        pipeNode(
          base,
          actions.filter((_, index) => index !== dropped),
        ),
      ),
  };
}

function leaf(
  label: string,
  schema: FieldSchema,
  values: readonly unknown[],
): Node {
  return {
    label,
    schema,
    value: (random) => pick(random, values),
    smaller: () => [],
  };
}

function wrapper(
  name: string,
  children: readonly Node[],
  build: (schemas: FieldSchema[]) => FieldSchema,
  value: Node["value"],
  minimum = children.length,
): Node {
  return {
    label: `${name}(${children.map(({ label }) => label).join(", ")})`,
    schema: build(children.map(({ schema }) => schema)),
    value,
    smaller: () => [
      ...children,
      ...(children.length > minimum
        ? children.map((_, dropped) =>
            wrapper(
              name,
              children.filter((_, index) => index !== dropped),
              build,
              value,
              minimum,
            ),
          )
        : []),
      ...children.flatMap((child, index) =>
        child
          .smaller()
          .map((smaller) =>
            wrapper(name, children.with(index, smaller), build, value, minimum),
          ),
      ),
    ],
  };
}

const LEAVES: readonly ((random: Random) => Node)[] = [
  (random) =>
    pipeNode(
      { ...leaf("string()", v.string(), STRINGS), value: randomString },
      some(random, 3, () => randomStringAction(random)),
    ),
  (random) =>
    pipeNode(
      leaf("number()", v.number(), NUMBERS),
      some(random, 3, () => pick(random, NUMBER_ACTIONS)),
    ),
  () => leaf("boolean()", v.boolean(), [true, false]),
  () => leaf("date()", v.date(), [new Date(0), new Date(1e12)]),
  () => leaf("null()", v.null(), [null]),
  () => leaf("unknown()", v.unknown(), ANYTHING),
  () => leaf('literal("a")', v.literal("a"), ["a", "b"]),
  () => leaf("literal(1)", v.literal(1), [1, 2]),
  () => leaf('picklist(["a", 1])', v.picklist(["a", 1]), ["a", 1, "b"]),
  () =>
    leaf("pipe(string(), toDate())", v.pipe(v.string(), v.toDate()), STRINGS),
];

const KEYS = ["k0", "k1", "k2"];

function objectOf(schemas: readonly FieldSchema[]) {
  return Object.fromEntries(schemas.map((schema, i) => [KEYS[i], schema]));
}

function objectValue(children: readonly Node[]): Node["value"] {
  return (random) =>
    Object.fromEntries(
      children
        .map(({ value }, i) => [KEYS[i], value(random)])
        .filter(() => random() > 0.1),
    );
}

function anyOfValue(children: readonly Node[]): Node["value"] {
  return (random) => pick(random, children).value(random);
}

function orValue(child: Node, other: unknown): Node["value"] {
  return (random) => (random() < 0.3 ? other : child.value(random));
}

function schemaNode(random: Random, depth = 0): Node {
  if (depth >= MAX_DEPTH || random() < 0.3) return pick(random, LEAVES)(random);
  const child = () => schemaNode(random, depth + 1);
  const children = () => [child(), ...some(random, 2, child)];
  const make = pick(random, [
    () => {
      const item = child();
      return wrapper(
        "optional",
        [item],
        ([s]) => v.optional(s),
        orValue(item, undefined),
      );
    },
    () => {
      const item = child();
      return wrapper(
        "nullable",
        [item],
        ([s]) => v.nullable(s),
        orValue(item, null),
      );
    },
    () => {
      const item = child();
      return wrapper(
        "nullish",
        [item],
        ([s]) => v.nullish(s),
        orValue(item, null),
      );
    },
    () => {
      const item = child();
      return pipeNode(
        wrapper(
          "array",
          [item],
          ([s]) => v.array(s) as FieldSchema,
          (r) => some(r, 3, () => item.value(r)),
        ),
        some(random, 2, () => pick(random, ARRAY_ACTIONS)),
      );
    },
    () => {
      const item = child();
      const key = randomStringAction(random);
      return wrapper(
        `record<${key.label}>`,
        [item],
        ([s]) =>
          v.record(piped(v.string(), key.action) as v.GenericSchema<string>, s),
        (r) =>
          Object.fromEntries(
            some(r, 3, () => [randomString(r) || "a", item.value(r)]),
          ),
      );
    },
    () => {
      const options = children();
      return wrapper(
        "union",
        options,
        (s) => v.union(s),
        anyOfValue(options),
        1,
      );
    },
    () => {
      const entries = children();
      const [name, build] = pick(random, [
        ["object", v.object as BuildObject],
        ["looseObject", v.looseObject as BuildObject],
        ["strictObject", v.strictObject as BuildObject],
      ] as const);
      return wrapper(
        name,
        entries,
        (s) => build(objectOf(s)),
        objectValue(entries),
        1,
      );
    },
    () => {
      const entries = children();
      return wrapper(
        "variant",
        entries,
        (s) =>
          v.variant(
            "kind",
            s.map((schema, i) =>
              v.object({ kind: v.literal(KEYS[i]), body: schema }),
            ) as never,
          ),
        (r) => {
          const i = Math.floor(r() * entries.length);
          return { kind: KEYS[i], body: entries[i].value(r) };
        },
        1,
      );
    },
    () => {
      const item = child();
      return wrapper("lazy", [item], ([s]) => v.lazy(() => s), item.value);
    },
    () => {
      const entries = children();
      return wrapper(
        "intersect",
        entries,
        (s) =>
          v.intersect(s.map((schema, i) => v.object({ [KEYS[i]]: schema }))),
        objectValue(entries),
        1,
      );
    },
  ]);
  return make();
}

/** What a stored document misses is judged by reparsing it, as a read does. */
function storedDocument(schema: FieldSchema, value: unknown) {
  const document = v.object({ x: schema });
  const parsed = v.safeParse(document, { x: value });
  return parsed.success ? sanitizeForMongoDB(parsed.output) : undefined;
}

function losesUndefined(value: unknown): boolean {
  if (value === undefined) return true;
  if (value === null || typeof value !== "object") return false;
  return Object.values(value).some(losesUndefined);
}

async function refusedValue(
  db: Db,
  node: Node,
  values: readonly unknown[],
): Promise<unknown> {
  const accepted = values.flatMap((value, n) => {
    if (losesUndefined(value)) return [];
    const document = storedDocument(node.schema, value);
    return document === undefined ? [] : [{ _id: n, ...document }];
  });
  if (accepted.length === 0) return undefined;
  const { $jsonSchema } = toMongoValidator(v.object({ x: node.schema }));
  const stored = db.collection<{ _id: number; x?: unknown }>("values");
  await stored.deleteMany({});
  await stored.insertMany(accepted, { ignoreUndefined: true });
  const documents = await stored
    .find({ $nor: [{ $jsonSchema }] })
    .limit(1)
    .toArray();
  return documents.length === 0 ? undefined : { stored: documents[0].x };
}

async function smallestFailure(
  db: Db,
  node: Node,
  random: Random,
): Promise<string | undefined> {
  const values = Array.from({ length: VALUES_PER_SCHEMA }, () =>
    node.value(random),
  );
  const pool = [...values, ...ANYTHING];
  const refused = await refusedValue(db, node, pool).catch(
    (error: Error) => error.message,
  );
  if (refused === undefined) return undefined;
  for (const smaller of node.smaller()) {
    const failure = await smallestFailure(db, smaller, random);
    if (failure) return failure;
  }
  return `${node.label}: ${JSON.stringify(refused)}`;
}

test({
  name: "MongoDB never refuses a value a random schema accepts",
  timeout: 60_000,
  fn: (t) =>
    withDatabase(t.name, async (db) => {
      const random = mulberry32(SEED);
      const failures = new Set<string>();
      for (let n = 0; n < SCHEMAS; n++) {
        const failure = await smallestFailure(db, schemaNode(random), random);
        if (failure) failures.add(failure);
      }
      assertEquals([...failures], [], `seed ${SEED}`);
    }),
});
