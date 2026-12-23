import type * as v from "./schema.ts";
import { splitsCharacters } from "./regex-units.ts";
import { createLogger } from "./utils/logger.ts";

const log = createLogger("validator");

type UnknownSchema = v.BaseSchema<any, any, any>;
type UnknownValidation = v.BaseValidation<any, any, any>;

interface TranslationContext {
  lazyStack: Set<v.LazySchema<any>>;
}

interface Bound {
  value: number;
  exclusive: boolean;
}

type BoundSide = "lower" | "upper";

const BOUND_KEYS: Record<BoundSide, { value: string; flag: string }> = {
  lower: { value: "minimum", flag: "exclusiveMinimum" },
  upper: { value: "maximum", flag: "exclusiveMaximum" },
};

function tighterBound(
  side: BoundSide,
  current: Bound | undefined,
  next: Bound,
): Bound {
  if (current === undefined) return next;
  if (next.value === current.value) {
    return {
      value: current.value,
      exclusive: current.exclusive || next.exclusive,
    };
  }
  const nextIsTighter =
    side === "lower" ? next.value > current.value : next.value < current.value;
  return nextIsTighter ? next : current;
}

function writeBound(
  acc: Record<string, unknown>,
  side: BoundSide,
  bound: Bound,
) {
  const keys = BOUND_KEYS[side];
  acc[keys.value] = bound.value;
  if (bound.exclusive) {
    acc[keys.flag] = true;
  } else {
    delete acc[keys.flag];
  }
}

const ASTRAL_CHARACTER = "[\\x{10000}-\\x{10FFFF}]";

/**
 * Translates valibot's string `minLength(n)` into a `$jsonSchema` rule that never
 * refuses a string valibot accepts.
 *
 * Valibot counts UTF-16 code units (JavaScript's `string.length`), while
 * `$jsonSchema`'s `minLength` counts Unicode code points. MongoDB has no operator
 * that counts UTF-16 units: `$strLenCP` counts code points and `$strLenBytes`
 * counts UTF-8 bytes. A character outside the BMP (an astral character, such as
 * most emoji) is one code point but two UTF-16 units. "🎉" therefore passes
 * `v.minLength(2)` while a plain `{ minLength: 2 }` would refuse it.
 *
 * The rule emitted is:
 *   anyOf: [
 *     { minLength: n },                                       // exact for every string without an astral character
 *     { minLength: ceil(n / 2), pattern: <astral character> } // a string with one: each code point is at most two units
 *   ]
 *
 * This rule is looser than valibot for strings that contain an astral character. For example, a
 * 7-code-point string with one emoji (8 units) passes `minLength(14)` here. That is deliberate:
 * the database validator must never refuse what the project schema accepts, because such a
 * refusal only shows in production. A looser rule is harmless, since valibot still validates
 * every write. Below 2, code points and units agree on emptiness, so the rule is left as is.
 * See doc/VALIDATORS.md.
 */
function minLengthInCodePoints(
  constraints: Record<string, any>,
): Record<string, any> {
  const { minLength, ...rest } = constraints;
  if (typeof minLength !== "number" || minLength < 2) return constraints;
  return {
    ...rest,
    anyOf: [
      { minLength },
      { minLength: Math.ceil(minLength / 2), pattern: ASTRAL_CHARACTER },
    ],
  };
}

const VALUE_PRESERVING_TRANSFORMATIONS = new Set([
  "brand",
  "flavor",
  "readonly",
]);

/** Whether `item` transforms its value in a way `harmless` does not list. */
function transforms(item: any, harmless: ReadonlySet<string>): boolean {
  if (item.kind == "transformation") return !harmless.has(item.type);
  if (item.kind != "schema") return false;
  if (item.type == "lazy") return true;
  const nested = [
    ...(item.pipe ?? []),
    ...(item.wrapped ? [item.wrapped] : []),
    ...(WITH_OPTION_SCHEMAS.has(item.type) ? item.options : []),
  ];
  return nested.some((inner) => transforms(inner, harmless));
}

function actionsCheckingStoredValue(pipe: any[]): any[] {
  const lastReshaping = pipe.findLastIndex(
    (item, index) =>
      index > 0 && transforms(item, VALUE_PRESERVING_TRANSFORMATIONS),
  );
  return pipe.slice(lastReshaping + 1);
}

const WITH_OPTION_SCHEMAS = new Set(["union", "variant", "intersect"]);

const TYPE_PRESERVING_TRANSFORMATIONS = new Set([
  ...VALUE_PRESERVING_TRANSFORMATIONS,
  "filter_items",
  "guard",
  "normalize",
  "sort_items",
  "to_camel_case",
  "to_kebab_case",
  "to_lower_case",
  "to_max_value",
  "to_min_value",
  "to_pascal_case",
  "to_snake_case",
  "to_upper_case",
  "trim",
  "trim_end",
  "trim_start",
]);

const TRANSFORMATION_OUTPUTS: Record<string, string> = {
  parse_boolean: "bool",
  stringify_json: "string",
  to_boolean: "bool",
  to_date: "date",
  to_number: "number",
  to_string: "string",
};

function withoutPipe(schema: any): UnknownSchema {
  return { ...schema, pipe: undefined };
}

function flatPipe(pipe: any[]): any[] {
  return pipe.flatMap((item) => (item.pipe ? flatPipe(item.pipe) : [item]));
}

/**
 * The validator of what a pipe outputs, when its last change of type names the
 * result: a schema after a `transform`, or a transformation such as `toDate`.
 * A `transform` alone says nothing of its output, so it is left out.
 */
function retypedOutput(
  pipe: any[],
  ctx: TranslationContext,
): Record<string, any> | undefined {
  let retyped = false;
  let output: Record<string, any> | undefined;
  for (const item of flatPipe(pipe).slice(1)) {
    if (item.kind == "transformation") {
      if (TYPE_PRESERVING_TRANSFORMATIONS.has(item.type)) continue;
      retyped = true;
      const bsonType = TRANSFORMATION_OUTPUTS[item.type];
      output = bsonType ? { bsonType } : undefined;
    } else if (
      item.kind == "schema" &&
      (retyped || transforms(item, TYPE_PRESERVING_TRANSFORMATIONS))
    ) {
      retyped = true;
      output = constructorToValidator(item, ctx);
    }
  }
  return output;
}

function plainTypes(validator: Record<string, any>): string[] {
  if (validator.anyOf) return validator.anyOf.flatMap(plainTypes);
  const isPlain = Object.keys(validator).every(
    (key) => key == "bsonType" || key == "description",
  );
  return isPlain ? [validator.bsonType].flat() : [];
}

function covers(
  input: Record<string, any>,
  output: Record<string, any>,
): boolean {
  return (
    JSON.stringify(input) === JSON.stringify(output) ||
    (output.bsonType !== undefined &&
      [output.bsonType]
        .flat()
        .every((bsonType) => plainTypes(input).includes(bsonType)))
  );
}

const REGEX_TOKEN =
  /\\u\{([\da-fA-F]+)\}|\\u([dD][89abAB][\da-fA-F]{2})\\u([dD][c-fC-F][\da-fA-F]{2})|\\u([\da-fA-F]{4})|\\[pP]\{([^}]*)\}|\\[\s\S]|\[\^\]|\[\]|\[|\]/g;

/** The properties every supported server knows: `L`, `Lu`, `Nd`… */
const GENERAL_CATEGORY =
  /^(?:C[cfnos]?|L[lmotu]?|M[cen]?|N[dlo]?|P[cdefios]?|S[ckmo]?|Z[lps]?)$/;

/**
 * The PCRE spelling of a JavaScript regex source, for the forms PCRE refuses or
 * reads otherwise: `\u` escapes (Bun writes every non-ASCII character of a regex
 * literal as one), `[^]` and `[]`. `undefined` when it holds half a surrogate
 * pair, which no UTF-8 string can, or a property such as `\p{Emoji}`, which the
 * PCRE of older servers does not know and refuses with the whole collection.
 * A regex that counts UTF-16 units also lets any string with a character of two
 * units through: valibot counts them.
 */
function pcreSource(regex: RegExp): string | undefined {
  const { source, unicode } = regex;
  let inClass = false;
  let translatable = true;
  const pcre = source.replace(
    REGEX_TOKEN,
    (token, codePoint, high, low, codeUnit, property) => {
      if (codePoint) return unicode ? `\\x{${codePoint}}` : token;
      if (high) {
        if (inClass && !unicode) translatable = false;
        const pair = String.fromCharCode(
          Number.parseInt(high, 16),
          Number.parseInt(low, 16),
        );
        return `\\x{${pair.codePointAt(0)?.toString(16)}}`;
      }
      if (codeUnit) {
        if (/^d[89a-f]/i.test(codeUnit)) translatable = false;
        return `\\x{${codeUnit}}`;
      }
      if (property !== undefined) {
        if (!unicode || !GENERAL_CATEGORY.test(property)) translatable = false;
        return token;
      }
      if (inClass) {
        if (token.endsWith("]") && !token.startsWith("\\")) inClass = false;
        return token;
      }
      if (token === "[^]") return "[\\s\\S]";
      if (token === "[]") return "(?!)";
      if (token === "[") inClass = true;
      return token;
    },
  );
  if (!translatable) return undefined;
  return splitsCharacters(regex) ? `(?:${pcre})|${ASTRAL_CHARACTER}` : pcre;
}

function allPatterns(patterns: readonly string[]): string {
  return `^${patterns.map((pattern) => `(?=[\\s\\S]*?(?:${pattern}))`).join("")}`;
}

/**
 * The alphabet and padding of `v.base64()`, without its group of four: PCRE
 * gives up on a repeated group past about 16 000 characters, which MongoDB
 * reports as a refused document. Valibot still checks the length.
 */
const BASE64_PATTERN = "^[\\dA-Za-z+/]*={0,2}$";

const ESCAPED_PUNCTUATION = /\\\W/g;
const READS_CHARACTERS = /[^\0-\x7f]|\\x\{|\\[pPWSD]|\.|\[\^/;

/**
 * MongoDB reads a `pattern` as UTF-8, but the keys of `patternProperties` as
 * bytes: `é` counts for two characters and matches no class. `(*UTF)` asks PCRE
 * for characters, where the pattern can tell the difference.
 */
function recordKeyPattern(pattern: string): string {
  return READS_CHARACTERS.test(pattern.replace(ESCAPED_PUNCTUATION, ""))
    ? `(*UTF)${pattern}`
    : pattern;
}

/** `v.slug()` without its repeated group, for the same reason. */
const SLUG_PATTERN = "^(?!.*[-_]{2})[\\da-z][\\da-z_-]*(?<![-_])$";

const GROUP_REFERENCE = /\\[1-9]|\(\?<[^=!]/;

function writePatterns(acc: Record<string, unknown>, patterns: string[]) {
  delete acc.pattern;
  delete acc.allOf;
  if (patterns.length === 1) {
    acc.pattern = patterns[0];
  } else if (patterns.some((pattern) => GROUP_REFERENCE.test(pattern))) {
    acc.allOf = patterns.map((pattern) => ({ pattern }));
  } else {
    acc.pattern = allPatterns(patterns);
  }
}

function buildPipelineResult(pipe: any) {
  const bounds: Partial<Record<BoundSide, Bound>> = {};
  const patterns: string[] = [];
  return actionsCheckingStoredValue(pipe)
    .filter((v: any) => v.kind == "validation" || v.type == "literal")
    .map((action) => constructorToValidator(action))
    .filter(Boolean)
    .reduce((acc: any, value: any) => {
      for (const [key, val] of Object.entries(value)) {
        if (key == "exclusiveMinimum" || key == "exclusiveMaximum") {
          continue;
        }
        if (key == "minimum" || key == "maximum") {
          const side: BoundSide = key == "minimum" ? "lower" : "upper";
          const bound = tighterBound(side, bounds[side], {
            value: val as number,
            exclusive: value[BOUND_KEYS[side].flag] === true,
          });
          bounds[side] = bound;
          writeBound(acc, side, bound);
          continue;
        }
        if (key == "pattern") {
          patterns.push(val as string);
          writePatterns(acc, patterns);
          continue;
        }
        if (key in acc) {
          if (key == "enum") {
            // For enum values, we keep them as they are
            acc[key] = val;
          } else if (key == "minLength" || key == "minItems") {
            acc[key] = Math.max(acc[key], val as number);
          } else if (key == "maxLength" || key == "maxItems") {
            acc[key] = Math.min(acc[key], val as number);
          } else {
            // For other properties, last value wins
            acc[key] = val;
          }
        } else {
          acc[key] = val;
        }
      }

      return acc;
    }, {});
}

function bsonTypeOfOptions(options: readonly unknown[]): string | string[] {
  const types = [
    ...new Set(
      options.map((option) =>
        typeof option === "number" ? "number" : "string",
      ),
    ),
  ];
  return types.length === 1 ? types[0] : types;
}

function constructorToValidator(
  schema: UnknownSchema | UnknownValidation,
  ctx: TranslationContext = { lazyStack: new Set() },
): Record<string, any> | undefined {
  const { kind, type } = schema;

  if (kind == "schema" && "pipe" in schema && schema.pipe) {
    const input = constructorToValidator(withoutPipe(schema), ctx);
    const output = retypedOutput(schema.pipe as any[], ctx);
    if (input && output && !covers(input, output)) {
      return { anyOf: [input, output] };
    }
  }

  if (kind == "schema") {
    switch (type) {
      // Loose/strict objects share the object translation: MongoDB's
      // $jsonSchema allows additional properties by DEFAULT, which is exactly
      // valibot's looseObject semantics (known entries validated, unknown
      // keys pass through). strictObject adds additionalProperties: false.
      case "object":
      case "loose_object":
      case "strict_object": {
        const s = schema as v.ObjectSchema<any, any>;

        // Required fields
        const required: string[] = [];
        const properties: Record<string, any> = {};

        for (const [key, value] of Object.entries(s.entries) as [
          string,
          UnknownSchema,
        ][]) {
          if (value === undefined) {
            // Field is removed
            continue;
          }
          const { type } = value;

          // Optional check
          {
            let isRequired = true;
            // Not required if optional and no default value
            if (
              (type == "optional" || type == "exact_optional") &&
              !(value as v.OptionalSchema<any, any>).default
            ) {
              isRequired = false;
            }
            // Not required if nullish and no default value
            if (
              type == "nullish" &&
              !(value as v.NullishSchema<any, any>).default
            ) {
              isRequired = false;
            }
            if (type == "union") {
              const s = value as v.UnionSchema<any, any>;
              isRequired =
                s.options.some((v: UnknownSchema) => v.type == "undefined") ==
                false;
            }

            if (isRequired) {
              required.push(key);
            }
          }

          const validator = constructorToValidator(value, ctx);
          if (validator) {
            properties[key] = validator;
          } else if (schema.type === "strict_object") {
            // additionalProperties: false refuses a field that is not listed.
            properties[key] = {};
          }
        }

        const strict =
          type === "strict_object" ? { additionalProperties: false } : {};
        if (required.length == 0) {
          return {
            bsonType: "object",
            properties,
            ...strict,
          };
        }

        return {
          bsonType: "object",
          required,
          properties,
          ...strict,
        };
      }
      // DEPRECATED: Use object instead
      // https://www.mongodb.com/docs/manual/reference/operator/query/type
      case "undefined": {
        return {
          bsonType: "undefined",
          description: `must be undefined`,
        };
      }
      case "string": {
        const s = schema as v.StringSchema<undefined>;
        const pipes: Record<string, any> = buildPipelineResult(
          (s as any).pipe ?? [],
        );

        return {
          ...minLengthInCodePoints(pipes),
          bsonType: "string",
          description: s.message ?? `must be a string`,
        };
      }
      case "number": {
        const s = schema as v.NumberSchema<undefined>;
        const pipes: Record<string, any> = buildPipelineResult(
          (s as any).pipe ?? [],
        );
        return {
          ...pipes,
          bsonType: "number",
          description: s.message ?? `must be a number`,
        };
      }
      case "boolean": {
        const s = schema as v.BooleanSchema<undefined>;
        return {
          bsonType: "bool",
          description: s.message ?? `must be a boolean`,
        };
      }
      case "date": {
        const s = schema as v.DateSchema<undefined>;
        return {
          bsonType: "date",
          description: s.message ?? `must be a date`,
        };
      }
      case "null": {
        const s = schema as v.NullSchema<undefined>;
        return {
          bsonType: "null",
          description: s.message ?? `must be null`,
        };
      }
      case "array": {
        const s = schema as v.ArraySchema<any, undefined>;
        const items = constructorToValidator(s.item, ctx);
        const pipes: Record<string, any> = buildPipelineResult(
          (s as any).pipe ?? [],
        );

        // Special case for array of objects
        if ("minLength" in pipes) {
          pipes.minItems = pipes.minLength;
          delete pipes.minLength;
        }

        if ("maxLength" in pipes) {
          pipes.maxItems = pipes.maxLength;
          delete pipes.maxLength;
        }

        return {
          ...pipes,
          bsonType: "array",
          ...(items ? { items } : {}),
          description: s.message ?? `must be an array`,
        };
      }
      case "optional":
      case "exact_optional": {
        const s = schema as v.OptionalSchema<any, any>;
        return constructorToValidator(s.wrapped, ctx);
      }
      case "nullable": {
        const s = schema as v.OptionalSchema<any, any>;
        const wrappedValidator = constructorToValidator(s.wrapped, ctx);

        if (!wrappedValidator) return;

        return {
          anyOf: [wrappedValidator, { bsonType: "null" }],
        };
      }
      case "nullish": {
        const s = schema as v.NullishSchema<any, any>;
        const wrappedValidator = constructorToValidator(s.wrapped, ctx);

        if (!wrappedValidator) return;

        return {
          anyOf: [wrappedValidator, { bsonType: "null" }],
        };
      }
      case "union":
      case "variant": {
        const s = schema as v.UnionSchema<any, any>;
        const anyOf = s.options.map((option: UnknownSchema) =>
          constructorToValidator(option, ctx),
        );
        if (anyOf.includes(undefined)) return;
        return { anyOf };
      }
      case "intersect": {
        const s = schema as v.IntersectSchema<any, any>;
        const allOf = s.options
          .map((option: UnknownSchema) => constructorToValidator(option, ctx))
          .filter(Boolean);
        if (allOf.length === 0) return;
        return { allOf };
      }
      case "literal": {
        const s = schema as v.LiteralSchema<any, any>;
        let bsonType: string = typeof s.literal;

        if (bsonType == "string") {
          bsonType = "string";
        } else if (bsonType == "number") {
          bsonType = "number";
        } else if (bsonType == "boolean") {
          bsonType = "bool";
        } else if (bsonType == "object") {
          bsonType = "object";
        } else {
          bsonType = "string";
        }

        return {
          bsonType: bsonType,
          enum: [s.literal],
          description: s.message ?? `must be ${s.literal}`,
        };
      }
      case "enum":
      case "picklist": {
        const s = schema as v.PicklistSchema<any, any>;
        return {
          bsonType: bsonTypeOfOptions(s.options),
          // $jsonSchema refuses an enum that lists a value twice.
          enum: [...new Set(s.options)],
          description: s.message ?? `must be one of the allowed values`,
        };
      }
      case "record": {
        // Record: arbitrary keys validated by `key` schema and values by `value` schema
        const s = schema as v.RecordSchema<any, UnknownSchema, any>;

        // Build validators for key and value
        const keyValidator = constructorToValidator(s.key as any, ctx) as any;
        const valueValidator = constructorToValidator(
          s.value as any,
          ctx,
        ) as any;

        const result: any = {
          bsonType: "object",
          description: s.message ?? `must be a record`,
        };

        // MongoDB doesn't support propertyNames, so we use patternProperties instead
        // If we have a key pattern (regex), use it with patternProperties
        if (keyValidator && keyValidator.pattern) {
          // Use patternProperties with the key pattern to validate both key pattern and value
          result.patternProperties = {
            [recordKeyPattern(keyValidator.pattern)]: valueValidator || {},
          };
          // Don't allow additional properties that don't match the pattern
          result.additionalProperties = false;
        } else {
          // If no key pattern specified, just validate values with additionalProperties
          if (valueValidator) {
            result.additionalProperties = valueValidator;
          } else {
            // If no specific value validator, allow any type
            result.additionalProperties = {};
          }
        }

        return result;
      }
      case "any":
      case "unknown": {
        return;
      }
      case "lazy": {
        const s = schema as v.LazySchema<any>;
        if (ctx.lazyStack.has(s)) {
          return {};
        }
        ctx.lazyStack.add(s);
        try {
          const wrapped = s.getter(undefined);
          return constructorToValidator(wrapped, ctx);
        } finally {
          ctx.lazyStack.delete(s);
        }
      }
      default: {
        throw new Error(`Unsupported schema type: ${type}`);
      }
    }
  } else if (kind == "validation") {
    switch (type) {
      case "length": {
        const s = schema as v.LengthAction<any, any, any>;
        return {
          minLength: s.requirement,
          maxLength: s.requirement,
        };
      }
      case "min_value": {
        const s = schema as v.MinValueAction<any, any, any>;
        // $jsonSchema refuses a non-numeric minimum or maximum at collection creation.
        if (typeof s.requirement !== "number") return;
        return {
          minimum: s.requirement,
        };
      }
      case "max_value": {
        const s = schema as v.MaxValueAction<any, any, any>;
        if (typeof s.requirement !== "number") return;
        return {
          maximum: s.requirement,
        };
      }
      case "gt_value": {
        // MongoDB $jsonSchema follows JSON Schema draft-4, where
        // exclusiveMinimum is a BOOLEAN modifier of `minimum` (not a number).
        const s = schema as v.GtValueAction<any, any, any>;
        if (typeof s.requirement !== "number") return;
        return {
          minimum: s.requirement,
          exclusiveMinimum: true,
        };
      }
      case "lt_value": {
        // Draft-4: exclusiveMaximum is a boolean modifier of `maximum`.
        const s = schema as v.LtValueAction<any, any, any>;
        if (typeof s.requirement !== "number") return;
        return {
          maximum: s.requirement,
          exclusiveMaximum: true,
        };
      }
      case "min_length": {
        const s = schema as v.MinLengthAction<any, any, any>;
        return {
          minLength: s.requirement,
        };
      }
      case "max_length": {
        const s = schema as v.MaxLengthAction<any, any, any>;
        return {
          maxLength: s.requirement,
        };
      }
      case "non_empty": {
        return {
          minLength: 1,
        };
      }
      case "integer": {
        return { multipleOf: 1 };
      }
      case "base64": {
        return { pattern: BASE64_PATTERN };
      }
      case "slug": {
        return { pattern: SLUG_PATTERN };
      }
      case "finite":
      case "check":
      case "url": {
        // Not expressible in MongoDB JSON Schema — Valibot still enforces it at the app layer.
        return;
      }
      default: {
        // Check if requirement is a regex
        if ((schema as v.RegexAction<any, any>).requirement instanceof RegExp) {
          const regex = (schema as v.RegexAction<any, any>).requirement;
          const { flags } = regex;
          const untranslatable = flags.replace(/[dgimsu]/g, "");
          if (untranslatable.length > 0) {
            log.warn(
              `Unsupported regex flags: ${untranslatable} for "${schema.type}" schema; the pattern is left to valibot`,
            );
            return;
          }
          const source = pcreSource(regex);
          if (source === undefined) return;
          const inlineFlags = flags.replace(/[dgu]/g, "");
          return {
            pattern:
              inlineFlags.length > 0 ? `(?${inlineFlags}:${source})` : source,
          };
        }

        log.warn(`Unsupported schema type: ${type} (kind ${kind})`);
        return;
      }
    }
  } else {
    // Not handled yet
    return {};
  }
}

/**
 * Converts a Valibot schema to a MongoDB JSON Schema validator
 * https://www.mongodb.com/docs/manual/reference/operator/query/jsonSchema
 *
 * This function transforms a Valibot schema into a MongoDB-compatible
 * JSON Schema validator that can be used with MongoDB's schema validation.
 *
 * @param schema - The Valibot schema to convert
 * @returns A MongoDB validator object with the $jsonSchema property
 *
 * @example
 * ```ts
 * import * as v from 'valibot';
 * import { toMongoValidator } from './validator.ts';
 *
 * const userSchema = v.object({
 *   name: v.string(),
 *   age: v.number([v.minValue(0)]),
 * });
 *
 * const validator = toMongoValidator(userSchema);
 * // Use with db.createCollection or db.command({ collMod: ... })
 * ```
 */
/**
 * Converts a Valibot schema to a MongoDB JSON Schema validator
 *
 * This function transforms a Valibot schema into a MongoDB-compatible
 * JSON Schema validator that can be used with MongoDB's schema validation.
 *
 * @param schema - The Valibot schema to convert
 * @returns A MongoDB validator object with the $jsonSchema property
 *
 * @example
 * ```typescript
 * import * as v from 'valibot';
 * import { toMongoValidator } from './validator.ts';
 *
 * const userSchema = v.object({
 *   name: v.string(),
 *   age: v.number([v.minValue(0)]),
 * });
 *
 * const validator = toMongoValidator(userSchema);
 * await db.createCollection("users", { validator });
 * ```
 * @internal
 */
export function toMongoValidator(
  schema: v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>,
) {
  return {
    $jsonSchema: constructorToValidator(schema) ?? {},
  };
}
