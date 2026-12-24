import {
  computePath,
  createSimpleVisitor,
  type NavigationNode,
  SchemaNavigator,
} from "./schema-navigator.ts";
import * as v from "./schema.ts";
import type * as m from "mongodb";

export {
  asc,
  desc,
  type FieldRef,
  type FieldsOf,
  index,
  IndexDeclaration,
  unique,
} from "./index-builder.ts";

/**
 * Symbol used to mark a field as requiring a unique index
 * @internal
 */
export const INDEX_SYMBOL = Symbol.for("mongodbee.index");

/**
 * Reads `withIndex` metadata from a Valibot metadata object, including
 * metadata written by another copy of mongodbee whose symbol is local.
 * @internal
 */
export function indexMetadataOf(
  metadata: Record<PropertyKey, unknown> | undefined | null,
): IndexDatabase | undefined {
  if (!metadata || typeof metadata !== "object") return undefined;
  const own = metadata[INDEX_SYMBOL];
  if (own !== undefined) return own as IndexDatabase;
  for (const key of Object.getOwnPropertySymbols(metadata)) {
    if (key.description === "mongodbee.index") {
      return metadata[key] as IndexDatabase;
    }
  }
  return undefined;
}

/**
 * Metadata for unique index validation
 */
export type IndexMetadata = {
  unique?: boolean;
  insensitive?: boolean;
  collation?: m.CollationOptions;
  /**
   * Number of seconds after the indexed field's value at which MongoDB will
   * purge the document (TTL index). Requires the indexed field to be a BSON
   * Date — on non-Date fields MongoDB silently no-ops the TTL behavior. `0`
   * is a valid value meaning "expire when current time >= the field's value".
   */
  expireAfterSeconds?: number;
  /**
   * MongoDB partial-filter expression. The index only covers documents
   * matching this filter. Combine with TTL to scope purges (e.g.
   * `{ status: "SENT" }`), or with `unique` to scope uniqueness. In
   * multi-collections this filter is automatically AND-merged with the
   * `_type` scoping filter.
   */
  partialFilterExpression?: m.Document;
  /**
   * Scoped-multi-collection only : opt out of the default `_scope`
   * scoping. When `true`, a `unique` index will enforce uniqueness across
   * **every** scope (typical for slugs, public identifiers, etc.).
   *
   * Ignored by regular `collection` and `multiCollection` (they have no
   * scope concept).
   */
  global?: boolean;
};

export type CompositeIndexDescriptor = {
  name?: string;
  key: Record<string, 1 | -1>;
  unique?: boolean;
  insensitive?: boolean;
  collation?: m.CollationOptions;
  expireAfterSeconds?: number;
  partialFilterExpression?: m.Document;
  global?: boolean;
};

export function deriveCompositeIndexName(
  descriptor: CompositeIndexDescriptor,
  sanitizePath: (path: string) => string,
): string {
  if (descriptor.name) return sanitizePath(descriptor.name);
  return Object.entries(descriptor.key)
    .map(
      ([path, direction]) =>
        `${sanitizePath(path)}_${direction < 0 ? "desc" : "asc"}`,
    )
    .join("_");
}

export type IndexDatabase = {
  unique?: boolean;
  collation?: m.CollationOptions;
  expireAfterSeconds?: number;
  partialFilterExpression?: m.Document;
  /**
   * Scoped-multi-collection sentinel. Ignored by `collection` and
   * `multiCollection` ; consumed by `scopedMultiCollection` to opt out of
   * `_scope` scoping for this index.
   */
  global?: boolean;
};

/**
 * Creates a unique index validation action for Valibot schemas
 *
 * This action marks a field as requiring a unique index in MongoDB.
 * The uniqueness can be enforced at collection level or across multi-collection types.
 *
 * @param schema - The base schema to apply unique index validation to
 * @param options - Configuration options for the unique index
 * @returns A schema with unique index metadata attached
 *
 * @example
 * ```typescript
 * import * as v from "@diister/mongodbee/schema";
 * import { withIndex } from "@diister/mongodbee";
 *
 * const userSchema = {
 *   email: withIndex(v.string(), { unique: true }),
 *   username: withIndex(v.pipe(v.string(), v.minLength(3)), { unique: true })
 * };
 * ```
 */
export function withIndex<
  T extends v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>,
>(
  schema: T,
  options: IndexMetadata = {},
): v.SchemaWithPipe<
  readonly [
    T,
    v.MetadataAction<
      v.InferOutput<T>,
      {
        readonly [INDEX_SYMBOL]: IndexDatabase;
      }
    >,
  ]
> {
  // Build the index metadata based on provided options
  // We construct this object in this way to ensure key are not defined if not provided
  // MongoDB driver is sensitive to key with undefined values
  const indexDatabase: IndexDatabase = {};
  if (options.unique) {
    indexDatabase.unique = true;
  }
  if (options.collation) {
    indexDatabase.collation = options.collation;
  } else if (options.insensitive) {
    indexDatabase.collation = { locale: "en", strength: 2 };
  }
  if (options.expireAfterSeconds !== undefined) {
    indexDatabase.expireAfterSeconds = options.expireAfterSeconds;
  }
  if (options.partialFilterExpression) {
    indexDatabase.partialFilterExpression = options.partialFilterExpression;
  }
  if (options.global) {
    indexDatabase.global = true;
  }

  return v.pipe(
    schema,
    v.metadata({
      [INDEX_SYMBOL]: indexDatabase,
    }),
  );
}

function fieldPathOf(node: NavigationNode): string {
  return computePath(
    node.context,
    (element) => !element.toString().startsWith("$"),
  ).join(".");
}

/**
 * Every field path an index could name, through optional and nullable parents,
 * arrays and union branches. The values of a record are left out: their path
 * goes through a key only the data knows.
 * @internal
 */
export function fieldPaths(schema: v.ObjectSchema<any, any>): string[] {
  const paths = new Set<string>();
  new SchemaNavigator().navigate(
    schema,
    createSimpleVisitor({
      onNode: (node) => {
        if (node.key === "$key" || node.key === "$value") return false;
        paths.add(fieldPathOf(node));
      },
    }),
  );
  paths.delete("");
  return [...paths];
}

/**
 * Extracts all unique index field paths from an object schema
 * @param schema - Object schema to analyze
 * @param prefix - Field path prefix for nested objects
 * @returns Array of unique index specifications
 * @internal
 */
export function extractIndexes(
  schema: v.ObjectSchema<any, any>,
): Array<{ path: string; metadata: IndexMetadata }> {
  const uniqueIndexes: Array<{ path: string; metadata: IndexMetadata }> = [];

  const structureVisitor = createSimpleVisitor({
    onNode: (node) => {
      // Skip metadata pipe nodes to avoid duplicates
      if (node.schema.type === "metadata") {
        return false;
      }

      const fullPath = fieldPathOf(node);

      // Check for index metadata on the schema itself
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      let indexMetadata = indexMetadataOf((node.schema as any).metadata);

      // If not found on schema, check in pipe validations (for withIndex on unions, etc.)
      if (!indexMetadata) {
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        const pipes = (node.schema as any).pipe;
        if (pipes && Array.isArray(pipes)) {
          for (const pipe of pipes) {
            // eslint-disable-next-line @typescript-eslint/no-explicit-any
            const pipeMetadata = indexMetadataOf((pipe as any).metadata);
            if (pipeMetadata) {
              indexMetadata = pipeMetadata;
              break; // Only need one index per field
            }
          }
        }
      }

      // Union branches may declare the same index: MongoDB refuses to build one twice.
      const isRepeated = uniqueIndexes.some(
        ({ path, metadata }) =>
          path === fullPath &&
          JSON.stringify(metadata) === JSON.stringify(indexMetadata),
      );
      if (indexMetadata && !isRepeated) {
        uniqueIndexes.push({
          path: fullPath,
          metadata: indexMetadata,
        });
        return true; // Stop navigation here, index found
      }

      return true;
    },
  });

  const navigator = new SchemaNavigator();
  navigator.navigate(schema, structureVisitor);

  return uniqueIndexes;
}

/**
 * Compare two index key specs for equality in a safe way.
 * Uses JSON.stringify as a deterministic fallback for nested keys.
 */
export function keyEqual(
  a: Record<string, unknown> | undefined,
  b: Record<string, unknown> | undefined,
): boolean {
  try {
    return JSON.stringify(a ?? {}) === JSON.stringify(b ?? {});
  } catch {
    return false;
  }
}

/** What MongoDB fills in, for every locale, when an index leaves it out. */
const DEFAULT_COLLATION_STRENGTH = 3;

/**
 * Normalize collation options for comparison by extracting only significant fields.
 * MongoDB adds many default fields (version, caseLevel, etc.) that we should ignore.
 */
function normalizeCollation(
  collation: unknown,
): Record<string, unknown> | undefined {
  if (!collation || typeof collation !== "object") return undefined;

  const obj = collation as Record<string, unknown>;
  // An index built with the simple collation is listed without one.
  if (obj.locale === undefined || obj.locale === "simple") return undefined;

  // Only include significant fields that affect index behavior
  // Ignore MongoDB defaults like version, caseLevel, caseFirst, numericOrdering, etc.
  return {
    locale: obj.locale,
    strength: obj.strength ?? DEFAULT_COLLATION_STRENGTH,
  };
}

/** The collation fields MongoDB fills in alike for every locale. */
const COLLATION_DEFAULTS: Record<string, unknown> = {
  strength: DEFAULT_COLLATION_STRENGTH,
  caseLevel: false,
  numericOrdering: false,
  maxVariable: "punct",
};

/**
 * The fields on which the collation of a built index differs from a declared
 * one, those {@link normalizeIndexOptions} ignores included.
 * @internal
 */
export function collationDifferences(
  built: m.CollationOptions | undefined,
  declared: m.CollationOptions | undefined,
): string[] {
  const existing: Record<string, unknown> = { locale: "simple", ...built };
  const desired: Record<string, unknown> = { locale: "simple", ...declared };
  if (existing.locale === "simple" && desired.locale === "simple") return [];
  const wanted = { ...COLLATION_DEFAULTS, ...desired };
  return Object.keys(wanted).filter(
    (field) => (existing[field] ?? COLLATION_DEFAULTS[field]) !== wanted[field],
  );
}

/**
 * Normalize index options for comparison purposes.
 */
export function normalizeIndexOptions(opts: unknown): {
  unique: boolean;
  collation?: string;
  partialFilterExpression?: string;
  expireAfterSeconds?: number;
} {
  const obj = (opts as Record<string, unknown> | undefined) ?? {};
  const objTyped = obj as Record<string, unknown>;
  const hasUnique = Object.prototype.hasOwnProperty.call(objTyped, "unique")
    ? Boolean(objTyped["unique"])
    : false;
  const collationVal = Object.prototype.hasOwnProperty.call(
    objTyped,
    "collation",
  )
    ? objTyped["collation"]
    : undefined;
  const pfeVal = Object.prototype.hasOwnProperty.call(
    objTyped,
    "partialFilterExpression",
  )
    ? objTyped["partialFilterExpression"]
    : undefined;
  const ttlVal = Object.prototype.hasOwnProperty.call(
    objTyped,
    "expireAfterSeconds",
  )
    ? objTyped["expireAfterSeconds"]
    : undefined;
  return {
    unique: hasUnique,
    collation: collationVal
      ? JSON.stringify(normalizeCollation(collationVal))
      : undefined,
    partialFilterExpression: pfeVal ? JSON.stringify(pfeVal) : undefined,
    expireAfterSeconds: typeof ttlVal === "number" ? ttlVal : undefined,
  };
}
