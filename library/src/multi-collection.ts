import * as v from "./schema.ts";
import type * as m from "mongodb";
import {
  type StoredDocument,
  toStoredDocument,
  toStoredFilter,
  toStringId,
} from "./stored-document.ts";
import { type ReturningPlan, returnInserted } from "./insert-returning.ts";
import { toMongoValidator } from "./validator.ts";
import { dbId, newId } from "./ids.ts";
import { sanitizeForMongoDB } from "./sanitizer.ts";
import type { OperatorFor } from "./update-operators.ts";
import {
  type DistinctField,
  type DistinctValue,
  type ProjectedShape,
  type ProjectionPath,
  refuseProjection,
  type ValidatedFindOptions as FindOptions,
} from "./typed-reads.ts";
import { createDotNotationSchema } from "./dot-notation.ts";
import {
  type GuardedFindOneAndUpdateOptions,
  type GuardedUpdateOptions,
  type TypedUpdateOneOptions,
  guardedFilter,
  guardedUpdateOps,
  guardedUpsertFilter,
  type GuardedWriteResult,
  upsertInsertFields,
} from "./guarded-write.ts";
import { ambientSessionCollection, getSessionContext } from "./session.ts";
import { refuseServerJavaScript } from "./server-javascript.ts";
import { COMPUTED_ROOT } from "./computed-guard.ts";
import { maintainedCollection } from "./computed-maintenance.ts";
import {
  type DriverCollectionOptions,
  PRIMARY,
  type ReadOptions,
  type ReadPreferenceInput,
  readingCollection,
  readOpts,
  type WithReadPreferenceInput,
} from "./read-preference.ts";
import {
  aggregateThrough,
  findOneThrough,
  findThrough,
} from "./request-context.ts";
import type { FlatType } from "../types/flat.ts";
import type { Db } from "./mongodb.ts";
import { ensureValidator } from "./utils/ensure-validator.ts";
import { withDatabaseDdlLock } from "./ddl-lock.ts";
import type { MultiCollectionModel } from "./multi-collection-model.ts";
import { retryOnWriteConflict } from "./utils/retry.ts";
import {
  createMetadataSchemas,
  createMultiCollectionInfo,
  multiCollectionInstanceExists,
} from "./migration/multicollection-registry.ts";
import { getLastAppliedMigration } from "./migration/state.ts";
import { applyMultiCollectionIndexes } from "./indexes-applier.ts";
import {
  normalizeTypes,
  type ResolveTypes,
  type TypeInput,
} from "./type-definition.ts";
import { isSchemaManaged } from "./runtime-config.ts";
import { createLogger } from "./utils/logger.ts";
import { type Page, warnSkippedInvalid } from "./page.ts";
import { parseStored } from "./validation-error.ts";
import {
  assertSortCrossesNoArray,
  assertSortResolvableBeforePipeline,
  buildCursorLadderBranches,
  buildExprCursorFilter,
  buildSortMachinery,
  buildSortPaginateStages,
  composeCursorQuery,
  composeCursorStageMatch,
  countingPipeline,
  normalizePaginateSort,
  pageBatchSize,
  type SortMachinery,
} from "./paginate-sort.ts";
import { assertLetDoesNotShadowJoinBinding } from "./stage-builder.ts";
import {
  createOperationTracer,
  filterKeys,
  type OpContext,
  registerClientTelemetry,
  TELEMETRY_ATTRIBUTES as TA,
  type TelemetryOptions,
  traced,
} from "./telemetry.ts";

const log = createLogger("multi-collection");

// Structural fields that always exist on every stored/derived doc — their
// cursor rungs stay raw comparisons (no null branch). `_ulid` is derived from
// `_id` by naturalIdSort, so it always exists too.
const NON_NULLABLE_SORT_FIELDS: ReadonlySet<string> = new Set([
  "_id",
  "_ulid",
  "_type",
]);

// Re-export dbId and refId for backwards compatibility
export { dbId, refId } from "./ids.ts";

type CollectionOptions = {
  /** Refuse a `deleteMany` or `deleteAny` whose filter is empty or only holds undefined values (default: true) */
  safeDelete?: boolean;
  enableWatching?: boolean;
  /** How to handle undefined values in updates: 'remove' | 'ignore' | 'error' */
  undefinedBehavior?: "remove" | "ignore" | "error";
  /**
   * Override global schema management for this collection
   * - "auto": Apply validators/indexes automatically
   * - "managed": Skip auto-apply (migrations handle this)
   * - "inherit": Use global runtime config (default)
   */
  schemaManagement?: "auto" | "managed" | "inherit";
  /** Opt-in OpenTelemetry tracing for this collection's operations. */
  telemetry?: TelemetryOptions;
  /** Forward `$where`, `$function` and `$accumulator`, refused by default with a `ServerJavaScriptError`. */
  allowServerJavaScript?: boolean;
};

// Mirrors the runtime `{ _id: dbId(key), ...fields }`: an element's own `_id`
// replaces the default. Intersecting both instead infers `_id: never`.
type IdSchema<TFields> = "_id" extends keyof TFields
  ? TFields["_id"]
  : ReturnType<typeof dbId>;

type LiteralMessage = v.ErrorMessage<v.LiteralIssue> | undefined;
type ObjectMessage = v.ErrorMessage<v.ObjectIssue> | undefined;

type AnySchema = v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>;
type MultiCollectionSchema = Record<string, Record<string, AnySchema>>;

type Elements<T extends MultiCollectionSchema> = {
  [key in keyof T]: {
    _id: IdSchema<T[key]>;
    _type: v.LiteralSchema<key, LiteralMessage>;
  } & Omit<T[key], "_id">;
}[keyof T];

type OutputElementSchema<
  T extends MultiCollectionSchema,
  K extends keyof T,
> = v.ObjectSchema<
  {
    _id: IdSchema<T[K]>;
    _type: v.LiteralSchema<K, LiteralMessage>;
  } & Omit<T[K], "_id">,
  ObjectMessage
>;

type ElementSchema<
  T extends MultiCollectionSchema,
  K extends keyof T,
> = v.ObjectSchema<
  {
    _id: IdSchema<T[K]>;
  } & Omit<T[K], "_id">,
  ObjectMessage
>;

/** Insert input: `_id` is minted when omitted. */
type InsertDoc<T extends MultiCollectionSchema, K extends keyof T> = Omit<
  v.InferInput<ElementSchema<T, K>>,
  "_id"
> & { _id?: string };

type MultiSchema<T extends MultiCollectionSchema> = Elements<T>;

/**
 * Type helper to allow field removal with removeField()
 * Makes all fields accept either their original type or a symbol (for removeField())
 * Recursively applies to nested objects
 */
type DeepWithRemovable<T> =
  T extends Record<string, unknown>
    ? {
        [K in keyof T]:
          | DeepWithRemovable<T[K]>
          | symbol
          | OperatorFor<NonNullable<T[K]>>;
      }
    : T;

type WithRemovable<T> = {
  [K in keyof T]:
    | DeepWithRemovable<T[K]>
    | symbol
    | OperatorFor<NonNullable<T[K]>>;
};

import type { AggregationStage } from "./types.ts";
type StageBuilder<T extends MultiCollectionSchema> = {
  match: <E extends keyof T>(
    key: E,
    filter: Record<string, unknown>,
  ) => AggregationStage;
  unwind: <E extends keyof T>(key: E, field: string) => AggregationStage;
  lookup: <E extends keyof T>(
    key: E,
    localField: string,
    foreignField: string,
    asOrOptions?:
      | string
      | {
          as?: string;
          pipeline?: (stage: StageBuilder<T>) => AggregationStage[];
          let?: Record<string, unknown>;
        },
  ) => AggregationStage;
  /**
   * Lookup without _type constraint - useful for polymorphic references
   * where the ID prefix (e.g., "collaborator:xxx") already guarantees uniqueness.
   * Returns documents from any type in the collection.
   */
  anyLookup: (
    localField: string,
    foreignField: string,
    asOrOptions?:
      | string
      | {
          as?: string;
          pipeline?: (stage: StageBuilder<T>) => AggregationStage[];
          let?: Record<string, unknown>;
        },
  ) => AggregationStage;
  /**
   * Lookup into an external collection (outside this multi-collection).
   * Useful for joining with other MongoDB collections or other multi-collections.
   */
  externalLookup: (
    fromCollection: string,
    localField: string,
    foreignField: string,
    asOrOptions?:
      | string
      | {
          as?: string;
          pipeline?: AggregationStage[];
          let?: Record<string, unknown>;
        },
  ) => AggregationStage;
  project: (
    projection: Record<string, 1 | 0 | string | Record<string, unknown>>,
  ) => AggregationStage;
  addFields: (fields: Record<string, unknown>) => AggregationStage;
  group: (grouping: Record<string, unknown>) => AggregationStage;
  sort: (sort: Record<string, 1 | -1>) => AggregationStage;
  limit: (limit: number) => AggregationStage;
  skip: (skip: number) => AggregationStage;
};

/**
 * First `$match` of a `lookup` sub-pipeline: the `_type` constant as a query
 * operator, nothing else. The join key itself is the lookup's own
 * `localField` / `foreignField`. Measured on Mongo 8 with 6000 rows against
 * 20000: two `let` + `$expr` joins on one row, one of them on an absent local
 * field, ran over 15 s where this form runs in 0.4 s, and this form matches an
 * array local value element by element where `$expr` matches nothing.
 * `$$localValue` stays bound for user sub-pipeline stages that read it.
 */
function lookupBaseMatch(typeName: string): AggregationStage {
  return { $match: { _type: typeName } };
}

/**
 * The stage builder handed to `aggregate()` and to `paginate`'s
 * `pipeline`/`sortPipeline` callbacks. ONE factory for both call sites —
 * this used to live as two wholesale copies (one in paginate, one in
 * aggregate) that could only drift apart; the lookup `$expr`/partial-index
 * fix had to be applied to each copy separately.
 */
function createMultiStageBuilder<T extends MultiCollectionSchema>(
  collectionName: string,
): StageBuilder<T> {
  const stage: StageBuilder<T> = {
    match: (key, filter) => ({
      $match: guardedFilter({ _type: key as string }, filter),
    }),
    unwind: (_key, field) => ({
      $unwind: `$${field}`,
    }),
    lookup: (lookupKey, localField, foreignField, asOrOptions) => {
      // Simple case: string parameter is the 'as' field name
      // Automatically filter by _type for multi-collection support
      if (typeof asOrOptions === "string") {
        return {
          $lookup: {
            from: collectionName,
            localField,
            foreignField,
            let: { localValue: `$${localField}` },
            pipeline: [lookupBaseMatch(lookupKey as string)],
            as: asOrOptions,
          },
        };
      }

      // Advanced case: object with options
      const options = asOrOptions || {};
      const as = options.as || localField;
      assertLetDoesNotShadowJoinBinding(options.let);

      // Build the lookup with automatic _type filter. The join binding
      // is spread LAST so it can never be shadowed.
      const lookupStage: Record<string, unknown> = {
        from: collectionName,
        localField,
        foreignField,
        let: { ...(options.let || {}), localValue: `$${localField}` },
        as,
      };

      // Build pipeline: start with _type match, then add user pipeline if provided
      const basePipeline: AggregationStage[] = [
        lookupBaseMatch(lookupKey as string),
      ];

      // Add user-provided pipeline stages after the base filter
      if (options.pipeline) {
        const userPipeline = options.pipeline(stage);
        basePipeline.push(...userPipeline);
      }

      lookupStage.pipeline = basePipeline;

      return { $lookup: lookupStage };
    },
    anyLookup: (localField, foreignField, asOrOptions) => {
      // Simple case: string parameter is the 'as' field name
      // No _type filter - matches any document type
      if (typeof asOrOptions === "string") {
        return {
          $lookup: {
            from: collectionName,
            localField,
            foreignField,
            as: asOrOptions,
          },
        };
      }

      // Advanced case: object with options
      const anyLookupOptions = asOrOptions || {};
      const as = anyLookupOptions.as || localField;
      const anyLookupStage: Record<string, unknown> = {
        from: collectionName,
        localField,
        foreignField,
        as,
      };

      // Add let variables if provided
      if (anyLookupOptions.let) {
        anyLookupStage.let = anyLookupOptions.let;
      }

      // Add pipeline if provided (execute the builder function)
      if (anyLookupOptions.pipeline) {
        anyLookupStage.pipeline = anyLookupOptions.pipeline(stage);
      }

      return { $lookup: anyLookupStage };
    },
    externalLookup: (fromCollection, localField, foreignField, asOrOptions) => {
      // Simple case: string parameter is the 'as' field name
      if (typeof asOrOptions === "string") {
        return {
          $lookup: {
            from: fromCollection,
            localField,
            foreignField,
            as: asOrOptions,
          },
        };
      }

      // Advanced case: object with options
      const extLookupOptions = asOrOptions || {};
      const as = extLookupOptions.as || localField;
      const extLookupStage: Record<string, unknown> = {
        from: fromCollection,
        localField,
        foreignField,
        as,
      };

      // Add let variables if provided
      if (extLookupOptions.let) {
        extLookupStage.let = extLookupOptions.let;
      }

      // Add pipeline if provided (raw pipeline, not using StageBuilder)
      if (extLookupOptions.pipeline) {
        extLookupStage.pipeline = extLookupOptions.pipeline;
      }

      return { $lookup: extLookupStage };
    },
    project: (projection) => ({
      $project: projection,
    }),
    addFields: (fields) => ({
      $addFields: fields,
    }),
    group: (grouping) => ({
      $group: grouping,
    }),
    sort: (sort) => ({
      $sort: sort,
    }),
    limit: (limit) => ({
      $limit: limit,
    }),
    skip: (skip) => ({
      $skip: skip,
    }),
  };
  return stage;
}

type Input<T extends MultiCollectionSchema> = v.InferInput<
  v.UnionSchema<[v.ObjectSchema<MultiSchema<T>, ObjectMessage>], undefined>
>;
type Output<T extends MultiCollectionSchema> = v.InferOutput<
  v.UnionSchema<[v.ObjectSchema<MultiSchema<T>, ObjectMessage>], undefined>
>;

/**
 * Type helper to extract union members that match specific _type values
 * This creates a proper discriminated union based on _type by distributing over K
 */
type ExtractByType<
  T extends MultiCollectionSchema,
  K extends keyof T,
> = K extends K ? v.InferOutput<OutputElementSchema<T, K>> : never;

export type MultiPaginateOptions<
  T extends MultiCollectionSchema,
  K extends keyof T,
  EN,
  R,
> = {
  limit?: number;
  afterId?: string;
  beforeId?: string;
  sort?: m.Sort | m.SortDirection;
  /** Pipeline stages to execute server-side before pagination (lookups, addFields, etc.) */
  pipeline?: (stage: StageBuilder<T>) => AggregationStage[];
  /**
   * Stages that run BEFORE the cursor match and the `$sort`, so `sort`
   * may reference fields they compute (e.g. sort by a `$lookup`ed
   * document's field). Unlike `pipeline` (which runs after the sort,
   * lazily over ~`limit` docs), these stages run over the whole filtered
   * set: keep them lean (join just what the sort needs). Fields they
   * add survive into the returned docs. Sort keys must be scalar
   * (`$first` a lookup result before sorting on it).
   */
  sortPipeline?: (stage: StageBuilder<T>) => AggregationStage[];
  prepare?: (doc: ExtractByType<T, K>) => Promise<EN> | EN;
  filter?: (doc: EN) => Promise<boolean> | boolean;
  format?: (doc: EN) => Promise<R> | R;
  /** Skip the countDocuments call(s); total/position will be undefined. */
  skipTotal?: boolean;
  /** Fetch one extra document to set hasMore cheaply; the extra row is dropped. */
  peek?: boolean;
  /** Overrides the collection's read preference; ignored inside a transaction. */
  readPreference?: ReadPreferenceInput;
  /**
   * Index to use (name or key spec), passed to the page read and to every
   * count unless `countHint` is set. Not to the anchor lookup by `_id`.
   */
  hint?: m.Hint;
  /**
   * Index for the counts (`total`, `position`) instead of `hint`, when the
   * filter's index differs from the sort's. Defaults to `hint`.
   */
  countHint?: m.Hint;
};

/**
 * Type representing the enhanced MongoDB collection for storing multiple document types
 * @template T - Record mapping document type names to their schemas
 */
type MultiCollectionResult<T extends MultiCollectionSchema> = {
  withSession: Awaited<ReturnType<typeof getSessionContext>>["withSession"];
  /**
   * The driver collection, for what the typed API does not cover (change
   * streams, exotic pipelines). It skips validation and the `_type` guard,
   * but its operations still join the ambient `withSession` transaction;
   * see {@link ambientSessionCollection}.
   */
  readonly collection: m.Collection<StoredDocument>;
  insertOne<E extends keyof T>(key: E, doc: InsertDoc<T, E>): Promise<string>;
  /**
   * Inserts like `insertOne` and returns the document as `getById` would read
   * it, without the read. A type with computed fields is read back, since its
   * computed values are filled while it is written.
   */
  insertOneReturning<E extends keyof T>(
    key: E,
    doc: InsertDoc<T, E>,
  ): Promise<v.InferOutput<OutputElementSchema<T, E>>>;
  insertMany<E extends keyof T>(
    key: E,
    docs: InsertDoc<T, E>[],
  ): Promise<string[]>;
  /**
   * Inserts like `insertMany` and returns the documents, in input order, as
   * `getById` would read them: no read, except one `$in` read back for a type
   * with computed fields.
   */
  insertManyReturning<E extends keyof T>(
    key: E,
    docs: InsertDoc<T, E>[],
  ): Promise<v.InferOutput<OutputElementSchema<T, E>>[]>;
  getById<E extends keyof T>(
    key: E,
    id: string,
    options?: ReadOptions,
  ): Promise<v.InferOutput<OutputElementSchema<T, E>>>;
  findOne<E extends keyof T>(
    key: E,
    filter: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    options?: ReadOptions,
  ): Promise<v.InferOutput<OutputElementSchema<T, E>> | null>;
  /**
   * Every `key` document matching `filter`, validated. A `projection` is
   * refused: a projected document fails validation, so it would be dropped;
   * use {@link MultiCollectionResult.findProject}.
   */
  find<E extends keyof T>(
    key: E,
    filter?: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    options?: FindOptions,
  ): Promise<v.InferOutput<OutputElementSchema<T, E>>[]>;
  /**
   * Projected read: only the listed fields or dot paths, plus `_id` and
   * `_type`, in their nested shape. The documents are partial, so they are
   * not validated.
   *
   * @example
   * ```typescript
   * const rows = await catalog.findProject("product", ["name", "meta.color"]);
   * // rows: { _id, _type, name, meta: { color } }[]
   * ```
   */
  findProject<
    E extends keyof T,
    P extends ProjectionPath<v.InferOutput<OutputElementSchema<T, E>>>,
  >(
    key: E,
    fields: readonly P[],
    filter?: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    options?: FindOptions,
  ): Promise<
    ProjectedShape<
      v.InferOutput<OutputElementSchema<T, E>>,
      P | "_id" | "_type"
    >[]
  >;
  /**
   * The distinct values of `field` (a dot path) across the `key` documents
   * matching `filter`; an array field contributes each of its items. The
   * values are returned as stored, not validated.
   *
   * @example
   * ```typescript
   * const tags = await catalog.distinct("product", "tags", { active: true });
   * ```
   */
  distinct<
    E extends keyof T,
    F extends DistinctField<v.InferOutput<OutputElementSchema<T, E>>>,
  >(
    key: E,
    field: F,
    filter?: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    options?: WithReadPreferenceInput<m.DistinctOptions>,
  ): Promise<DistinctValue<v.InferOutput<OutputElementSchema<T, E>>, F>[]>;
  /**
   * Find the first document matching a cross-type filter — no `_type`
   * constraint injected. Symmetric to `deleteAny` ; useful when the
   * caller branches on `_type` inside the filter (e.g. polymorphic
   * existence check with a `$or` across distinct types).
   *
   * Returns `null` if no doc matches. The result is validated against the
   * union schema and typed as the union of all element shapes.
   */
  findOneAny(
    filter: m.Filter<Input<T>>,
    options?: ReadOptions,
  ): Promise<Output<T> | null>;
  /**
   * Find all documents matching a cross-type filter — no `_type` constraint
   * injected. Symmetric to `deleteAny`. Each result is validated against
   * the union schema ; invalid docs are silently dropped (same posture as
   * `find`).
   */
  findAny(
    filter: m.Filter<Input<T>>,
    options?: FindOptions,
  ): Promise<Output<T>[]>;
  paginate<E extends keyof T, EN = ExtractByType<T, E>, R = EN>(
    key: E,
    filter?: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    options?: MultiPaginateOptions<T, E, EN, R>,
  ): Promise<Page<R>>;
  /**
   * Cross-pagination: paginate across multiple types simultaneously.
   * Documents from all specified types are merged and sorted together.
   *
   * @example
   * ```typescript
   * // Paginate collaborators and visitors together
   * const result = await catalog.paginate(
   *   ["collaborator", "visitor"],
   *   { active: true },
   *   { limit: 10, sort: { createdAt: -1 } }
   * );
   * // result.data is (Collaborator | Visitor)[]
   *
   * // With naturalIdSort to sort by ULID creation time (ignoring type prefix)
   * const result2 = await catalog.paginate(
   *   ["collaborator", "visitor"],
   *   {},
   *   { naturalIdSort: true }
   * );
   * ```
   */
  paginate<E extends (keyof T)[], EN = ExtractByType<T, E[number]>, R = EN>(
    keys: E,
    filter?: m.Filter<v.InferInput<OutputElementSchema<T, E[number]>>>,
    options?: MultiPaginateOptions<T, E[number], EN, R> & {
      /**
       * When true, sorts by the ULID part of _id (after the type prefix),
       * giving chronological ordering across different types.
       * Only applies when sort includes _id or when using default sort.
       * Incompatible with `sortPipeline`.
       */
      naturalIdSort?: boolean;
    },
  ): Promise<Page<R>>;
  countDocuments<E extends keyof T>(
    key: E,
    filter?: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    options?: WithReadPreferenceInput<m.CountDocumentsOptions>,
  ): Promise<number>;
  deleteId<E extends keyof T>(key: E, id: string): Promise<number>;
  deleteIds<E extends keyof T>(key: E, ids: string[]): Promise<number>;
  deleteMany<E extends keyof T>(
    key: E,
    filter: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
  ): Promise<number>;
  deleteAny(filter: m.Filter<Input<T>>): Promise<number>;
  updateOne<E extends keyof T>(
    key: E,
    id: string,
    doc: Omit<
      WithRemovable<Partial<FlatType<v.InferInput<ElementSchema<T, E>>>>>,
      "_id" | "type"
    >,
    options?: TypedUpdateOneOptions,
  ): Promise<number>;
  updateMany(
    operation: {
      [key in keyof T]?: {
        [id: string]: Omit<
          WithRemovable<Partial<FlatType<v.InferInput<ElementSchema<T, key>>>>>,
          "_id" | "type"
        >;
      };
    },
  ): Promise<number>;
  /**
   * Guarded single-document update of the first `key` document matching
   * `filter` — the guard is part of the atomic write. `max` bounds fields that
   * only move forward; `upsert` inserts when nothing matches, after validating
   * the document it would create. A miss is `matched: 0`, not an error.
   * Same contract as the scoped view's `updateWhere`.
   */
  updateWhere<E extends keyof T>(
    key: E,
    filter: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    doc: Omit<
      WithRemovable<Partial<FlatType<v.InferInput<ElementSchema<T, E>>>>>,
      "_id" | "type"
    >,
    options?: GuardedUpdateOptions<
      Omit<Partial<FlatType<v.InferInput<ElementSchema<T, E>>>>, "_id" | "type">
    >,
  ): Promise<GuardedWriteResult>;
  /**
   * Atomically update the first `key` document matching `filter` (the first
   * in `sort` order when given) and return it, before or after (the default)
   * the write; `null` on a miss. With `upsert`, a miss inserts the document
   * the filter, `setOnInsert` and `doc` describe, validated first, and
   * returns it. Same contract as the scoped view's `findOneAndUpdate`.
   */
  findOneAndUpdate<E extends keyof T>(
    key: E,
    filter: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
    doc: Omit<
      WithRemovable<Partial<FlatType<v.InferInput<ElementSchema<T, E>>>>>,
      "_id" | "type"
    >,
    options?: GuardedFindOneAndUpdateOptions<
      Omit<Partial<FlatType<v.InferInput<ElementSchema<T, E>>>>, "_id" | "type">
    >,
  ): Promise<v.InferOutput<OutputElementSchema<T, E>> | null>;
  aggregate<R extends m.Document = m.Document>(
    stageBuilder: (stage: StageBuilder<T>) => AggregationStage[],
    options?: ReadOptions,
  ): Promise<R[]>;
  drop(options: { force: true }): Promise<boolean>;
};

/**
 * Creates a single MongoDB collection that can store multiple document types with validation
 *
 * This function creates or updates a MongoDB collection that can store different document types
 * in a single collection while maintaining type safety and validation for each type.
 *
 * @param db - MongoDB database instance
 * @param collectionName - Name of the collection to create or use
 * @param model - MultiCollectionModel defining the schema
 * @param options - Additional options for the collection
 * @returns A Promise resolving to an enhanced MongoDB collection with multi-document-type support
 *
 * @example
 * ```typescript
 * const catalogModel = defineModel("catalog", {
 *   product: {
 *     name: v.string(),
 *     price: v.number(),
 *   },
 *   category: {
 *     name: v.string(),
 *   }
 * });
 *
 * const catalog = await multiCollection(db, "catalog_louvre", catalogModel);
 *
 * const categoryId = await catalog.insertOne("category", { name: "Electronics" });
 * await catalog.insertOne("product", { name: "Phone", price: 499, category: categoryId });
 * ```
 */
export async function multiCollection<const T extends MultiCollectionSchema>(
  db: Db,
  collectionName: string,
  model: T | MultiCollectionModel<T>,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<MultiCollectionResult<T>>;
export async function multiCollection<
  const I extends Record<string, TypeInput>,
>(
  db: Db,
  collectionName: string,
  model: I | MultiCollectionModel<I>,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<MultiCollectionResult<ResolveTypes<I>>>;
export async function multiCollection<const T extends MultiCollectionSchema>(
  db: Db,
  collectionName: string,
  model:
    | T
    | MultiCollectionModel<T>
    | Record<string, TypeInput>
    | MultiCollectionModel,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<MultiCollectionResult<T>> {
  const useModel =
    model &&
    (model as MultiCollectionModel).schema &&
    typeof (model as MultiCollectionModel).expose === "function";
  const normalized = normalizeTypes(
    useModel
      ? (model as MultiCollectionModel).schema
      : (model as Record<string, TypeInput>),
  );
  const collectionSchema = normalized.fields as T;
  const composites = normalized.indexes;

  const schemaWithId = Object.entries(collectionSchema).reduce(
    (acc, [key, value]) => {
      return {
        ...acc,
        [key]: {
          _id: dbId(key),
          _type: v.optional(v.literal(key), () => key),
          ...value,
        },
      };
    },
    {} as { [key in keyof T]: Elements<T> },
  );

  const schemaElements = Object.entries(schemaWithId).reduce(
    (acc, [key, value]) => {
      return {
        ...acc,
        [key]: v.object(value),
      };
    },
    {} as { [key in keyof T]: OutputElementSchema<T, key> },
  );

  const dotSchemaElements = Object.entries(schemaElements).reduce(
    (acc, [key, value]) => {
      return {
        ...acc,
        [key]: createDotNotationSchema(value),
      };
    },
    {} as Record<keyof T, AnySchema>,
  );

  const schema: v.GenericSchema<unknown, Output<T>> = v.union([
    ...Object.values(schemaElements),
  ]);

  const GUARDED_RESERVED_FIELDS = ["_id", "_type"] as const;

  function multiUpdateOps(
    operation: string,
    typeName: string,
    doc: Record<string, unknown>,
    max: Record<string, unknown> | undefined,
    setOnInsert: Record<string, unknown> | undefined,
    undefinedBehavior?: "remove" | "ignore" | "error",
  ) {
    for (const part of [doc, max, setOnInsert]) {
      if (!part) continue;
      for (const key of Object.keys(part)) {
        const root = key.split(".")[0];
        if ((GUARDED_RESERVED_FIELDS as readonly string[]).includes(root)) {
          throw new Error(
            `${operation}: "${root}" cannot be written — it is owned by the multi-collection`,
          );
        }
      }
    }
    const dotSchema = dotSchemaElements[typeName as keyof T];
    if (!dotSchema) throw new Error(`${operation}: unknown type "${typeName}"`);
    return guardedUpdateOps(
      operation,
      { root: schemaElements[typeName as keyof T], dot: dotSchema },
      doc,
      max,
      undefinedBehavior,
    );
  }

  /** The update, `_type`-guarded filter and upsert flag of `updateWhere` / `findOneAndUpdate`. */
  function guardedWrite(
    operation: string,
    typeName: string,
    filter: Record<string, unknown>,
    doc: Record<string, unknown>,
    options: GuardedUpdateOptions<Record<string, unknown>> | undefined,
  ) {
    const setOnInsert = options?.setOnInsert;
    const { ops, written, inserted } = multiUpdateOps(
      operation,
      typeName,
      doc,
      options?.max,
      setOnInsert,
    );
    const upsert = options?.upsert === true;
    if (upsert) {
      const onInsert = upsertInsertFields({
        insertSchema: schemaElements[typeName as keyof T],
        filter,
        values: inserted,
        setOnInsert,
        written,
        injected: (candidate) => ({
          _id: candidate._id ?? `${typeName}:${newId()}`,
        }),
        ignored: ["_type"],
      });
      if (Object.keys(onInsert).length > 0) ops.$setOnInsert = onInsert;
    }
    const owned = { _type: typeName };
    const guard = upsert
      ? guardedUpsertFilter(operation, owned, filter)
      : guardedFilter(owned, filter);
    return { ops, guard, upsert };
  }

  const opts: DriverCollectionOptions & CollectionOptions = {
    ...{
      safeDelete: true,
      undefinedBehavior: "remove", // Default behavior
    },
    ...options,
  };

  // MongoDB reads an undefined value as null: `{ tenantId: undefined }` would
  // delete every document without a tenantId. Unlike `collection`, a filter on
  // `_id` alone passes: it names its documents, and `deleteId` throws on a miss.
  function refuseEmptyDelete(filter: unknown): void {
    if (
      opts.safeDelete &&
      Object.values(toStoredFilter(filter)).every((it) => it === undefined)
    ) {
      throw new Error("Filter is empty");
    }
  }

  async function applyValidator() {
    const modelValidators = createMetadataSchemas();

    const validator = toMongoValidator(
      v.union([
        // User-defined types
        ...Object.entries(schemaWithId).map(([key, value]) => {
          return v.object({
            ...value,
            _type: v.literal(key as string),
          });
        }),
        ...(useModel ? modelValidators : []),
      ]),
    );

    await ensureValidator(db, collectionName, validator);
  }

  async function applyIndexes() {
    log.debug(`applyIndexes(${collectionName}): start`);
    await applyMultiCollectionIndexes(collection, schemaElements, {
      composites,
    });
    log.debug(`applyIndexes(${collectionName}): done`);
  }

  let sessionContext: Awaited<ReturnType<typeof getSessionContext>>;

  async function init() {
    log.debug(`init(${collectionName}): begin`);
    sessionContext = getSessionContext(db.client);

    // Determine if we should auto-apply schema and indexes
    const shouldAutoApply = (() => {
      // Local option takes precedence
      if (opts.schemaManagement === "auto") return true;
      if (opts.schemaManagement === "managed") return false;
      // Default to "inherit" - use global config
      return !isSchemaManaged();
    })();

    // Prevent add validator if a session is active
    const insideSession = !!sessionContext.getSession();
    log.debug(
      `init(${collectionName}): shouldAutoApply=${shouldAutoApply} insideSession=${insideSession} useModel=${useModel}`,
    );

    if (shouldAutoApply && !insideSession) {
      // Validator and indexes are one DDL block, serialised per database (see
      // ddl-lock.ts). The metadata step below stays OUTSIDE the lock on
      // purpose: it goes through other mongodbee collections, whose own
      // construction would take the same lock and deadlock.
      await withDatabaseDdlLock(db, async () => {
        await applyValidator();
        await applyIndexes();
      });

      // Auto-initialize metadata for multi-collection model (only in auto mode)
      // In managed mode, migrations handle metadata creation
      // Check if metadata already exists
      log.debug(`init(${collectionName}): check multiCollectionInstanceExists`);
      const exists = await multiCollectionInstanceExists(db, collectionName);
      log.debug(`init(${collectionName}): exists=${exists}`);

      if (!exists) {
        // Get the current migration version
        log.debug(`init(${collectionName}): getLastAppliedMigration`);
        const lastMigration = await getLastAppliedMigration(db);
        const currentMigrationId = lastMigration?.id || "current";
        log.debug(`init(${collectionName}): migrationId=${currentMigrationId}`);

        // Create metadata for this instance
        if (useModel) {
          log.debug(`init(${collectionName}): createMultiCollectionInfo`);
          await createMultiCollectionInfo(
            db,
            collectionName,
            (model as MultiCollectionModel<T>).name,
            currentMigrationId,
          );
          log.debug(`init(${collectionName}): createMultiCollectionInfo done`);
        }
      }
    }
    log.debug(`init(${collectionName}): end`);
  }

  const collection = refuseServerJavaScript(
    maintainedCollection(
      db,
      readingCollection<StoredDocument, typeof opts>(db, collectionName, opts),
      collectionName,
      Object.values(collectionSchema).some((fields) => COMPUTED_ROOT in fields),
    ),
    opts.allowServerJavaScript,
  );
  await init();

  const tele = createOperationTracer(opts.telemetry, {
    dbName: db.databaseName,
    collectionName,
    getSession: () => sessionContext.getSession(),
  });
  registerClientTelemetry(db.client, opts.telemetry);

  async function insertStored(
    key: keyof T,
    doc: { _id?: string },
  ): Promise<{ id: string; stored: Record<string, unknown> }> {
    const _id = doc._id ?? `${key as string}:${newId()}`;
    const schema = schemaElements[key];
    const validation = v.parse(schema, {
      ...doc,
      _id,
    });

    // Apply sanitization based on configuration
    const safeDoc = toStoredDocument(
      sanitizeForMongoDB(validation, {
        undefinedBehavior: opts.undefinedBehavior || "remove",
        deep: true,
      }),
    );

    const session = sessionContext.getSession();
    const result = await collection.insertOne(safeDoc, { session });
    if (!result.acknowledged) {
      throw new Error("Insert failed");
    }

    return {
      id: result.insertedId as unknown as string,
      stored: safeDoc as Record<string, unknown>,
    };
  }

  async function insertManyStored(
    key: keyof T,
    docs: readonly { _id?: string }[],
  ): Promise<{ ids: string[]; stored: Record<string, unknown>[] }> {
    // Validate each doc against the SPECIFIC element schema (as insertOne
    // does), not the whole union: the union would try every member per doc
    // (O(types) work) and, on failure, surface an aggregated cross-type error
    // instead of the precise one. Semantics are identical for valid input.
    const schema = schemaElements[key];
    const validation = docs.map((doc) => {
      const _id = doc._id ?? `${key as string}:${newId()}`;
      return v.parse(schema, {
        ...doc,
        _id,
      });
    });

    // Apply sanitization based on configuration
    const safeDocs = validation.map((doc) =>
      toStoredDocument(
        sanitizeForMongoDB(doc, {
          undefinedBehavior: opts.undefinedBehavior || "remove",
          deep: true,
        }),
      ),
    );

    const session = sessionContext.getSession();
    const result = await collection.insertMany(safeDocs, { session });
    if (!result.acknowledged) {
      throw new Error("Insert failed");
    }

    return {
      ids: Object.values(result.insertedIds) as unknown as string[],
      stored: safeDocs as Record<string, unknown>[],
    };
  }

  function returningPlan(
    key: keyof T,
    operation: string,
  ): ReturningPlan<never> {
    return {
      label: `${operation}(${key as string}) in "${collectionName}"`,
      computed: COMPUTED_ROOT in collectionSchema[key],
      decode: (doc) => parseStored(schemaElements[key], doc) as never,
      readBack: (ids) =>
        findThrough(
          collection,
          { _type: key as string, _id: { $in: ids.map(toStringId) } },
          undefined,
          { session: sessionContext.getSession() },
        ) as Promise<Record<string, unknown>[]>,
    };
  }

  return {
    withSession: sessionContext!.withSession,
    collection: ambientSessionCollection(collection),
    async insertOne(key, doc) {
      const run = async () => (await insertStored(key, doc)).id;
      return traced(
        tele,
        "insertOne",
        () => ({ [TA.DOC_TYPE]: String(key) }),
        run,
        () => ({ [TA.INSERTED_COUNT]: 1 }),
      );
    },
    async insertOneReturning(key, doc) {
      const run = async () => {
        const { id, stored } = await insertStored(key, doc);
        const [returned] = await returnInserted(
          returningPlan(key, "insertOneReturning"),
          { ids: [id], stored: [stored] },
        );
        return returned;
      };
      return traced(
        tele,
        "insertOne",
        () => ({ [TA.DOC_TYPE]: String(key) }),
        run,
        () => ({ [TA.INSERTED_COUNT]: 1 }),
      );
    },
    async insertMany(key, docs) {
      const run = async () => (await insertManyStored(key, docs)).ids;
      return traced(
        tele,
        "insertMany",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.BATCH_SIZE]: docs.length,
        }),
        run,
        (ids) => ({ [TA.INSERTED_COUNT]: ids.length }),
      );
    },
    async insertManyReturning(key, docs) {
      const run = async () =>
        await returnInserted(
          returningPlan(key, "insertManyReturning"),
          await insertManyStored(key, docs),
        );
      return traced(
        tele,
        "insertMany",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.BATCH_SIZE]: docs.length,
        }),
        run,
        (inserted) => ({ [TA.INSERTED_COUNT]: inserted.length }),
      );
    },
    async getById(key, id, options?) {
      const run = async () => {
        const session = sessionContext.getSession();
        const result = await findOneThrough(
          collection,
          { $and: [{ _type: key as string }, { _id: toStringId(id) }] },
          options,
          readOpts(session, options),
        );

        if (!result) {
          throw new Error("No element found");
        }

        return parseStored(schemaElements[key], result);
      };
      return traced(
        tele,
        "getById",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: "_id",
        }),
        run,
      );
    },
    async findOne(key, filter, options?) {
      const run = async () => {
        const session = sessionContext.getSession();
        const result = await findOneThrough(
          collection,
          { $and: [{ _type: key as string }, toStoredFilter(filter)] },
          options,
          readOpts(session, options),
        );

        if (!result) {
          return null;
        }

        return parseStored(schemaElements[key], result);
      };
      return traced(
        tele,
        "findOne",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
      );
    },
    async find(key, filter, options) {
      const run = async () => {
        refuseProjection("find", options, "findProject(type, fields)");
        const typeChecker = {
          _type: key as string,
        };

        const session = sessionContext.getSession();
        const result = await findThrough(
          collection,
          {
            $and:
              filter === undefined
                ? [typeChecker]
                : [typeChecker, toStoredFilter(filter)],
          },
          options,
          readOpts(session, options),
        );

        const output: v.InferOutput<OutputElementSchema<T, typeof key>>[] = [];
        for (const item of result) {
          const parsed = v.safeParse(schemaElements[key], item);
          if (parsed.success) output.push(parsed.output);
        }
        warnSkippedInvalid(
          log,
          collectionName,
          result.length - output.length,
          "find",
        );
        return output;
      };
      return traced(
        tele,
        "find",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
        (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
      );
    },
    async findProject<
      E extends keyof T,
      P extends ProjectionPath<v.InferOutput<OutputElementSchema<T, E>>>,
    >(
      key: E,
      fields: readonly P[],
      filter?: m.Filter<v.InferInput<OutputElementSchema<T, E>>>,
      options?: FindOptions,
    ) {
      const run = async () => {
        const projection: Record<string, 1> = { _id: 1, _type: 1 };
        for (const field of fields) projection[field as string] = 1;
        const conditions: Record<string, unknown>[] = [
          { _type: key as string },
        ];
        if (filter !== undefined) conditions.push(toStoredFilter(filter));
        const session = sessionContext.getSession();
        const rows = await findThrough(
          collection,
          { $and: conditions },
          { ...options, projection },
          { ...readOpts(session, options), projection },
        );
        return rows as unknown as ProjectedShape<
          v.InferOutput<OutputElementSchema<T, E>>,
          P | "_id" | "_type"
        >[];
      };
      return traced(
        tele,
        "findProject",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
        (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
      );
    },
    distinct(key, field, filter, options) {
      const run = async () => {
        const conditions: Record<string, unknown>[] = [
          { _type: key as string },
        ];
        if (filter !== undefined) conditions.push(toStoredFilter(filter));
        const session = sessionContext.getSession();
        const values = await collection.distinct(
          field,
          { $and: conditions },
          readOpts(session, options),
        );
        return values as never[];
      };
      return traced(
        tele,
        "distinct",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
        (values) => ({ [TA.RETURNED_ROWS]: values.length }),
      );
    },
    async paginate<K extends keyof T, EN = ExtractByType<T, K>, R = EN>(
      keyOrKeys: K | K[],
      filter?: unknown,
      options?: MultiPaginateOptions<T, K, EN, R> & {
        naturalIdSort?: boolean;
      },
    ): Promise<Page<R>> {
      const run = async () => {
        const { skipTotal = false, peek = false } = options || {};
        const requestedLimit = options?.limit ?? 100;
        let limit = peek ? requestedLimit + 1 : requestedLimit;
        let {
          afterId,
          beforeId,
          sort,
          naturalIdSort,
          pipeline: pipelineBuilder,
          sortPipeline: sortPipelineBuilder,
          prepare,
          filter: customFilter,
          format,
        } = options || {};
        // Both features rewrite how the sort key is produced; combining them
        // is untested territory — refuse rather than risk a silent bad order.
        if (sortPipelineBuilder && naturalIdSort) {
          throw new Error(
            "paginate: `naturalIdSort` and `sortPipeline` cannot be combined",
          );
        }
        const session = sessionContext.getSession();
        const readOptions = readOpts(
          session,
          options?.readPreference
            ? { readPreference: options.readPreference }
            : undefined,
        );
        const scanOptions =
          options?.hint === undefined
            ? readOptions
            : { ...readOptions, hint: options.hint };
        const countOptions =
          options?.countHint === undefined
            ? scanOptions
            : { ...readOptions, hint: options.countHint };

        const keys: K[] = Array.isArray(keyOrKeys) ? keyOrKeys : [keyOrKeys];
        const parseRow = (row: StoredDocument) => {
          const type = keys.find((key) => key === row._type);
          if (type === undefined) return undefined;
          const parsed = v.safeParse(schemaElements[type], row);
          return parsed.success
            ? (parsed.output as ExtractByType<T, K>)
            : undefined;
        };

        // Build type checker: single type or $in for multiple types
        const typeChecker =
          keys.length === 1
            ? { _type: keys[0] as string }
            : { _type: { $in: keys as string[] } };

        // Build the base query with type filter
        const baseQuery =
          filter === undefined
            ? [typeChecker]
            : [typeChecker, toStoredFilter(filter)];
        let query: Record<string, unknown> = { $and: baseQuery };

        // Normalize sort + direction-following `_id` tie-break (see
        // normalizePaginateSort for why the tie-break is not a fixed `1`).
        const sortObj = normalizePaginateSort(sort);

        // For naturalIdSort, replace _id with _ulid in sort (extracts ULID part after "type:")
        // This gives chronological ordering across different types.
        // SINGLE-type naturalIdSort is exactly the `_id` sort: every _id of
        // one type shares the `${type}:` prefix, and comparing `P+x` with
        // `P+y` is comparing `x` with `y`, so sorting by the extracted
        // suffix cannot reorder anything. Skipping the rewrite spares the
        // computed-field pipeline that $addFields + blocking-sorts the WHOLE
        // filtered set on every page (measured at 10k docs, page of 25:
        // 10 000 docsExamined + hasSortStage per page) and lets the walk use
        // the find path like any `_id` sort.
        const useNaturalIdSort =
          Boolean(naturalIdSort) && "_id" in sortObj && keys.length > 1;
        const effectiveSortObj = useNaturalIdSort
          ? (Object.fromEntries(
              Object.entries(sortObj).map(([k, v]) => [
                k === "_id" ? "_ulid" : k,
                v,
              ]),
            ) as Record<string, 1 | -1>)
          : sortObj;
        // `_ulid` is a SUBSTRING of `_id` and not unique across types: two
        // types can carry the same suffix (custom ids are legal). `$sort`
        // over the tie is unstable AND the cursor rung `{_ulid: {$gt: v}}`
        // skips equals entirely — a 5-doc walk with twin suffixes returned 3
        // (measured). Re-append `_id` (which embeds the type, so it is a
        // total order) as the final tie-break, following `_ulid`'s direction.
        if (useNaturalIdSort) {
          effectiveSortObj._id = effectiveSortObj._ulid;
        }

        // Update sort to include _id tie-breaker (or _ulid for naturalIdSort)
        sort = effectiveSortObj;

        // Helper to extract ULID part from an ID (after "type:")
        const extractUlid = (id: string): string => {
          const colonIndex = id.indexOf(":");
          return colonIndex >= 0 ? id.substring(colonIndex + 1) : id;
        };

        // Resolve the anchor and build the flat cursor DNF branches — see
        // paginate-sort.ts for the null-boundary and rooted-$or reasoning.
        // The anchor is enriched with `_ulid` when naturalIdSort rewired the
        // sort to it, so the generic ladder covers that path too.
        const buildCursorBranches = async (
          anchorId: string,
          direction: "after" | "before",
        ): Promise<Record<string, unknown>[] | null> => {
          const anchorDoc = await collection.findOne(
            { _id: toStringId(anchorId) },
            readOptions,
          );
          if (!anchorDoc) return null;
          const enrichedAnchorDoc = useNaturalIdSort
            ? { ...anchorDoc, _ulid: extractUlid(anchorId) }
            : anchorDoc;
          return buildCursorLadderBranches({
            sortObj: effectiveSortObj,
            anchorDoc: enrichedAnchorDoc as Record<string, unknown>,
            direction,
            nonNullable: NON_NULLABLE_SORT_FIELDS,
          });
        };

        // Helper to validate ID format matches one of the allowed types
        const isValidIdForTypes = (
          id: string,
          allowedTypes: (keyof T)[],
        ): boolean => {
          return allowedTypes.some((type) =>
            id.startsWith(`${type as string}:`),
          );
        };

        const createStageBuilder = () =>
          createMultiStageBuilder<T>(collectionName);

        // Build cursor - use aggregate if pipeline is provided or naturalIdSort is enabled
        let cursor:
          | m.FindCursor<StoredDocument>
          | m.AggregationCursor<StoredDocument>;

        // Stage to extract ULID part from _id for natural sorting across types
        const ulidExtractStage: AggregationStage = {
          $addFields: {
            _ulid: {
              $substr: [
                "$_id",
                { $add: [{ $indexOfCP: ["$_id", ":"] }, 1] },
                -1,
              ],
            },
          },
        };

        // Build user pipelines once — used both for the data fetch
        // below AND for the counts (so `total` reflects docs
        // that survive the pipeline's $match stages, not just the
        // base type filter).
        const userPipeline = pipelineBuilder
          ? pipelineBuilder(createStageBuilder())
          : [];
        const sortStages = sortPipelineBuilder
          ? sortPipelineBuilder(createStageBuilder())
          : [];
        assertSortResolvableBeforePipeline(
          Object.keys(sortObj),
          sortStages,
          userPipeline,
        );
        assertSortCrossesNoArray(
          Object.keys(sortObj),
          keys.map((key) => schemaElements[key]),
          // Without a sortPipeline, this surface sorts after `pipeline`.
          sortStages.length > 0 ? sortStages : userPipeline,
        );
        const sortMachinery =
          sortStages.length > 0 ? buildSortMachinery(sortObj) : null;

        // Resolve the cursor anchor THROUGH the sort pipeline: the sort key
        // may only exist after those stages run (e.g. a $lookup'ed field), so
        // a raw findOne would yield `undefined` anchor values and a cursor
        // that restarts at page 1. Fail loud on a missing/dropped anchor —
        // this API is new, no silent page-1 restart to preserve.
        const resolveSortAnchor = async (
          anchorId: string,
          label: "afterId" | "beforeId",
        ): Promise<Record<string, unknown>> => {
          const rows = await collection
            .aggregate(
              [
                { $match: { _id: toStringId(anchorId) } },
                ...sortStages,
                { $limit: 1 },
              ],
              readOptions,
            )
            .toArray();
          if (rows[0]) return rows[0] as Record<string, unknown>;
          const exists = await collection.findOne(
            { _id: toStringId(anchorId) },
            readOptions,
          );
          throw new Error(
            exists
              ? `paginate: ${label} was dropped by \`sortPipeline\` — cannot ` +
                  `anchor the page (the anchor must survive the sort pipeline)`
              : `paginate: ${label} was not found — cannot anchor the page`,
          );
        };

        // Add pagination filters. The find path composes the cursor DNF as a
        // ROOTED $or with the base folded per branch (see composeCursorQuery);
        // the naturalIdSort path keeps the branches as a staged $match that
        // runs AFTER `ulidExtractStage` (the cursor references `_ulid`). With
        // a sortPipeline, the cursor is instead an $expr ladder over the
        // hidden normalized sort keys (see paginate-sort.ts) — query
        // operators would silently drop docs whose sort key is missing.
        // Anchor-not-found is a DIVERGENT contract, deliberately: a ghost
        // anchor with a valid type prefix silently RESTARTS (page 1 /
        // last page) like `collection`, while scopedMultiCollection throws
        // and the sortPipeline path throws on every surface. Pinned by
        // paginate-anchor-not-found.test — see there before changing this.
        let cursorBranches: Record<string, unknown>[] | null = null;
        let exprCursor: AggregationStage | null = null;

        if (afterId) {
          if (!isValidIdForTypes(afterId, keys)) {
            const typesStr = keys.map((k) => String(k)).join(", ");
            throw new Error(`Invalid afterId format for type(s) ${typesStr}`);
          }
          if (sortMachinery) {
            const anchor = await resolveSortAnchor(afterId, "afterId");
            exprCursor = buildExprCursorFilter(sortMachinery, anchor, "after");
          } else {
            cursorBranches = await buildCursorBranches(afterId, "after");
            if (cursorBranches) {
              query = composeCursorQuery(baseQuery, cursorBranches);
            }
          }
        } else if (beforeId) {
          if (!isValidIdForTypes(beforeId, keys)) {
            const typesStr = keys.map((k) => String(k)).join(", ");
            throw new Error(`Invalid beforeId format for type(s) ${typesStr}`);
          }
          if (sortMachinery) {
            const anchor = await resolveSortAnchor(beforeId, "beforeId");
            exprCursor = buildExprCursorFilter(sortMachinery, anchor, "before");
          } else {
            cursorBranches = await buildCursorBranches(beforeId, "before");
            if (cursorBranches) {
              query = composeCursorQuery(baseQuery, cursorBranches);
            }
          }
          // Reverse the sort for beforeId to get items in reverse order.
          // MUST reverse the EFFECTIVE sort: with naturalIdSort the walk
          // sorts on `_ulid`, and reversing the raw `sortObj` used to emit
          // `{_id: -1}` — backward cross-type pages came back in type-prefix
          // order instead of ULID order, skipping documents at every twin
          // boundary (measured on the tie-break verrou's backward walk).
          const reversedSort: Record<string, 1 | -1> = {};
          for (const [field, dir] of Object.entries(effectiveSortObj)) {
            reversedSort[field] = (dir === 1 ? -1 : 1) as 1 | -1;
          }
          sort = reversedSort;
        }

        // Count helper for the sortPipeline path. Counts MUST mirror the data
        // assembly (base → sortPipeline → normalize → cursor): applying the
        // $expr cursor to a pipeline that never ran the sort stages would
        // compare against fields that don't exist and corrupt `position`.
        const countViaSortPipeline = async (
          machinery: SortMachinery,
          cursor: AggregationStage | null,
        ): Promise<number> => {
          const rows = await collection
            .aggregate(
              buildSortPaginateStages({
                baseMatch: { $and: baseQuery },
                sortStages,
                machinery,
                cursorFilter: cursor,
                pipeline: userPipeline,
                count: true,
              }),
              countOptions,
            )
            .toArray();
          return (rows[0]?.total as number | undefined) ?? 0;
        };

        // Count helper shared by total/position — MUST mirror the data
        // assembly. In particular with naturalIdSort the cursor references
        // `_ulid`, which only exists after `ulidExtractStage` ran: matching
        // it against raw documents always counted 0 and pushed `position`
        // to `total` on pages ≥ 2.
        const countMatching = async (
          branches: Record<string, unknown>[] | null,
        ): Promise<number> => {
          if (useNaturalIdSort) {
            const stages: AggregationStage[] = countingPipeline([
              { $match: { $and: baseQuery } },
              ulidExtractStage,
              ...(branches
                ? [{ $match: composeCursorStageMatch(branches) }]
                : []),
              ...userPipeline,
            ]);
            const rows = await collection
              .aggregate(stages, countOptions)
              .toArray();
            return (rows[0]?.total as number | undefined) ?? 0;
          }
          if (userPipeline.length > 0) {
            const stages: AggregationStage[] = countingPipeline([
              {
                $match: branches
                  ? composeCursorQuery(baseQuery, branches)
                  : { $and: baseQuery },
              },
              ...userPipeline,
            ]);
            const rows = await collection
              .aggregate(stages, countOptions)
              .toArray();
            return (rows[0]?.total as number | undefined) ?? 0;
          }
          return await collection.countDocuments(
            toStoredFilter(
              branches
                ? composeCursorQuery(baseQuery, branches)
                : { $and: baseQuery },
            ),
            countOptions,
          );
        };

        // Count total + position. When a user pipeline is present,
        // the count must reflect docs that survive the WHOLE
        // pipeline (e.g. $lookup-based JOIN filters), not just the
        // base $match — otherwise the UI shows misleading counts
        // when a pipeline narrows the result set.
        let total: number | undefined;
        let position: number | undefined;
        if (!skipTotal) {
          if (sortMachinery) {
            total = await countViaSortPipeline(sortMachinery, null);
            if (afterId) {
              position =
                total - (await countViaSortPipeline(sortMachinery, exprCursor));
            } else if (beforeId) {
              position = -1;
            } else {
              position = 0;
            }
          } else {
            total = await countMatching(null);
            if (afterId) {
              position = cursorBranches
                ? total - (await countMatching(cursorBranches))
                : 1;
            } else if (beforeId) {
              position = -1;
            } else {
              position = 0;
            }
          }
        }

        const pageOptions = {
          ...scanOptions,
          ...pageBatchSize(limit, customFilter),
        };
        if (sortMachinery) {
          // sortPipeline path: the stages the sort depends on run over the
          // whole filtered set (the sort needs every value); the after-sort
          // `pipeline` stays lazy over the ~`limit` docs the loop consumes.
          cursor = collection.aggregate(
            buildSortPaginateStages({
              baseMatch: { $and: baseQuery },
              sortStages,
              machinery: sortMachinery,
              cursorFilter: exprCursor,
              pipeline: userPipeline,
              reverse: Boolean(beforeId),
            }),
            pageOptions,
          );
        } else if (pipelineBuilder || useNaturalIdSort) {
          // For naturalIdSort, we need to add _ulid BEFORE the cursor filter can use it
          // So we split the query: base type filter first, then add _ulid, then cursor filter
          const aggregatePipeline: AggregationStage[] = useNaturalIdSort
            ? [
                // First: match the base type filter
                { $match: { $and: baseQuery } },
                // Add _ulid field before cursor filter needs it
                ulidExtractStage,
                // Apply cursor filter if present (afterId/beforeId)
                ...(cursorBranches
                  ? [{ $match: composeCursorStageMatch(cursorBranches) }]
                  : []),
                ...userPipeline,
                { $sort: sort as Record<string, 1 | -1> },
              ]
            : [
                { $match: query },
                ...userPipeline,
                { $sort: sort as Record<string, 1 | -1> },
              ];
          cursor = collection.aggregate(aggregatePipeline, pageOptions);
        } else {
          cursor = collection
            .find(toStoredFilter(query), pageOptions)
            .sort(sort as m.Sort);
        }

        let hardLimit = 10_000;
        let skippedInvalid = 0;
        const elements: R[] = [];

        try {
          while (hardLimit-- > 0 && limit > 0) {
            const doc = await cursor.next();
            if (!doc) break;

            const output = parseRow(doc);
            if (output === undefined) {
              skippedInvalid++;
              continue;
            }

            const validatedDoc: ExtractByType<T, K> =
              pipelineBuilder || sortPipelineBuilder
                ? { ...doc, ...output }
                : output;

            const enrichedDoc = prepare
              ? await prepare(validatedDoc)
              : (validatedDoc as EN);

            const isValid = (await customFilter?.(enrichedDoc)) ?? true;
            if (!isValid) continue;

            const finalDoc = format
              ? await format(enrichedDoc)
              : (enrichedDoc as unknown as R);

            elements.push(finalDoc);
            limit--;
          }
        } finally {
          await cursor.close();
        }

        // If peek was requested, pop the extra row (cursor's natural order, before any beforeId reverse)
        let hasMore: boolean | undefined;
        if (peek) {
          if (elements.length > requestedLimit) {
            hasMore = true;
            elements.pop();
          } else {
            hasMore = false;
          }
        }

        // If paginating backwards (beforeId), reverse to maintain consistent order with forward pagination
        if (beforeId) {
          elements.reverse();
          // Calculate position: count of elements before the first returned
          // element. Counts run through `countViaSortPipeline`/`countMatching`
          // so `position` stays consistent with a pipeline-aware `total`.
          if (!skipTotal) {
            if (sortMachinery) {
              // exprCursor is always set here — resolveSortAnchor throws
              // instead of returning null.
              const beforeCount = exprCursor
                ? await countViaSortPipeline(sortMachinery, exprCursor)
                : 0;
              position = Math.max(0, beforeCount - elements.length);
            } else if (cursorBranches) {
              const beforeCount = await countMatching(cursorBranches);
              position = Math.max(0, beforeCount - elements.length);
            } else {
              position = 0;
            }
          }
        }

        warnSkippedInvalid(log, collectionName, skippedInvalid);
        return {
          total,
          position,
          data: elements,
          ...(peek ? { hasMore } : {}),
          ...(skippedInvalid > 0 && { skippedInvalid }),
        };
      };
      return traced(
        tele,
        "paginate",
        () => ({
          [TA.DOC_TYPE]: Array.isArray(keyOrKeys)
            ? keyOrKeys.map((k) => String(k))
            : String(keyOrKeys),
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
        (r) => ({ [TA.RETURNED_ROWS]: r.data.length }),
      );
    },
    countDocuments(key, filter, options?) {
      const run = () => {
        const session = sessionContext.getSession();

        const typeChecker = {
          _type: key as string,
        };

        // Build the query using the same logic as find()
        const query = {
          $and: filter ? [typeChecker, filter] : [typeChecker],
        };

        return collection.countDocuments(
          toStoredFilter(query),
          readOpts(session, options),
        );
      };
      return traced(
        tele,
        "countDocuments",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
      );
    },
    async deleteId(key, id) {
      const run = async () => {
        const schema = schemaWithId[key];
        v.parse(schema._id, id);

        if (!id.startsWith(`${key as string}:`)) {
          throw new Error(`Invalid id format`);
        }

        const session = sessionContext.getSession();

        const result = await collection.deleteOne(
          {
            _id: id,
          },
          { session },
        );

        if (!result.acknowledged) {
          throw new Error("Delete failed");
        }

        if (result.deletedCount === 0) {
          throw new Error("No element that match the filter to delete");
        }

        return result.deletedCount;
      };
      return traced(
        tele,
        "deleteId",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: "_id",
        }),
        run,
        (count) => ({ [TA.DELETED_COUNT]: count }),
      );
    },
    async deleteIds(key, ids) {
      const run = async () => {
        const schema = schemaWithId[key];
        ids.forEach((id) => {
          v.parse(schema._id, id);
        });

        const session = sessionContext.getSession();

        const result = await collection.deleteMany(
          {
            _id: {
              $in: ids,
            },
            _type: key as string,
          },
          { session },
        );

        if (!result.acknowledged) {
          throw new Error("Delete failed");
        }

        if (result.deletedCount === 0) {
          throw new Error("No element that match the filter to delete");
        }

        return result.deletedCount;
      };
      return traced(
        tele,
        "deleteIds",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: "_id",
          [TA.BATCH_SIZE]: ids.length,
        }),
        run,
        (count) => ({ [TA.DELETED_COUNT]: count }),
      );
    },
    async deleteMany(key, filter) {
      const run = async () => {
        refuseEmptyDelete(filter);
        const session = sessionContext.getSession();

        const result = await collection.deleteMany(
          guardedFilter({ _type: key as string }, toStoredFilter(filter)),
          { session },
        );

        if (!result.acknowledged) {
          throw new Error("Delete failed");
        }

        return result.deletedCount;
      };
      return traced(
        tele,
        "deleteMany",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
        (count) => ({ [TA.DELETED_COUNT]: count }),
      );
    },
    async deleteAny(filter) {
      const run = async () => {
        refuseEmptyDelete(filter);
        const session = sessionContext.getSession();

        const result = await collection.deleteMany(toStoredFilter(filter), {
          session,
        });

        if (!result.acknowledged) {
          throw new Error("Delete failed");
        }

        return result.deletedCount;
      };
      return traced(
        tele,
        "deleteAny",
        () => ({
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
        (count) => ({ [TA.DELETED_COUNT]: count }),
      );
    },
    async findOneAny(filter, options?) {
      const run = async () => {
        const session = sessionContext.getSession();
        const result = await findOneThrough(
          collection,
          toStoredFilter(filter),
          options,
          readOpts(session, options),
        );
        if (!result) {
          return null;
        }
        return parseStored(schema, result);
      };
      return traced(
        tele,
        "findOneAny",
        () => ({
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
      );
    },
    async findAny(filter, options) {
      const run = async () => {
        refuseProjection("findAny", options, "findProject(type, fields)");
        const session = sessionContext.getSession();
        const result = await findThrough(
          collection,
          toStoredFilter(filter),
          options,
          readOpts(session, options),
        );

        const output: Output<T>[] = [];
        for (const item of result) {
          const parsed = v.safeParse(schema, item);
          if (parsed.success) output.push(parsed.output);
        }
        warnSkippedInvalid(
          log,
          collectionName,
          result.length - output.length,
          "findAny",
        );
        return output;
      };
      return traced(
        tele,
        "findAny",
        () => ({
          [TA.FILTER_KEYS]: filterKeys(filter),
        }),
        run,
        (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
      );
    },
    async updateOne(key, id, doc, options) {
      const run = (op?: OpContext) => {
        // Validation happens inside run (so failures emit an ERROR span) but
        // outside retry - no need to retry validation errors
        if (!dotSchemaElements[key]) {
          throw new Error(`Invalid element type`);
        }
        const { ops: updateOps } = multiUpdateOps(
          "updateOne",
          key as string,
          doc as Record<string, unknown>,
          undefined,
          undefined,
          opts.undefinedBehavior || "remove",
        );

        return retryOnWriteConflict(
          async () => {
            const session = sessionContext.getSession();

            if (Object.keys(updateOps).length === 0) {
              return 0;
            }

            const result = await collection.updateOne(
              { _id: toStringId(id), _type: key as string },
              updateOps,
              {
                session,
                ...(options?.arrayFilters && {
                  arrayFilters: options.arrayFilters,
                }),
              },
            );

            if (!result.acknowledged) {
              throw new Error("Update failed");
            }

            if (result.matchedCount === 0) {
              throw new Error("No element that match the filter to update");
            }

            // Note: modifiedCount can be 0 if the values didn't actually change
            // This is not an error condition
            return result.modifiedCount;
          },
          op ? { onRetry: op.onRetry } : undefined,
        );
      };
      return traced(
        tele,
        "updateOne",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.UPDATE_FIELDS]: Object.keys(doc).length,
        }),
        run,
        (modified) => ({ [TA.MODIFIED_COUNT]: modified }),
      );
    },
    async updateMany(operation) {
      const run = (op?: OpContext) =>
        retryOnWriteConflict(
          async () => {
            const bulkOps: m.AnyBulkWriteOperation<StoredDocument>[] = [];
            for (const type in operation) {
              const elements = operation[type];
              for (const id in elements) {
                const element = elements[id];
                if (!id.startsWith(`${type}:`)) {
                  throw new Error(`Invalid id format`);
                }
                if (!dotSchemaElements[type]) {
                  throw new Error(`Invalid element type`);
                }
                const { ops: updateOps } = multiUpdateOps(
                  "updateMany",
                  type,
                  element as Record<string, unknown>,
                  undefined,
                  undefined,
                  opts.undefinedBehavior || "remove",
                );

                if (Object.keys(updateOps).length === 0) {
                  continue;
                }

                bulkOps.push({
                  updateOne: {
                    filter: { _id: id },
                    update: updateOps,
                  },
                });
              }
            }

            op?.setAttributes({ [TA.BATCH_SIZE]: bulkOps.length });

            if (bulkOps.length === 0) {
              throw new Error("No element to update");
            }

            const session = sessionContext.getSession();

            const result = await collection.bulkWrite(bulkOps, { session });

            if (result.matchedCount === 0) {
              throw new Error("No element that match the filter to update");
            }

            // Note: modifiedCount can be 0 if the values didn't actually change
            // This is not an error condition
            return result.modifiedCount;
          },
          op ? { onRetry: op.onRetry } : undefined,
        );
      return traced(
        tele,
        "updateMany",
        () => ({ [TA.DOC_TYPE]: Object.keys(operation) }),
        run,
        (modified) => ({ [TA.MODIFIED_COUNT]: modified }),
      );
    },
    async updateWhere(key, filter, doc, options) {
      const run = async (op?: OpContext) => {
        const { ops, guard, upsert } = guardedWrite(
          "updateWhere",
          key as string,
          filter as Record<string, unknown>,
          doc as Record<string, unknown>,
          options as GuardedUpdateOptions<Record<string, unknown>> | undefined,
        );
        if (Object.keys(ops).length === 0)
          return { matched: 0, modified: 0, upsertedId: null };

        return retryOnWriteConflict(
          async () => {
            const session = sessionContext.getSession();
            const result = await collection.updateOne(guard, ops, {
              session,
              upsert,
              ...(options?.arrayFilters && {
                arrayFilters: options.arrayFilters,
              }),
            });
            if (!result.acknowledged) throw new Error("Update failed");
            return {
              matched: result.matchedCount,
              modified: result.modifiedCount,
              upsertedId:
                result.upsertedId === null || result.upsertedId === undefined
                  ? null
                  : String(result.upsertedId),
            };
          },
          op ? { onRetry: op.onRetry } : undefined,
        );
      };
      return traced(
        tele,
        "updateWhere",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
          [TA.UPDATE_FIELDS]: Object.keys(doc).length,
        }),
        run,
        (result) => ({ [TA.MODIFIED_COUNT]: result.modified }),
      );
    },
    async findOneAndUpdate(key, filter, doc, options) {
      const run = async (op?: OpContext) => {
        const typeName = key as string;
        const { ops, guard, upsert } = guardedWrite(
          "findOneAndUpdate",
          typeName,
          filter as Record<string, unknown>,
          doc as Record<string, unknown>,
          options as GuardedUpdateOptions<Record<string, unknown>> | undefined,
        );
        if (Object.keys(ops).length === 0) {
          throw new Error(
            `findOneAndUpdate(${typeName}): the update document writes nothing`,
          );
        }
        const raw = await retryOnWriteConflict(
          async () => {
            const session = sessionContext.getSession();
            return await collection.findOneAndUpdate(guard, ops, {
              session,
              upsert,
              returnDocument: options?.returnDocument ?? "after",
              ...(options?.sort && { sort: options.sort }),
              ...(options?.arrayFilters && {
                arrayFilters: options.arrayFilters,
              }),
            });
          },
          op ? { onRetry: op.onRetry } : undefined,
        );
        if (!raw) return null;
        return parseStored(schemaElements[key], raw);
      };
      return traced(
        tele,
        "findOneAndUpdate",
        () => ({
          [TA.DOC_TYPE]: String(key),
          [TA.FILTER_KEYS]: filterKeys(filter),
          [TA.UPDATE_FIELDS]: Object.keys(doc).length,
        }),
        run,
      );
    },
    async aggregate<R extends m.Document = m.Document>(
      stageBuilder: (stage: StageBuilder<T>) => AggregationStage[],
      options?: ReadOptions,
    ) {
      const run = async () => {
        const stage = createMultiStageBuilder<T>(collectionName);

        const session = sessionContext.getSession();

        const pipeline = stageBuilder(stage);
        return await aggregateThrough<StoredDocument, R>(
          collection,
          pipeline,
          options,
          readOpts(session, options),
        );
      };
      return traced(tele, "aggregate", undefined, run, (docs) => ({
        [TA.RETURNED_ROWS]: docs.length,
      }));
    },
    async drop(options) {
      const run = async () => {
        if (!options?.force) {
          throw new Error(
            "Must provide { force: true } to drop the collection",
          );
        }

        const session = sessionContext.getSession();
        return await collection.drop({ session });
      };
      return traced(tele, "drop", undefined, run);
    },
  };
}

/**
 * Creates a NEW multi-collection with a raw schema
 *
 * This creates a physical collection with validators and indexes applied immediately.
 * No metadata tracking is created - use this for quick prototyping or simple collections.
 *
 * For production collections that need to be tracked by the migration system,
 * use createMultiCollectionInstance() with a formal model instead.
 *
 * @param db - MongoDB database instance
 * @param collectionName - Name of the collection to create
 * @param schema - The raw schema object defining document types
 * @param options - Additional options for the collection
 * @returns A Promise resolving to an enhanced MongoDB collection
 *
 * @throws {Error} If called within an active session/transaction (DDL operations incompatible)
 * @throws {Error} If collection already exists
 *
 * @example
 * ```typescript
 * import { newMultiCollection } from "@diister/mongodbee";
 * import * as v from "valibot";
 *
 * // ✅ Create collection outside session with raw schema
 * const catalog = await newMultiCollection(db, "catalog_temp", {
 *   product: {
 *     name: v.string(),
 *     price: v.number(),
 *   },
 *   category: {
 *     name: v.string(),
 *   }
 * });
 *
 * // ✓ Then use it inside session for data operations
 * await catalog.withSession(async () => {
 *   await catalog.insertOne("category", { name: "Electronics" });
 * });
 * ```
 */
export async function newMultiCollection<const T extends MultiCollectionSchema>(
  db: Db,
  collectionName: string,
  schema: T,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<MultiCollectionResult<T>> {
  // Check if we're in a session - DDL operations are incompatible with transactions
  const { getSession } = getSessionContext(db.client);
  const activeSession = getSession();

  if (activeSession) {
    throw new Error(
      `Cannot call newMultiCollection() within an active session/transaction.\n` +
        `This function applies validators and indexes using DDL operations (createCollection, collMod, createIndex)\n` +
        `which are incompatible with transactions.\n\n` +
        `Solution: Call newMultiCollection() BEFORE entering a session:\n\n` +
        `  // ✅ Create collection outside session\n` +
        `  const catalog = await newMultiCollection(db, "catalog_temp", schema);\n` +
        `  \n` +
        `  // ✓ Then use it inside session for data operations\n` +
        `  await catalog.withSession(async () => {\n` +
        `    await catalog.insertOne("product", { name: "Item", price: 100 });\n` +
        `  });`,
    );
  }

  // Check if collection already exists
  const collections = await db
    .listCollections({ name: collectionName }, { readPreference: PRIMARY })
    .toArray();
  if (collections.length > 0) {
    throw new Error(
      `Collection "${collectionName}" already exists.\n` +
        `Use multiCollection() to connect to an existing collection.`,
    );
  }

  // Create the collection with validators and indexes applied immediately
  // No metadata needed - raw schema usage
  return await multiCollection(db, collectionName, schema, {
    ...options,
    schemaManagement: "auto", // Force immediate application of schema/indexes
  });
}

/**
 * Creates a multi-collection instance from a formal model WITH metadata tracking
 *
 * Use this to create production instances of a model that need to be tracked
 * by the migration system. The model provides the schema, and metadata documents
 * are created to track the instance.
 *
 * This function will:
 * 1. Create the physical MongoDB collection
 * 2. Apply validators and indexes from the model schema
 * 3. Create metadata documents (_information, _migrations) for tracking
 *
 * The migration ID is automatically determined from the current migration state.
 *
 * @param db - MongoDB database instance
 * @param collectionName - Name of the collection instance to create
 * @param model - The multi-collection model defining the schema
 * @param options - Additional collection options
 * @returns A Promise that resolves when the instance is created
 *
 * @throws {Error} If called within an active session/transaction (DDL operations incompatible)
 * @throws {Error} If instance already exists
 *
 * @example
 * ```typescript
 * import { defineModel, createMultiCollectionInstance } from "@diister/mongodbee";
 * import * as v from "valibot";
 *
 * // Define a reusable model
 * const catalogModel = defineModel("catalog", {
 *   schema: {
 *     product: {
 *       name: v.string(),
 *       price: v.number(),
 *     },
 *     category: {
 *       name: v.string(),
 *     }
 *   }
 * });
 *
 * // Create a tracked instance in production
 * await createMultiCollectionInstance(db, "catalog_paris", catalogModel);
 *
 * // Later, connect to the instance
 * const catalog = await multiCollection(db, "catalog_paris", catalogModel);
 * ```
 */
export async function createMultiCollectionInstance<
  const T extends MultiCollectionSchema,
>(
  db: Db,
  collectionName: string,
  model: MultiCollectionModel<T>,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<MultiCollectionResult<T>> {
  log.debug(
    `createMultiCollectionInstance(${collectionName}): begin model=${model?.name}`,
  );
  // Check if we're in a session - DDL operations are incompatible with transactions
  const { getSession } = getSessionContext(db.client);
  const activeSession = getSession();

  if (activeSession) {
    throw new Error(
      `Cannot call createMultiCollectionInstance() within an active session/transaction.\n` +
        `This function creates the collection and applies validators/indexes using DDL operations\n` +
        `which are incompatible with transactions.\n\n` +
        `Solution: Call this function OUTSIDE of any session/transaction.`,
    );
  }

  // Check if already exists
  log.debug(
    `createMultiCollectionInstance(${collectionName}): multiCollectionInstanceExists`,
  );
  const exists = await multiCollectionInstanceExists(db, collectionName);
  log.debug(
    `createMultiCollectionInstance(${collectionName}): exists=${exists}`,
  );
  if (exists) {
    throw new Error(
      `Multi-collection instance "${collectionName}" already exists.`,
    );
  }

  // Create collection with schema from model
  // This will apply validators, indexes, AND create metadata automatically
  // because we're using schemaManagement: "auto" with a model
  // The migration ID is determined from the current migration state
  log.debug(
    `createMultiCollectionInstance(${collectionName}): delegating to multiCollection()`,
  );
  const result = await multiCollection(db, collectionName, model, {
    ...options,
    schemaManagement: "auto", // Force immediate application + metadata creation
  });
  log.debug(`createMultiCollectionInstance(${collectionName}): end`);
  return result;
}

// Re-export utility functions from multicollection-registry for public use
export {
  discoverMultiCollectionInstances,
  getMultiCollectionInfo,
  getMultiCollectionMigrations,
  markAsMultiCollection,
  type MultiCollectionInfo,
  multiCollectionInstanceExists,
  type MultiCollectionMigrations,
} from "./migration/multicollection-registry.ts";
