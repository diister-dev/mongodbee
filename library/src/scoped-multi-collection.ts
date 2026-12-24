/**
 * @fileoverview Scoped multi-collection — a MultiCollection partitioned by a
 * discriminator key (e.g. `expositionId`, `tenantId`). All scopes live in a
 * single physical MongoDB collection ; the API enforces scope safety so a
 * query can never accidentally cross scope boundaries.
 *
 * @module
 */

import * as v from "./schema.ts";
import type * as m from "mongodb";
import type { Db } from "./mongodb.ts";
import {
  type StoredDocument,
  toStoredDocument,
  toStoredFilter,
  toStringId,
} from "./stored-document.ts";
import { toMongoValidator } from "./validator.ts";
import { type Page, warnSkippedInvalid } from "./page.ts";
import { parseStored } from "./validation-error.ts";
import { type ReturningPlan, returnInserted } from "./insert-returning.ts";
import { createLogger } from "./utils/logger.ts";
import { dbId, newId } from "./ids.ts";
import { sanitizeForMongoDB } from "./sanitizer.ts";
import type { OperatorFor } from "./update-operators.ts";
import type { FlatType } from "../types/flat.ts";
import {
  type DistinctField,
  type DistinctValue,
  type ProjectedShape,
  type ProjectionPath,
  refuseProjection,
} from "./typed-reads.ts";
import { ambientSessionCollection, getSessionContext } from "./session.ts";
import { refuseServerJavaScript } from "./server-javascript.ts";
import { COMPUTED_ROOT } from "./computed-guard.ts";
import { maintainedCollection } from "./computed-maintenance.ts";
import {
  type DriverCollectionOptions,
  type ReadPreferenceInput,
  readingCollection,
  readOpts,
  type WithReadPreferenceInput,
} from "./read-preference.ts";
import { createDotNotationSchema } from "./dot-notation.ts";
import {
  type GuardedFindOneAndUpdateOptions,
  type GuardedUpdateOptions,
  type TypedUpdateOneOptions,
  guardedFilter,
  guardedUpdateOps,
  guardedUpsertFilter,
  type GuardedWriteResult,
  saysNothing,
  upsertInsertFields,
} from "./guarded-write.ts";
import {
  assertSortCrossesNoArray,
  assertSortResolvableBeforePipeline,
  buildCursorLadderBranches,
  buildExprCursorFilter,
  buildSortMachinery,
  buildSortPaginateStages,
  composeCursorQuery,
  countingPipeline,
  normalizePaginateSort,
  pageBatchSize,
  type SortMachinery,
} from "./paginate-sort.ts";
import { assertLetDoesNotShadowJoinBinding } from "./stage-builder.ts";
import { retryOnWriteConflict } from "./utils/retry.ts";
import { ensureValidator } from "./utils/ensure-validator.ts";
import { applyScopedMultiCollectionIndexes } from "./indexes-applier.ts";
import {
  normalizeTypes,
  type ResolveTypes,
  type TypeInput,
} from "./type-definition.ts";
import { withDatabaseDdlLock } from "./ddl-lock.ts";
import { isSchemaManaged } from "./runtime-config.ts";
import {
  aggregateThrough,
  findOneThrough,
  findThrough,
} from "./request-context.ts";
import {
  createOperationTracer,
  errorWithSafeMessage,
  filterKeys,
  type OpContext,
  registerClientTelemetry,
  TELEMETRY_ATTRIBUTES as TA,
  type TelemetryOptions,
  traced,
} from "./telemetry.ts";

const log = createLogger("scoped-multi-collection");

// Structural fields that always exist on every stored doc — their cursor
// rungs stay raw comparisons (no null branch).
const NON_NULLABLE_SORT_FIELDS: ReadonlySet<string> = new Set([
  "_id",
  "_type",
  "_scope",
]);

/** Reserved internal field names — cannot appear in user-defined type schemas. */
const RESERVED_FIELDS: Set<string> = new Set(["_scope", "_type"]);

type LiteralMessage = v.ErrorMessage<v.LiteralIssue> | undefined;
type ObjectMessage = v.ErrorMessage<v.ObjectIssue> | undefined;
type AnySchema = v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>;
type StoredSchema = v.ObjectSchema<v.ObjectEntries, undefined>;
/** A type's stored schema, looked up by a name known only at runtime: its
 *  output is the caller's `OutputDoc`, which the lookup cannot express. */
type StoredRowSchema = StoredSchema &
  v.BaseSchema<unknown, any, v.BaseIssue<unknown>>;
type StoredOutput = v.InferOutput<StoredRowSchema>;

/**
 * Map of document-type names to their field schemas. Each type's fields are
 * augmented with `_id`, `_type`, and `_scope` internally.
 */
export type ScopedMultiCollectionTypes = Record<
  string,
  Record<string, AnySchema>
>;

/**
 * Configuration for {@link scopedMultiCollection}.
 *
 * @template T - The map of document types
 * @template S - The Valibot schema validating scope values
 */
export type ScopedMultiCollectionConfig<
  T extends Record<string, TypeInput>,
  S extends AnySchema,
> = {
  /**
   * Valibot schema validating scope values. Typically `refId("exposition")`
   * or `v.string()`. The schema is invoked on every `.scope(id)` call to
   * fail-fast on invalid identifiers.
   */
  scope: S;
  /** Map of document-type names to their field schemas. */
  types: T;
  /**
   * Enable the unscoped admin view (`catalog.unscoped`). Off by default so
   * cross-scope reads have to be opted in. Even when on, the unscoped view
   * is read-only.
   */
  allowUnscoped?: boolean;
  /** Refuse a `deleteMany` whose filter has keys but says nothing; `{}` deletes the type in its scope (default: true) */
  safeDelete?: boolean;
  /** Opt-in OpenTelemetry tracing for this collection's operations. */
  telemetry?: TelemetryOptions;
  /**
   * Override global schema management for this collection
   * - "auto": Apply validators/indexes automatically
   * - "managed": Skip auto-apply (migrations handle this)
   * - "inherit": Use global runtime config (default)
   */
  schemaManagement?: "auto" | "managed" | "inherit";
  /**
   * Read preference of this collection's reads outside a transaction, e.g.
   * `{ mode: "secondaryPreferred", maxStalenessSeconds: 90 }`. Defaults to
   * the client's. Transactions and index sync always use the primary.
   */
  readPreference?: ReadPreferenceInput;
  /** Read concern of this collection's reads outside a transaction. */
  readConcern?: m.ReadConcernLike;
  /** Forward `$where`, `$function` and `$accumulator`, refused by default with a `ServerJavaScriptError`. */
  allowServerJavaScript?: boolean;
};

// -------- Per-type schema augmentation -----------------------------------

// Mirrors the runtime `{ _id: dbId(type), ...fields }`: a type's own `_id`
// replaces the default. Intersecting both instead infers `_id: never`.
type IdSchema<TFields> = "_id" extends keyof TFields
  ? TFields["_id"]
  : ReturnType<typeof dbId>;

// Element schema with all reserved fields for **storage** (used when validating
// docs read back from Mongo and as the source for the MongoDB JSON Schema
// validator). `_type` is a strict literal here, not optional.
type StorageElementSchema<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
  S extends AnySchema,
> = v.ObjectSchema<
  {
    _id: IdSchema<T[K]>;
    _type: v.LiteralSchema<K & string, LiteralMessage>;
    _scope: S;
  } & Omit<T[K], "_id">,
  ObjectMessage
>;

// Element schema used for **insert validation** : _type is optional (auto-
// filled), _id is optional (auto-generated), _scope is supplied by the
// ScopedView before validation.
type InsertElementSchema<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
  S extends AnySchema,
> = v.ObjectSchema<
  {
    _id: IdSchema<T[K]>;
    _type: v.OptionalSchema<
      v.LiteralSchema<K & string, LiteralMessage>,
      () => K & string
    >;
    _scope: S;
  } & Omit<T[K], "_id">,
  ObjectMessage
>;

/** Input shape the user passes to insertOne (no _scope/_type); `_id` is minted when omitted. */
type UserInputDoc<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
> = Omit<
  v.InferInput<InsertElementSchema<T, K, AnySchema>>,
  "_scope" | "_type" | "_id"
> & { _id?: string };

type Projected<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
  S extends AnySchema,
  P extends string,
> = ProjectedShape<OutputDoc<T, K, S>, P | "_id" | "_type" | "_scope">;

/** Output shape returned by reads. Always includes _scope. */
type OutputDoc<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
  S extends AnySchema,
> = v.InferOutput<StorageElementSchema<T, K, S>>;

/** Union of every type's output shape — for cross-type (`*Any`) reads. */
type AnyScopedOutput<
  T extends ScopedMultiCollectionTypes,
  S extends AnySchema,
> = { [K in keyof T]: OutputDoc<T, K, S> }[keyof T];

// `OmitScopedMeta` / `ScopedMetaField` live in the dependency-free
// `./types.ts` (exported as `@diister/mongodbee/types`) so frontend code can
// use them without pulling the server-only ODM graph. Re-exported here for
// server-side convenience.
export type { OmitScopedMeta, ScopedMetaField } from "./types.ts";

/**
 * Allow `removeField()` (a symbol) and the update operator sentinels
 * (`increment()`, `push()`, ...) in an update document, mirroring
 * `multiCollection.updateOne`. Recurses into nested objects so a field can be
 * removed at any depth.
 */
type DeepWithRemovable<X> =
  X extends Record<string, unknown>
    ? {
        [K in keyof X]:
          | DeepWithRemovable<X[K]>
          | symbol
          | OperatorFor<NonNullable<X[K]>>;
      }
    : X;
type WithRemovable<X> = {
  [K in keyof X]:
    | DeepWithRemovable<X[K]>
    | symbol
    | OperatorFor<NonNullable<X[K]>>;
};

/**
 * An update document of `type`: its fields and their dot paths
 * (`"lifecycle.phase"`, `"lines.$[l].qty"`), each typed by the schema.
 */
type UpdateDoc<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
> = WithRemovable<Partial<FlatType<UserInputDoc<T, K>>>>;

/** `max` and `setOnInsert` values of `type`, dot paths included. */
type UpdateValues<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
> = Partial<FlatType<UserInputDoc<T, K>>>;

export type {
  GuardedFindOneAndUpdateOptions,
  GuardedUpdateOptions,
  GuardedWriteResult,
  TypedUpdateOneOptions,
};

// -------- Views ----------------------------------------------------------

/**
 * Read+write view bound to one scope. All operations are automatically
 * narrowed to documents whose `_scope` matches the scope value passed to
 * {@link ScopedMultiCollectionResult.scope}.
 */
export type ScopedView<
  T extends ScopedMultiCollectionTypes,
  S extends AnySchema = AnySchema,
> = {
  /** The scope value this view is bound to. */
  readonly _scope: string;

  insertOne<K extends keyof T>(
    type: K,
    doc: UserInputDoc<T, K>,
  ): Promise<string>;

  /**
   * Inserts like `insertOne` and returns the document as `getById` would read
   * it, without the read: the validated document that was written, parsed
   * with the stored schema. A type with computed fields is read back, since
   * its computed values are filled while it is written.
   */
  insertOneReturning<K extends keyof T>(
    type: K,
    doc: UserInputDoc<T, K>,
  ): Promise<OutputDoc<T, K, S>>;

  insertMany<K extends keyof T>(
    type: K,
    docs: UserInputDoc<T, K>[],
  ): Promise<string[]>;

  /**
   * Inserts like `insertMany` and returns the documents, in input order, as
   * `getById` would read them. Same rule as `insertOneReturning`: no read,
   * except one `$in` read back for a type with computed fields.
   */
  insertManyReturning<K extends keyof T>(
    type: K,
    docs: UserInputDoc<T, K>[],
  ): Promise<OutputDoc<T, K, S>[]>;

  getById<K extends keyof T>(type: K, id: string): Promise<OutputDoc<T, K, S>>;

  findOne<K extends keyof T>(
    type: K,
    filter?: m.Filter<OutputDoc<T, K, S>>,
  ): Promise<OutputDoc<T, K, S> | null>;

  /**
   * Every document of `type` in the bound scope matching `filter`,
   * validated. A `projection` is refused unless `validate: false`: a
   * projected document fails validation, so it would be dropped; use
   * {@link ScopedView.findProject}.
   */
  find<K extends keyof T>(
    type: K,
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.FindOptions> & { validate?: boolean },
  ): Promise<OutputDoc<T, K, S>[]>;

  /**
   * The distinct values of `field` (a dot path) across the documents of
   * `type` in the bound scope matching `filter`; an array field contributes
   * each of its items. The values are returned as stored, not validated.
   *
   * @example
   * ```typescript
   * const tags = await expo.distinct("artwork", "tags", { published: true });
   * ```
   */
  distinct<K extends keyof T, F extends DistinctField<OutputDoc<T, K, S>>>(
    type: K,
    field: F,
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.DistinctOptions>,
  ): Promise<DistinctValue<OutputDoc<T, K, S>, F>[]>;

  /**
   * Projected read: return only the listed fields, plus the meta fields
   * (`_id`/`_type`/`_scope`). A distinct method — not a flag on `find` —
   * because the result contract is different: documents are PARTIAL and
   * UNVALIDATED by construction (you can't validate a subset against the full
   * type schema). It cuts BSON deserialization, the dominant cost of a large
   * read — measured ~2.3× faster than a full validated `find`. Use it when you
   * need a few fields from many documents.
   */
  findProject<K extends keyof T, P extends ProjectionPath<OutputDoc<T, K, S>>>(
    type: K,
    fields: readonly P[],
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.FindOptions>,
  ): Promise<Projected<T, K, S, P>[]>;

  /**
   * Find the first document matching a cross-type filter — no `_type`
   * constraint is injected, but the bound scope IS. Symmetric to
   * `multiCollection.findOneAny`. The caller may put `_type` in the filter
   * to branch across document types (e.g. a polymorphic existence check).
   */
  findOneAny(
    filter?: m.Filter<AnyScopedOutput<T, S>>,
  ): Promise<AnyScopedOutput<T, S> | null>;

  /**
   * Find all documents matching a cross-type filter — no `_type` constraint
   * injected, but scoped. Invalid docs are dropped (same posture as `find`).
   */
  findAny(
    filter?: m.Filter<AnyScopedOutput<T, S>>,
    options?: WithReadPreferenceInput<m.FindOptions> & { validate?: boolean },
  ): Promise<AnyScopedOutput<T, S>[]>;

  countDocuments<K extends keyof T>(
    type: K,
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.CountDocumentsOptions>,
  ): Promise<number>;

  deleteId<K extends keyof T>(type: K, id: string): Promise<number>;
  /**
   * Delete several ids at once within the bound scope ; returns the number of
   * documents removed.
   *
   * Deliberate divergence from `multiCollection.deleteIds`: this does NOT throw
   * when `deletedCount === 0`. A scoped batch delete where some (or all) ids
   * belong to another scope — and thus match nothing here — is a normal
   * outcome, so an empty delete returns `0` rather than raising.
   */
  deleteIds<K extends keyof T>(type: K, ids: string[]): Promise<number>;
  /**
   * Deletes the documents of `type`, in the bound scope, that match `filter`:
   * all of them for `{}`. A filter with keys that say nothing, such as
   * `{ tenant: undefined }`, is refused unless `safeDelete` is false.
   */
  deleteMany<K extends keyof T>(
    type: K,
    filter: m.Filter<OutputDoc<T, K, S>>,
  ): Promise<number>;

  updateOne<K extends keyof T>(
    type: K,
    id: string,
    doc: UpdateDoc<T, K>,
    options?: TypedUpdateOneOptions,
  ): Promise<number>;

  /**
   * Apply per-id partial updates across one or more types, all within the
   * bound scope ; returns the total number of documents modified.
   *
   * Deliberate divergence from `multiCollection.updateMany`: this returns `0`
   * (and does NOT throw) when nothing matched — an empty batch, or a batch
   * whose ids all fall outside this scope, is a normal outcome here rather than
   * an error condition.
   */
  updateMany(
    ops: {
      [K in keyof T]?: {
        [id: string]: UpdateDoc<T, K>;
      };
    },
  ): Promise<number>;

  /**
   * Guarded single-document update: the first document of `type`, in the
   * bound scope, that ALSO matches `filter`. The guard is part of the same
   * atomic write, so "only if still X" needs no read-then-write.
   *
   * - `max`: per-field `$max` — a monotonic field only ever moves forward.
   * - `upsert`: when nothing matches, insert. The document that would be
   *   created (filter equalities + `setOnInsert` + `doc` + `max`) is
   *   validated against the type's insert schema BEFORE the write, so an
   *   upsert can never mint an invalid document. `_id` comes from a filter
   *   equality when there is one, else it is minted like `insertOne`.
   *
   * Returns the match / modification counts and the upserted `_id`, if any.
   * Unlike `updateOne`, a miss is a normal outcome (`matched: 0`), not an
   * error. A concurrent upsert of the same unique key surfaces as the
   * driver's duplicate-key error — the caller decides whether to retry.
   */
  updateWhere<K extends keyof T>(
    type: K,
    filter: m.Filter<OutputDoc<T, K, S>>,
    doc: UpdateDoc<T, K>,
    options?: GuardedUpdateOptions<UpdateValues<T, K>>,
  ): Promise<GuardedWriteResult>;

  /**
   * Atomically update the first document of `type` matching `filter` in the
   * bound scope (the first in `sort` order when given) and return it, as it
   * was (`"before"`) or as it became (`"after"`, the default). `null` when
   * nothing matched. With `upsert`, a miss inserts the document `updateWhere`
   * would create and returns it. The returned document is validated against
   * the type's storage schema.
   *
   * @example
   * ```typescript
   * const head = await expo.findOneAndUpdate(
   *   "registration",
   *   { status: "waitlisted" },
   *   { status: "confirmed" },
   *   { sort: { createdAt: 1 } },
   * );
   * ```
   */
  findOneAndUpdate<K extends keyof T>(
    type: K,
    filter: m.Filter<OutputDoc<T, K, S>>,
    doc: UpdateDoc<T, K>,
    options?: GuardedFindOneAndUpdateOptions<UpdateValues<T, K>>,
  ): Promise<OutputDoc<T, K, S> | null>;

  aggregate<R extends m.Document = m.Document>(
    stageBuilder: (stage: ScopedStageBuilder<T>) => AggregationStage[],
  ): Promise<R[]>;

  paginate<K extends keyof T, EN = OutputDoc<T, K, S>, R = EN>(
    type: K,
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: ScopedPaginateOptions<T, K, S, EN, R>,
  ): Promise<Page<R>>;
};

export type ScopedPaginateOptions<
  T extends ScopedMultiCollectionTypes,
  K extends keyof T,
  S extends AnySchema,
  EN,
  R,
> = {
  limit?: number;
  afterId?: string;
  beforeId?: string;
  sort?: m.Sort | m.SortDirection;
  /** Scope-safe pipeline stages run server-side before pagination (lookups, addFields, …). */
  pipeline?: (stage: ScopedStageBuilder<T>) => AggregationStage[];
  /**
   * Scope-safe stages that run BEFORE the cursor match and the `$sort`,
   * so `sort` may reference fields they compute (e.g. sort by a
   * `$lookup`ed document's field). Unlike `pipeline` (which runs after
   * the sort, lazily over ~`limit` docs), these stages run over the
   * whole scoped+filtered set: keep them lean (join just what the sort
   * needs). Fields they add survive into the returned docs. Sort keys
   * must be scalar (arrays keep MongoDB's ambiguous array-sort
   * semantics: `$first` the lookup result before sorting on it).
   */
  sortPipeline?: (stage: ScopedStageBuilder<T>) => AggregationStage[];
  prepare?: (doc: OutputDoc<T, K, S>) => Promise<EN> | EN;
  filter?: (doc: EN) => Promise<boolean> | boolean;
  format?: (doc: EN) => Promise<R> | R;
  /** Skip the countDocuments call(s); `total` and `position` come back undefined. */
  skipTotal?: boolean;
  /** Fetch one extra row to set `hasMore` cheaply; the extra row is dropped. */
  peek?: boolean;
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

/** Single MongoDB aggregation stage (already-built object form). */
// Re-exported so the public surface is unchanged, and imported so this module
// can still name the type internally.
import type { AggregationStage } from "./types.ts";
export type { AggregationStage };

/**
 * Stage builder injected into the user callback of
 * {@link ScopedView.aggregate}. Every helper produces a stage that respects
 * the bound scope ; in particular, `lookup` injects `_scope` + `_type` into
 * the joined sub-pipeline so cross-scope leakage is impossible.
 */
export type ScopedStageBuilder<T extends ScopedMultiCollectionTypes> = {
  match: <K extends keyof T>(
    type: K,
    filter: Record<string, unknown>,
  ) => AggregationStage;
  unwind: <K extends keyof T>(type: K, field: string) => AggregationStage;
  lookup: <K extends keyof T>(
    type: K,
    localField: string,
    foreignField: string,
    asOrOptions?:
      | string
      | {
          as?: string;
          pipeline?: (stage: ScopedStageBuilder<T>) => AggregationStage[];
          let?: Record<string, unknown>;
        },
  ) => AggregationStage;
  /** Lookup ignoring `_type` ; still scope-bounded. */
  anyLookup: (
    localField: string,
    foreignField: string,
    asOrOptions?:
      | string
      | {
          as?: string;
          pipeline?: (stage: ScopedStageBuilder<T>) => AggregationStage[];
          let?: Record<string, unknown>;
        },
  ) => AggregationStage;
  /** Lookup into an external collection ; no scope injection. */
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
 * Read-only view across multiple scopes. Inserts/updates/deletes are
 * intentionally absent — to write, narrow to a single scope with
 * {@link ScopedMultiCollectionResult.scope}.
 */
export type ReadOnlyMultiScopeView<
  T extends ScopedMultiCollectionTypes,
  S extends AnySchema = AnySchema,
> = {
  readonly _scopes: readonly string[];

  findOne<K extends keyof T>(
    type: K,
    filter?: m.Filter<OutputDoc<T, K, S>>,
  ): Promise<OutputDoc<T, K, S> | null>;

  find<K extends keyof T>(
    type: K,
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.FindOptions> & { validate?: boolean },
  ): Promise<OutputDoc<T, K, S>[]>;

  /**
   * Distinct values of `field` across the view's scopes. See
   * {@link ScopedView.distinct}.
   */
  distinct<K extends keyof T, F extends DistinctField<OutputDoc<T, K, S>>>(
    type: K,
    field: F,
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.DistinctOptions>,
  ): Promise<DistinctValue<OutputDoc<T, K, S>, F>[]>;

  /**
   * Projected read across the view's scopes — returns the listed fields plus
   * `_id`/`_type`/`_scope`. Partial + unvalidated by construction; cuts
   * deserialization cost. See {@link ScopedView.findProject}.
   */
  findProject<K extends keyof T, P extends ProjectionPath<OutputDoc<T, K, S>>>(
    type: K,
    fields: readonly P[],
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.FindOptions>,
  ): Promise<Projected<T, K, S, P>[]>;

  countDocuments<K extends keyof T>(
    type: K,
    filter?: m.Filter<OutputDoc<T, K, S>>,
    options?: WithReadPreferenceInput<m.CountDocumentsOptions>,
  ): Promise<number>;

  aggregate<R extends m.Document = m.Document>(
    stageBuilder: (stage: ScopedStageBuilder<T>) => AggregationStage[],
  ): Promise<R[]>;
};

/**
 * Read-only view spanning every scope in the collection. Off by default ;
 * enable via `{ allowUnscoped: true }` at construction time. Use sparingly :
 * any code path reaching `.unscoped` has bypassed scope safety.
 */
export type UnscopedView<
  T extends ScopedMultiCollectionTypes,
  S extends AnySchema = AnySchema,
> = ReadOnlyMultiScopeView<T, S>;

/** Public API surface returned by {@link scopedMultiCollection}. */
export type ScopedMultiCollectionResult<
  T extends ScopedMultiCollectionTypes,
  S extends AnySchema,
> = {
  /**
   * Return a read+write view bound to a single scope.
   * Throws synchronously if `id` is empty/null/undefined or does not validate
   * against the scope schema.
   */
  scope(id: v.InferInput<S>): ScopedView<T, S>;
  /**
   * Return a read-only view spanning multiple scopes. Inserts, updates and
   * deletes are intentionally absent from this surface to prevent
   * ambiguous-target writes.
   */
  scopes(ids: v.InferInput<S>[]): ReadOnlyMultiScopeView<T, S>;
  /**
   * Admin / cross-scope read-only view. Throws on access unless
   * `allowUnscoped: true` was set on the configuration.
   */
  readonly unscoped: UnscopedView<T, S>;

  // -------- Lifecycle ---------------------------------------------------

  /** Return the list of scope values present in the collection. */
  listScopes(): Promise<string[]>;

  /** `true` iff at least one document carries the given scope value. */
  scopeExists(id: v.InferInput<S>): Promise<boolean>;

  /**
   * Delete every document of a scope. Requires `{ confirm: true }` — the
   * scope-wide nature of this operation makes the safeguard worth the
   * extra keystroke.
   *
   * @returns Number of documents removed.
   */
  dropScope(id: v.InferInput<S>, options: { confirm: true }): Promise<number>;

  /**
   * Aggregate counts per type for one scope. Returns `{ total: 0, byType: {} }`
   * when the scope has no documents.
   */
  scopeStats(id: v.InferInput<S>): Promise<{
    total: number;
    byType: Partial<Record<keyof T, number>>;
  }>;

  /**
   * Run `fn` inside a MongoDB transaction. All operations performed on any
   * view returned by this scopedMultiCollection (and on every other
   * collection sharing the same MongoClient) participate in the same
   * session.
   */
  withSession: ReturnType<typeof getSessionContext>["withSession"];

  /**
   * The driver collection behind every scope, for what the typed API does
   * not cover (change streams, exotic pipelines). It bypasses the scope and
   * type guards and validation, but its operations still join the ambient
   * `withSession` transaction; see {@link ambientSessionCollection}.
   */
  readonly collection: m.Collection<StoredDocument>;

  /**
   * Drop the underlying MongoDB collection entirely. Destroys every scope
   * in one go ; requires `{ force: true }` for symmetry with
   * `multiCollection.drop`.
   */
  drop(options: { force: true }): Promise<boolean>;
};

// -------- Factory --------------------------------------------------------

/**
 * Create a scoped multi-collection.
 *
 * Documents are stored in a single MongoDB collection and partitioned by the
 * `_scope` discriminator. The API exposes scope-bound views so accidentally
 * crossing scope boundaries becomes a compile-time error rather than a
 * runtime bug.
 *
 * @example
 * ```typescript
 * import { scopedMultiCollection, refId } from "@diister/mongodbee";
 * import * as v from "@diister/mongodbee/schema";
 *
 * const catalog = await scopedMultiCollection(db, "catalog", {
 *   scope: refId("exposition"),
 *   types: {
 *     artwork: { title: v.string() },
 *     artist:  { name: v.string() },
 *   },
 * });
 *
 * const expo = catalog.scope("exposition:abc123");
 * const id  = await expo.insertOne("artwork", { title: "Mona Lisa" });
 * const all = await expo.find("artwork");
 * ```
 */
export async function scopedMultiCollection<
  const I extends Record<string, TypeInput>,
  S extends AnySchema,
>(
  db: Db,
  collectionName: string,
  config: ScopedMultiCollectionConfig<I, S>,
): Promise<ScopedMultiCollectionResult<ResolveTypes<I>, S>>;
export async function scopedMultiCollection<S extends AnySchema>(
  db: Db,
  collectionName: string,
  config: ScopedMultiCollectionConfig<Record<string, TypeInput>, S>,
): Promise<ScopedMultiCollectionResult<ScopedMultiCollectionTypes, S>> {
  type T = ScopedMultiCollectionTypes;
  const normalized = normalizeTypes(config.types ?? {});
  const types = normalized.fields as T;
  validateConfig(config.scope, types);

  // Per-type schemas, used for insert validation. `_type` is optional with a
  // default of the type name so the user can omit it ; `_id` is optional via
  // dbId (auto-generated) ; `_scope` is required and supplied by the view.
  const insertSchemas = Object.entries(types).reduce(
    (acc, [typeName, fields]) => {
      acc[typeName] = v.object({
        _id: dbId(typeName),
        _type: v.optional(v.literal(typeName), () => typeName),
        _scope: config.scope,
        ...fields,
      });
      return acc;
    },
    {} as Record<string, StoredSchema>,
  );

  // Storage schemas, used to build the MongoDB validator and to parse docs
  // read back from the database. `_type` is a strict literal here.
  const storageSchemas = Object.entries(types).reduce(
    (acc, [typeName, fields]) => {
      acc[typeName] = v.object({
        _id: dbId(typeName),
        _type: v.literal(typeName),
        _scope: config.scope,
        ...fields,
      });
      return acc;
    },
    {} as Record<string, StoredRowSchema>,
  );

  const storageUnion = v.union(Object.values(storageSchemas));

  // Dot-notation schemas, one per type, used to validate the `$set` paths of
  // updateOne/updateMany. Same mechanism as `multiCollection` (see
  // `createDotNotationSchema`) : a dotted update key (`a.b.c`) is validated
  // against the matching leaf schema — running the schema's pipe checks and
  // transforms — instead of being deferred to Mongo's opaque
  // "Document failed validation". Built from the per-type insert schemas.
  const dotSchemaElements = Object.entries(insertSchemas).reduce(
    (acc, [typeName, schema]) => {
      acc[typeName] = createDotNotationSchema(schema);
      return acc;
    },
    {} as Record<string, AnySchema>,
  );

  const typesWithComputed: ReadonlySet<string> = new Set(
    Object.entries(types)
      .filter(([, fields]) => COMPUTED_ROOT in fields)
      .map(([name]) => name),
  );

  const collection = refuseServerJavaScript(
    maintainedCollection(
      db,
      readingCollection<StoredDocument, DriverCollectionOptions>(
        db,
        collectionName,
        {
          readPreference: config.readPreference,
          readConcern: config.readConcern,
        },
      ),
      collectionName,
      Object.values(types).some((fields) => COMPUTED_ROOT in fields),
    ),
    config.allowServerJavaScript,
  );
  const sessionContext = getSessionContext(db.client);

  const shouldAutoApply =
    config.schemaManagement === "auto" ||
    (config.schemaManagement !== "managed" && !isSchemaManaged());
  const insideSession = !!sessionContext.getSession();
  if (shouldAutoApply && !insideSession) {
    // Validator and indexes are one DDL block, serialised per database (see
    // ddl-lock.ts); both only issue driver commands, no re-entry possible.
    await withDatabaseDdlLock(db, async () => {
      await applyValidator(db, collectionName, storageUnion);
      await applyScopedMultiCollectionIndexes(collection, storageSchemas, {
        composites: normalized.indexes,
      });
    });
  }

  const tele = createOperationTracer(config.telemetry, {
    dbName: db.databaseName,
    collectionName,
    getSession: () => sessionContext.getSession(),
  });
  registerClientTelemetry(db.client, config.telemetry);

  // Whether spans carry the `mongodbee.scope` attribute. Disabled for
  // deployments whose scope values are PII-bearing (e.g. emails) : when
  // `false`, every scope attribute is set to `undefined`, which `prune()`
  // drops before the value ever reaches the SDK.
  const recordScope = config.telemetry?.recordScope !== false;
  const safeDelete = config.safeDelete ?? true;

  function assertScopeValue(id: unknown): string {
    if (id === null || id === undefined || id === "") {
      // `errorWithSafeMessage`: these validations can fire OUTSIDE an op span
      // (e.g. `scopeExists`/`scope` before `traced`), so inside a transaction a
      // throw lands on the `mongodb.transaction` span. The safe variant drops
      // the interpolated `received ...` value.
      throw errorWithSafeMessage(
        "scope(): scope value must be a non-empty string ; received " +
          (id === "" ? "empty string" : String(id)),
        "scope(): scope value must be a non-empty string",
      );
    }
    let parsed: unknown;
    try {
      parsed = v.parse(config.scope, id);
    } catch (err) {
      const detail = err instanceof Error ? err.message : String(err);
      // Safe variant drops both the raw scope value and the valibot detail —
      // either can embed the user-provided value.
      throw errorWithSafeMessage(
        `scope(): value "${String(id)}" does not validate against the ` +
          `configured scope schema: ${detail}`,
        "scope(): value does not validate against the configured scope schema",
      );
    }
    // Return the parse OUTPUT, not the raw input : if the scope schema
    // transforms (trim/lowercase/…), inserts store the transformed `_scope`
    // (they parse through `insertSchemas`), so every view filter MUST use that
    // same transformed value — otherwise documents become invisible to the
    // very view that inserted them.
    return String(parsed);
  }

  function assertNoReservedFields(doc: Record<string, unknown>) {
    for (const reserved of RESERVED_FIELDS) {
      if (reserved in doc) {
        throw new Error(
          `Cannot pass "${reserved}" in an insertOne/insertMany/updateOne ` +
            `document — it is injected automatically by the scoped view.`,
        );
      }
    }
  }

  /**
   * The `$set` / `$unset` / `$max` of a guarded write, each validated against
   * the type's dot-notation schema exactly like `updateOne`.
   */
  function scopedUpdateOps(
    operation: string,
    typeName: string,
    doc: Record<string, unknown>,
    max: Record<string, unknown> | undefined,
  ) {
    assertNoReservedFields(doc);
    if (max) assertNoReservedFields(max);
    for (const key of [...Object.keys(doc), ...Object.keys(max ?? {})]) {
      const root = key.split(".")[0];
      if (root !== key && (RESERVED_FIELDS.has(root) || root === "_id")) {
        throw new Error(
          `${operation}: "${key}" cannot be written, "${root}" is owned by the scoped view`,
        );
      }
    }
    const dotSchema = dotSchemaElements[typeName];
    if (!dotSchema) throw new Error(`${operation}: unknown type "${typeName}"`);
    return guardedUpdateOps(
      operation,
      { root: insertSchemas[typeName], dot: dotSchema },
      doc,
      max,
    );
  }

  function scopedInsertFields(
    typeName: string,
    scopeId: string,
    filter: Record<string, unknown>,
    values: Record<string, unknown>,
    setOnInsert: Record<string, unknown> | undefined,
    written: readonly string[],
  ): Record<string, unknown> {
    if (setOnInsert) assertNoReservedFields(setOnInsert);
    return upsertInsertFields({
      insertSchema: insertSchemas[typeName],
      filter,
      values,
      setOnInsert,
      written,
      injected: (candidate) => ({
        _id: candidate._id ?? `${typeName}:${newId()}`,
        _scope: scopeId,
      }),
      ignored: ["_type", "_scope"],
    });
  }

  function buildScopedView(scopeId: string): ScopedView<T, S> {
    function guardedWrite(
      operation: string,
      typeName: string,
      filter: Record<string, unknown>,
      doc: Record<string, unknown>,
      options: GuardedUpdateOptions<Record<string, unknown>> | undefined,
    ) {
      const { ops, written, inserted } = scopedUpdateOps(
        operation,
        typeName,
        doc,
        options?.max,
      );
      const upsert = options?.upsert === true;
      if (upsert) {
        const onInsert = scopedInsertFields(
          typeName,
          scopeId,
          filter,
          inserted,
          options?.setOnInsert,
          written,
        );
        if (Object.keys(onInsert).length > 0) ops.$setOnInsert = onInsert;
      }
      const owned = { _type: typeName, _scope: scopeId };
      const guard = upsert
        ? guardedUpsertFilter(operation, owned, filter)
        : guardedFilter(owned, filter);
      return { ops, guard, upsert };
    }

    async function insertStored(
      typeName: string,
      doc: unknown,
    ): Promise<{ id: string; stored: Record<string, unknown> }> {
      const record = doc as Record<string, unknown>;
      assertNoReservedFields(record);

      const schema = insertSchemas[typeName];
      const parsed = v.parse(schema, {
        ...record,
        // Auto-mint `_id` when the caller omits it, mirroring the
        // multiCollection contract. The per-type `_id` schema is often a
        // bare `refId(type)` (required, no default), so we cannot rely on a
        // `dbId` default here — without this, inserting such a type would
        // throw "Expected _id but received undefined".
        _id: record._id ?? `${typeName}:${newId()}`,
        _scope: scopeId,
      });

      const safeDoc = toStoredDocument(
        sanitizeForMongoDB(parsed, {
          undefinedBehavior: "remove",
          deep: true,
        }),
      );
      const session = sessionContext.getSession();
      const result = await collection.insertOne(safeDoc, { session });
      if (!result.acknowledged) throw new Error("Insert failed");
      return {
        id: toStringId(result.insertedId),
        stored: safeDoc as Record<string, unknown>,
      };
    }

    function returningPlan(
      typeName: string,
      operation: string,
    ): ReturningPlan<never> {
      return {
        label: `${operation}(${typeName}) in scope "${scopeId}"`,
        computed: typesWithComputed.has(typeName),
        decode: (doc) => parseStored(storageSchemas[typeName], doc) as never,
        readBack: (ids) =>
          findThrough(
            collection,
            {
              _id: { $in: ids.map(toStringId) },
              _type: typeName,
              _scope: scopeId,
            },
            undefined,
            { session: sessionContext.getSession() },
          ) as Promise<Record<string, unknown>[]>,
      };
    }

    async function insertManyStored(
      typeName: string,
      docs: readonly unknown[],
    ): Promise<{ ids: string[]; stored: Record<string, unknown>[] }> {
      const schema = insertSchemas[typeName];
      const safeDocs = docs.map((d) => {
        const record = d as Record<string, unknown>;
        assertNoReservedFields(record);
        const parsed = v.parse(schema, {
          ...record,
          _id: record._id ?? `${typeName}:${newId()}`,
          _scope: scopeId,
        });
        return toStoredDocument(
          sanitizeForMongoDB(parsed, {
            undefinedBehavior: "remove",
            deep: true,
          }),
        );
      });

      const session = sessionContext.getSession();
      const result = await collection.insertMany(safeDocs, { session });
      if (!result.acknowledged) throw new Error("Insert failed");
      return {
        ids: Object.values(result.insertedIds).map(toStringId),
        stored: safeDocs as Record<string, unknown>[],
      };
    }

    return {
      _scope: scopeId,

      async insertOne(type, doc) {
        const run = async () => (await insertStored(type as string, doc)).id;
        return traced(
          tele,
          "insertOne",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
          }),
          run,
          () => ({ [TA.INSERTED_COUNT]: 1 }),
        );
      },

      async insertOneReturning(type, doc) {
        const run = async () => {
          const typeName = type as string;
          const { id, stored } = await insertStored(typeName, doc);
          const [returned] = await returnInserted(
            returningPlan(typeName, "insertOneReturning"),
            { ids: [id], stored: [stored] },
          );
          return returned;
        };
        return traced(
          tele,
          "insertOne",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
          }),
          run,
          () => ({ [TA.INSERTED_COUNT]: 1 }),
        );
      },

      async insertMany(type, docs) {
        const run = async () =>
          (await insertManyStored(type as string, docs)).ids;
        return traced(
          tele,
          "insertMany",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.BATCH_SIZE]: docs.length,
          }),
          run,
          (ids) => ({ [TA.INSERTED_COUNT]: ids.length }),
        );
      },

      async insertManyReturning(type, docs) {
        const run = async () => {
          const typeName = type as string;
          return await returnInserted(
            returningPlan(typeName, "insertManyReturning"),
            await insertManyStored(typeName, docs),
          );
        };
        return traced(
          tele,
          "insertMany",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.BATCH_SIZE]: docs.length,
          }),
          run,
          (inserted) => ({ [TA.INSERTED_COUNT]: inserted.length }),
        );
      },

      async getById(type, id) {
        const run = async () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const raw = await findOneThrough(
            collection,
            { _id: toStringId(id), _type: typeName, _scope: scopeId },
            undefined,
            { session },
          );
          if (!raw) {
            throw errorWithSafeMessage(
              `getById(${typeName}, ${id}): no element found in scope "${scopeId}"`,
              `getById(${typeName}): no element found in scope`,
            );
          }
          return parseStored(storageSchemas[typeName], raw);
        };
        return traced(
          tele,
          "getById",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: "_id",
          }),
          run,
        );
      },

      async findOne(type, filter) {
        const run = async () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const conditions: Record<string, unknown>[] = [
            { _type: typeName },
            { _scope: scopeId },
          ];
          if (filter) conditions.push(toStoredFilter(filter));

          const raw = await findOneThrough(
            collection,
            { $and: conditions },
            undefined,
            { session },
          );
          if (!raw) return null;
          return parseStored(storageSchemas[typeName], raw);
        };
        return traced(
          tele,
          "findOne",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
        );
      },

      async find(type, filter, options) {
        const run = async () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const { validate = true, ...findOptions } = options ?? {};
          if (validate) {
            refuseProjection(
              "find",
              findOptions,
              "findProject(type, fields), or validate: false",
            );
          }
          const conditions: Record<string, unknown>[] = [
            { _type: typeName },
            { _scope: scopeId },
          ];
          if (filter) conditions.push(toStoredFilter(filter));

          const raw = await findThrough(
            collection,
            { $and: conditions },
            findOptions,
            readOpts(session, findOptions),
          );
          // `validate: false` skips the per-document parse for trusted hot-path
          // reads, returning the raw stored docs. Schema transforms are NOT
          // applied in that mode — opt out only when you don't depend on them.
          if (validate === false) {
            return raw;
          }
          const out: StoredOutput[] = [];
          for (const item of raw) {
            const parsed = v.safeParse(storageSchemas[typeName], item);
            if (parsed.success) out.push(parsed.output);
          }
          warnSkippedInvalid(
            log,
            collectionName,
            raw.length - out.length,
            "find",
          );
          return out;
        };
        return traced(
          tele,
          "find",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
          (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
        );
      },

      async findProject<
        K extends keyof T,
        P extends ProjectionPath<OutputDoc<T, K, S>>,
      >(
        type: K,
        fields: readonly P[],
        filter?: m.Filter<OutputDoc<T, K, S>>,
        options?: WithReadPreferenceInput<m.FindOptions>,
      ) {
        const run = async (): Promise<Projected<T, K, S, P>[]> => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const conditions: Record<string, unknown>[] = [
            { _type: typeName },
            { _scope: scopeId },
          ];
          if (filter) conditions.push(toStoredFilter(filter));
          const projection = buildProjection(fields as readonly string[]);
          const raw = await findThrough(
            collection,
            { $and: conditions },
            { ...options, projection },
            { ...readOpts(session, options), projection },
          );
          return raw as Projected<T, K, S, P>[];
        };
        return traced(
          tele,
          "findProject",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
          (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
        );
      },

      async findOneAny(filter) {
        const run = async () => {
          const session = sessionContext.getSession();
          const conditions: Record<string, unknown>[] = [{ _scope: scopeId }];
          if (filter) conditions.push(toStoredFilter(filter));
          const raw = await findOneThrough(
            collection,
            { $and: conditions },
            undefined,
            { session },
          );
          if (!raw) return null;
          return parseStored(storageUnion, raw);
        };
        return traced(
          tele,
          "findOneAny",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
        );
      },

      async findAny(filter, options) {
        const run = async () => {
          const session = sessionContext.getSession();
          const { validate = true, ...findOptions } = options ?? {};
          if (validate) {
            refuseProjection(
              "findAny",
              findOptions,
              "findProject(type, fields), or validate: false",
            );
          }
          const conditions: Record<string, unknown>[] = [{ _scope: scopeId }];
          if (filter) conditions.push(toStoredFilter(filter));
          const raw = await findThrough(
            collection,
            { $and: conditions },
            findOptions,
            readOpts(session, findOptions),
          );
          if (validate === false) return raw;
          const out: StoredOutput[] = [];
          for (const item of raw) {
            const parsed = v.safeParse(storageUnion, item);
            if (parsed.success) out.push(parsed.output);
          }
          warnSkippedInvalid(
            log,
            collectionName,
            raw.length - out.length,
            "findAny",
          );
          return out;
        };
        return traced(
          tele,
          "findAny",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
          (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
        );
      },

      distinct(type, field, filter, options) {
        const run = async () => {
          const conditions: Record<string, unknown>[] = [
            { _type: type as string },
            { _scope: scopeId },
          ];
          if (filter) conditions.push(toStoredFilter(filter));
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
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
          (values) => ({ [TA.RETURNED_ROWS]: values.length }),
        );
      },

      countDocuments(type, filter, options) {
        const run = () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const conditions: Record<string, unknown>[] = [
            { _type: typeName },
            { _scope: scopeId },
          ];
          if (filter) conditions.push(toStoredFilter(filter));
          return collection.countDocuments(
            { $and: conditions },
            readOpts(session, options),
          );
        };
        return traced(
          tele,
          "countDocuments",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
        );
      },

      async deleteId(type, id) {
        const run = async () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const result = await collection.deleteOne(
            {
              _id: toStringId(id),
              _type: typeName,
              _scope: scopeId,
            },
            { session },
          );
          if (!result.acknowledged) throw new Error("Delete failed");
          if (result.deletedCount === 0) {
            throw errorWithSafeMessage(
              `deleteId(${typeName}, ${id}): no element found in scope "${scopeId}"`,
              `deleteId(${typeName}): no element found in scope`,
            );
          }
          return result.deletedCount;
        };
        return traced(
          tele,
          "deleteId",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: "_id",
          }),
          run,
        );
      },

      async deleteIds(type, ids) {
        const run = async () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const result = await collection.deleteMany(
            {
              _id: { $in: ids },
              _type: typeName,
              _scope: scopeId,
            },
            { session },
          );
          if (!result.acknowledged) throw new Error("Delete failed");
          return result.deletedCount;
        };
        return traced(
          tele,
          "deleteIds",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: "_id",
            [TA.BATCH_SIZE]: ids.length,
          }),
          run,
          (count) => ({ [TA.DELETED_COUNT]: count }),
        );
      },

      async deleteMany(type, filter) {
        const run = async () => {
          const typeName = type as string;
          const own = toStoredFilter(filter);
          // `{}` means what it says: the type and the scope bound the delete.
          const wholeType = filter !== undefined && !Object.keys(own).length;
          if (safeDelete && !wholeType && saysNothing(own)) {
            throw new Error("Filter is empty");
          }
          const session = sessionContext.getSession();
          const result = await collection.deleteMany(
            guardedFilter({ _type: typeName, _scope: scopeId }, own),
            { session },
          );
          if (!result.acknowledged) throw new Error("Delete failed");
          return result.deletedCount;
        };
        return traced(
          tele,
          "deleteMany",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
          (count) => ({ [TA.DELETED_COUNT]: count }),
        );
      },

      async updateOne(type, id, doc, options) {
        const run = async (op?: OpContext) => {
          const typeName = type as string;
          // Validated before the retry: a validation error is not a transient conflict.
          const { ops: updateOps } = scopedUpdateOps(
            "updateOne",
            typeName,
            doc as Record<string, unknown>,
            undefined,
          );
          if (Object.keys(updateOps).length === 0) return 0;

          return retryOnWriteConflict(
            async () => {
              const session = sessionContext.getSession();
              const result = await collection.updateOne(
                {
                  _id: toStringId(id),
                  _type: typeName,
                  _scope: scopeId,
                },
                updateOps,
                {
                  session,
                  ...(options?.arrayFilters && {
                    arrayFilters: options.arrayFilters,
                  }),
                },
              );
              if (!result.acknowledged) throw new Error("Update failed");
              if (result.matchedCount === 0) {
                throw errorWithSafeMessage(
                  `updateOne(${typeName}, ${id}): no element found in scope "${scopeId}"`,
                  `updateOne(${typeName}): no element found in scope`,
                );
              }
              return result.modifiedCount;
            },
            op ? { onRetry: op.onRetry } : undefined,
          );
        };
        return traced(
          tele,
          "updateOne",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.UPDATE_FIELDS]: Object.keys(doc).length,
          }),
          run,
          (modified) => ({ [TA.MODIFIED_COUNT]: modified }),
        );
      },

      async updateMany(ops) {
        const run = async (op?: OpContext) => {
          const bulkOps: m.AnyBulkWriteOperation<StoredDocument>[] = [];
          for (const typeName in ops) {
            const items = ops[typeName as keyof T];
            if (!items) continue;
            for (const id in items) {
              const partial = items[id];
              if (!partial) continue;
              const { ops: updateOps } = scopedUpdateOps(
                "updateMany",
                typeName,
                partial as Record<string, unknown>,
                undefined,
              );
              if (Object.keys(updateOps).length === 0) continue;
              bulkOps.push({
                updateOne: {
                  filter: {
                    _id: id,
                    _type: typeName,
                    _scope: scopeId,
                  },
                  update: updateOps,
                },
              });
            }
          }
          // Set BATCH_SIZE before the empty-batch early return so no-op spans
          // still carry a (zero) batch size.
          op?.setAttributes({ [TA.BATCH_SIZE]: bulkOps.length });
          if (bulkOps.length === 0) return 0;

          return retryOnWriteConflict(
            async () => {
              const session = sessionContext.getSession();
              const result = await collection.bulkWrite(bulkOps, { session });
              return result.modifiedCount;
            },
            op ? { onRetry: op.onRetry } : undefined,
          );
        };
        return traced(
          tele,
          "updateMany",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: Object.keys(ops),
          }),
          run,
          (modified) => ({ [TA.MODIFIED_COUNT]: modified }),
        );
      },

      async updateWhere(type, filter, doc, options) {
        const run = async (op?: OpContext) => {
          const { ops, guard, upsert } = guardedWrite(
            "updateWhere",
            type as string,
            filter as Record<string, unknown>,
            doc as Record<string, unknown>,
            options as
              | GuardedUpdateOptions<Record<string, unknown>>
              | undefined,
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
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
            [TA.UPDATE_FIELDS]: Object.keys(doc).length,
          }),
          run,
          (result) => ({ [TA.MODIFIED_COUNT]: result.modified }),
        );
      },

      async findOneAndUpdate(type, filter, doc, options) {
        const run = async (op?: OpContext) => {
          const typeName = type as string;
          const { ops, guard, upsert } = guardedWrite(
            "findOneAndUpdate",
            typeName,
            filter as Record<string, unknown>,
            doc as Record<string, unknown>,
            options as
              | GuardedUpdateOptions<Record<string, unknown>>
              | undefined,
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
          return parseStored(storageSchemas[typeName], raw);
        };
        return traced(
          tele,
          "findOneAndUpdate",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
            [TA.UPDATE_FIELDS]: Object.keys(doc).length,
          }),
          run,
        );
      },

      async aggregate<R extends m.Document = m.Document>(
        stageBuilder: (stage: ScopedStageBuilder<T>) => AggregationStage[],
      ) {
        const run = async () => {
          const stage = buildScopedStageBuilder<T>(collectionName, {
            kind: "single",
            id: scopeId,
          });
          const userPipeline = stageBuilder(stage);
          // First stage always narrows to the bound scope. All subsequent
          // stages operate on the scoped subset only.
          const pipeline: AggregationStage[] = [
            { $match: { _scope: scopeId } },
            ...userPipeline,
          ];
          const session = sessionContext.getSession();
          return await aggregateThrough<StoredDocument, R>(
            collection,
            pipeline,
            undefined,
            { session },
          );
        };
        return traced(
          tele,
          "aggregate",
          () => ({ [TA.SCOPE]: recordScope ? scopeId : undefined }),
          run,
          (rows) => ({ [TA.RETURNED_ROWS]: rows.length }),
        );
      },

      async paginate<K extends keyof T, EN = OutputDoc<T, K, S>, R = EN>(
        type: K,
        filter?: m.Filter<OutputDoc<T, K, S>>,
        options?: ScopedPaginateOptions<T, K, S, EN, R>,
      ): Promise<Page<R>> {
        const run = async () => {
          const typeName = type as string;
          const { skipTotal = false, peek = false } = options || {};
          const requestedLimit = options?.limit ?? 100;
          let limit = peek ? requestedLimit + 1 : requestedLimit;
          const afterId = options?.afterId;
          const beforeId = options?.beforeId;
          const prepare = options?.prepare;
          const customFilter = options?.filter;
          const format = options?.format;
          const pipelineBuilder = options?.pipeline;
          const sortPipelineBuilder = options?.sortPipeline;
          const sortInput = options?.sort ?? { _id: 1 };
          const session = sessionContext.getSession();
          const scanOptions =
            options?.hint === undefined
              ? { session }
              : { session, hint: options.hint };
          const countOptions =
            options?.countHint === undefined
              ? scanOptions
              : { session, hint: options.countHint };

          // Normalize sort + direction-following `_id` tie-break (see
          // normalizePaginateSort for why the tie-break is not a fixed `1`).
          const sortObj = normalizePaginateSort(sortInput);
          let sort: Record<string, 1 | -1> = { ...sortObj };

          // Scope + type are non-bypassable; the user filter narrows further.
          const baseQuery: Record<string, unknown>[] = [
            { _scope: scopeId },
            { _type: typeName },
          ];
          if (filter) baseQuery.push(toStoredFilter(filter));

          // User pipelines (scope-aware builder). `pipeline` is used for BOTH
          // the count and the data fetch so `total` reflects docs that survive
          // the WHOLE pipeline (e.g. a $lookup-based JOIN filter), not just
          // the base scope+type match. `sortPipeline` feeds the sort (and the
          // cursor), so it participates in every pipeline, counts included.
          const stageBuilder = buildScopedStageBuilder<T>(collectionName, {
            kind: "single",
            id: scopeId,
          });
          const userPipeline = pipelineBuilder
            ? pipelineBuilder(stageBuilder)
            : [];
          const sortStages = sortPipelineBuilder
            ? sortPipelineBuilder(stageBuilder)
            : [];
          assertSortResolvableBeforePipeline(
            Object.keys(sortObj),
            sortStages,
            userPipeline,
          );
          assertSortCrossesNoArray(
            Object.keys(sortObj),
            [storageSchemas[typeName]],
            sortStages,
          );
          const sortMachinery =
            sortStages.length > 0 ? buildSortMachinery(sortObj) : null;

          // Resolve the anchor THROUGH the sort pipeline: the sort key may
          // only exist after those stages run (e.g. a $lookup'ed field), so a
          // raw findOne would yield `undefined` anchor values and a cursor
          // that restarts at page 1. Scope+type stay non-bypassable.
          const resolveSortPipelineAnchor = async (
            anchorId: string,
            label: "afterId" | "beforeId",
          ): Promise<Record<string, unknown>> => {
            const rows = await collection
              .aggregate(
                [
                  {
                    $match: {
                      _id: toStringId(anchorId),
                      _scope: scopeId,
                      _type: typeName,
                    },
                  },
                  ...sortStages,
                  { $limit: 1 },
                ],
                { session },
              )
              .toArray();
            if (rows[0]) return rows[0] as Record<string, unknown>;
            // Fail loud, and say WHY: a dropped anchor (a $match inside
            // sortPipeline excluded it) is a different caller bug than a
            // stale/cross-scope id.
            const exists = await collection.findOne(
              { _id: toStringId(anchorId), _scope: scopeId, _type: typeName },
              { session },
            );
            if (exists) {
              throw errorWithSafeMessage(
                `paginate: ${label} "${anchorId}" was dropped by ` +
                  `\`sortPipeline\` — cannot anchor the page (the anchor ` +
                  `must survive the sort pipeline)`,
                `paginate: ${label} was dropped by \`sortPipeline\` — ` +
                  `cannot anchor the page`,
              );
            }
            throw errorWithSafeMessage(
              `paginate: ${label} "${anchorId}" was not found as type ` +
                `"${typeName}" in scope "${scopeId}" — cannot anchor the page`,
              `paginate: ${label} was not found as type "${typeName}" in ` +
                `scope — cannot anchor the page`,
            );
          };

          // Resolve the anchor and build the flat cursor DNF branches — see
          // paginate-sort.ts for the null-boundary and rooted-$or reasoning.
          // The anchor is fetched WITHIN the bound scope, so a cross-scope id
          // can never seed a cursor.
          const buildCursorBranches = async (
            anchorId: string,
            direction: "after" | "before",
          ): Promise<Record<string, unknown>[] | null> => {
            const anchor = await collection.findOne(
              { _id: toStringId(anchorId), _scope: scopeId, _type: typeName },
              { session },
            );
            if (!anchor) return null;
            return buildCursorLadderBranches({
              sortObj,
              anchorDoc: anchor as Record<string, unknown>,
              direction,
              nonNullable: NON_NULLABLE_SORT_FIELDS,
            });
          };

          // Resolve the (mutually exclusive) cursor. Backward paging walks the
          // reversed sort and re-reverses the page below. With a sortPipeline,
          // the cursor is an $expr ladder over the hidden normalized sort keys
          // (see paginate-sort.ts) — query operators would silently drop
          // parents whose sort key is missing (e.g. no joined doc).
          let cursorBranches: Record<string, unknown>[] | null = null;
          let exprCursor: AggregationStage | null = null;
          if (afterId) {
            if (!afterId.startsWith(`${typeName}:`)) {
              throw new Error(
                `paginate: invalid afterId format — expected "${typeName}:..." prefix`,
              );
            }
            if (sortMachinery) {
              const anchor = await resolveSortPipelineAnchor(
                afterId,
                "afterId",
              );
              exprCursor = buildExprCursorFilter(
                sortMachinery,
                anchor,
                "after",
              );
            } else {
              cursorBranches = await buildCursorBranches(afterId, "after");
              // Anchor must exist WITHIN this scope+type. This API is new, so we
              // fail loud rather than silently restart at page 1 with a bogus
              // position (as the previous impl did) — a stale/cross-scope id is a
              // caller bug, not "start over".
              if (cursorBranches === null) {
                throw errorWithSafeMessage(
                  `paginate: afterId "${afterId}" was not found as type ` +
                    `"${typeName}" in scope "${scopeId}" — cannot anchor the page`,
                  `paginate: afterId was not found as type "${typeName}" in ` +
                    `scope — cannot anchor the page`,
                );
              }
            }
          } else if (beforeId) {
            if (!beforeId.startsWith(`${typeName}:`)) {
              throw new Error(
                `paginate: invalid beforeId format — expected "${typeName}:..." prefix`,
              );
            }
            if (sortMachinery) {
              const anchor = await resolveSortPipelineAnchor(
                beforeId,
                "beforeId",
              );
              exprCursor = buildExprCursorFilter(
                sortMachinery,
                anchor,
                "before",
              );
            } else {
              cursorBranches = await buildCursorBranches(beforeId, "before");
              if (cursorBranches === null) {
                throw errorWithSafeMessage(
                  `paginate: beforeId "${beforeId}" was not found as type ` +
                    `"${typeName}" in scope "${scopeId}" — cannot anchor the page`,
                  `paginate: beforeId was not found as type "${typeName}" in ` +
                    `scope — cannot anchor the page`,
                );
              }
            }
            const reversed: Record<string, 1 | -1> = {};
            for (const [f, d] of Object.entries(sortObj)) {
              reversed[f] = (d === 1 ? -1 : 1) as 1 | -1;
            }
            sort = reversed;
          }

          // Count helper for the sortPipeline path. Counts MUST mirror the
          // data assembly (base → sortPipeline → normalize → cursor):
          // applying the $expr cursor to a pipeline that never ran the sort
          // stages would compare against fields that don't exist and corrupt
          // `position`.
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

          // total + position. `position` is the 0-based count of docs preceding
          // the current page's first row (0 on the first page). `-1` marks the
          // backward path, where the absolute position is resolved post-fetch.
          let total: number | undefined;
          let position: number | undefined;
          if (!skipTotal) {
            if (sortMachinery) {
              total = await countViaSortPipeline(sortMachinery, null);
              if (afterId) {
                position =
                  total -
                  (await countViaSortPipeline(sortMachinery, exprCursor));
              } else if (beforeId) {
                position = -1;
              } else {
                position = 0;
              }
            } else if (userPipeline.length > 0) {
              const countPipeline: AggregationStage[] = countingPipeline([
                { $match: { $and: baseQuery } },
                ...userPipeline,
              ]);
              const totalResult = await collection
                .aggregate(countPipeline, countOptions)
                .toArray();
              total = (totalResult[0]?.total as number | undefined) ?? 0;
              if (afterId) {
                if (cursorBranches) {
                  const afterPipeline: AggregationStage[] = countingPipeline([
                    { $match: composeCursorQuery(baseQuery, cursorBranches) },
                    ...userPipeline,
                  ]);
                  const afterResult = await collection
                    .aggregate(afterPipeline, countOptions)
                    .toArray();
                  const afterCount =
                    (afterResult[0]?.total as number | undefined) ?? 0;
                  position = total - afterCount;
                } else {
                  position = 1;
                }
              } else if (beforeId) {
                position = -1;
              } else {
                position = 0;
              }
            } else {
              total = await collection.countDocuments(
                { $and: baseQuery },
                countOptions,
              );
              if (afterId) {
                if (cursorBranches) {
                  const afterCount = await collection.countDocuments(
                    composeCursorQuery(baseQuery, cursorBranches),
                    countOptions,
                  );
                  position = total - afterCount;
                } else {
                  position = 1;
                }
              } else if (beforeId) {
                position = -1;
              } else {
                position = 0;
              }
            }
          }

          const finalQuery = cursorBranches
            ? composeCursorQuery(baseQuery, cursorBranches)
            : { $and: baseQuery };

          // Find-path server cap: bound the query at `limit` UNLESS a `filter(doc)`
          // callback is set — a rejecting filter can shrink the page, so we keep
          // the cursor open past `limit` and stop in JS instead. With no filter the
          // cap makes it a bounded top-`limit` query (index-friendly). The pipeline
          // path never server-caps (see below): it asks for a `limit`-row batch.
          const serverCap = customFilter ? undefined : limit;
          const pageOptions = {
            ...scanOptions,
            ...pageBatchSize(limit, customFilter),
          };

          const findRows = (query: Record<string, unknown>) =>
            collection.find(query, scanOptions).sort(sort as m.Sort);
          // Rows the server cap still allows; undefined on an uncapped cursor.
          let unread: number | undefined;
          let lastRead: StoredDocument | undefined;

          let cursor:
            | m.FindCursor<StoredDocument>
            | m.AggregationCursor<StoredDocument>;
          if (sortMachinery) {
            // sortPipeline path: the stages the sort depends on ($lookup, …)
            // necessarily run over the whole scoped+filtered set — the sort
            // needs every value. The after-sort `pipeline` stays lazy over
            // the ~`limit` docs the JS loop consumes.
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
          } else if (userPipeline.length > 0) {
            // `$sort` goes BEFORE the user pipeline so it can ride an index, and
            // so the expensive pipeline stages ($lookup, …) run LAZILY — only for
            // the `limit`-row batches the JS loop consumes before it closes the
            // cursor, not for the whole cursor-filtered set. No server-side `$limit` here:
            // a filtering pipeline can shrink the page, so `limit` is enforced
            // JS-side (which is also what lets the cursor close early).
            // Sorting on a field this pipeline computes is impossible in this
            // slot BY DESIGN (the sort has already run) — that is what
            // `sortPipeline` is for (the branch above).
            const dataPipeline: AggregationStage[] = [
              { $match: finalQuery },
              { $sort: sort },
              ...userPipeline,
            ];
            cursor = collection.aggregate(dataPipeline, pageOptions);
          } else {
            const rows = findRows(finalQuery);
            cursor = serverCap === undefined ? rows : rows.limit(serverCap);
            unread = serverCap;
          }

          // Stream rows: the `limit` is applied in JS so a rejecting
          // `filter(doc)` can shrink the page below `limit` while the cursor
          // keeps yielding more candidates. `hardLimit` bounds a pathological
          // filter that rejects everything.
          let hardLimit = 10_000;
          let skippedInvalid = 0;
          const data: R[] = [];
          try {
            while (hardLimit-- > 0 && limit > 0) {
              // The cap counted rows the schema refused: the page goes on after
              // the last row read.
              if (unread === 0 && lastRead) {
                await cursor.close();
                const following = buildCursorLadderBranches({
                  sortObj,
                  anchorDoc: lastRead,
                  direction: beforeId ? "before" : "after",
                  nonNullable: NON_NULLABLE_SORT_FIELDS,
                });
                cursor = findRows(
                  composeCursorQuery(baseQuery, following),
                ).limit(limit);
                unread = limit;
              }
              const doc = await cursor.next();
              if (!doc) break;
              lastRead = doc;
              if (unread !== undefined) unread--;
              const parsed = v.safeParse(storageSchemas[typeName], doc);
              if (!parsed.success) {
                skippedInvalid++;
                continue;
              }
              const validatedDoc: OutputDoc<T, K, S> =
                pipelineBuilder || sortPipelineBuilder
                  ? { ...doc, ...parsed.output }
                  : parsed.output;
              const enriched = prepare
                ? await prepare(validatedDoc)
                : (validatedDoc as EN);
              const keep = (await customFilter?.(enriched)) ?? true;
              if (!keep) continue;
              const finalDoc = format
                ? await format(enriched)
                : (enriched as unknown as R);
              data.push(finalDoc);
              limit--;
            }
          } finally {
            await cursor.close();
          }

          // peek: the extra row signals "more after this page" without a count.
          let hasMore: boolean | undefined;
          if (peek) {
            if (data.length > requestedLimit) {
              hasMore = true;
              data.pop();
            } else {
              hasMore = false;
            }
          }

          // Backward page came back in reversed order — restore forward order and
          // resolve the absolute position now that the page length is known.
          if (beforeId) {
            data.reverse();
            if (!skipTotal) {
              if (sortMachinery) {
                // exprCursor is always set here — the anchor resolution above
                // throws instead of returning null.
                const beforeCount = exprCursor
                  ? await countViaSortPipeline(sortMachinery, exprCursor)
                  : 0;
                position = Math.max(0, beforeCount - data.length);
              } else if (cursorBranches) {
                // The before-count must be computed through the SAME shape as
                // `total`: when a user pipeline exists, count via the
                // aggregate($count) form so `position` stays consistent with a
                // pipeline-aware `total` (a plain countDocuments would ignore the
                // pipeline's filtering stages).
                let beforeCount: number;
                if (userPipeline.length > 0) {
                  const beforePipeline: AggregationStage[] = countingPipeline([
                    { $match: composeCursorQuery(baseQuery, cursorBranches) },
                    ...userPipeline,
                  ]);
                  const beforeResult = await collection
                    .aggregate(beforePipeline, countOptions)
                    .toArray();
                  beforeCount =
                    (beforeResult[0]?.total as number | undefined) ?? 0;
                } else {
                  beforeCount = await collection.countDocuments(
                    composeCursorQuery(baseQuery, cursorBranches),
                    countOptions,
                  );
                }
                position = Math.max(0, beforeCount - data.length);
              } else {
                position = 0;
              }
            }
          }

          warnSkippedInvalid(log, collectionName, skippedInvalid);
          return {
            total,
            position,
            data: data,
            ...(peek ? { hasMore } : {}),
            ...(skippedInvalid > 0 && { skippedInvalid }),
          };
        };
        return traced(
          tele,
          "paginate",
          () => ({
            [TA.SCOPE]: recordScope ? scopeId : undefined,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(filter),
          }),
          run,
          (result) => ({ [TA.RETURNED_ROWS]: result.data.length }),
        );
      },
    };
  }

  function buildReadOnlyView(
    scopeIds: string[] | null,
  ): ReadOnlyMultiScopeView<T, S> {
    // scopeIds: array of scope ids (may be empty), or null for unscoped.
    const filter: ScopeFilterShape =
      scopeIds === null
        ? null
        : scopeIds.length === 1
          ? { kind: "single", id: scopeIds[0] }
          : { kind: "multi", ids: scopeIds };

    function scopeMatch(): Record<string, unknown> | null {
      if (scopeIds === null) return null;
      if (scopeIds.length === 0) return { _scope: { $in: [] } };
      if (scopeIds.length === 1) return { _scope: scopeIds[0] };
      return { _scope: { $in: scopeIds } };
    }

    // Telemetry: a multi-scope view reports its scope ids as an array; the
    // unscoped view (scopeIds === null) carries no scope attribute at all.
    // Only allocated when telemetry is enabled and scope recording is on —
    // when `recordScope` is false the attribute is entirely absent.
    const scopeAttr =
      tele && recordScope && scopeIds !== null ? [...scopeIds] : undefined;

    return {
      _scopes: scopeIds === null ? [] : [...scopeIds],

      async findOne(type, userFilter) {
        const run = async () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const conditions: Record<string, unknown>[] = [{ _type: typeName }];
          const sm = scopeMatch();
          if (sm) conditions.push(sm);
          if (userFilter) {
            conditions.push(toStoredFilter(userFilter));
          }

          const raw = await findOneThrough(
            collection,
            { $and: conditions },
            undefined,
            { session },
          );
          if (!raw) return null;
          return parseStored(storageSchemas[typeName], raw);
        };
        return traced(
          tele,
          "findOne",
          () => ({
            [TA.SCOPE]: scopeAttr,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(userFilter),
          }),
          run,
        );
      },

      async find(type, userFilter, options) {
        const run = async () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const { validate = true, ...findOptions } = options ?? {};
          if (validate) {
            refuseProjection(
              "find",
              findOptions,
              "findProject(type, fields), or validate: false",
            );
          }
          const conditions: Record<string, unknown>[] = [{ _type: typeName }];
          const sm = scopeMatch();
          if (sm) conditions.push(sm);
          if (userFilter) {
            conditions.push(toStoredFilter(userFilter));
          }

          const raw = await findThrough(
            collection,
            { $and: conditions },
            findOptions,
            readOpts(session, findOptions),
          );
          if (validate === false) return raw;
          const out: StoredOutput[] = [];
          for (const item of raw) {
            const parsed = v.safeParse(storageSchemas[typeName], item);
            if (parsed.success) out.push(parsed.output);
          }
          warnSkippedInvalid(
            log,
            collectionName,
            raw.length - out.length,
            "find",
          );
          return out;
        };
        return traced(
          tele,
          "find",
          () => ({
            [TA.SCOPE]: scopeAttr,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(userFilter),
          }),
          run,
          (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
        );
      },

      async findProject<
        K extends keyof T,
        P extends ProjectionPath<OutputDoc<T, K, S>>,
      >(
        type: K,
        fields: readonly P[],
        userFilter?: m.Filter<OutputDoc<T, K, S>>,
        options?: WithReadPreferenceInput<m.FindOptions>,
      ) {
        const run = async (): Promise<Projected<T, K, S, P>[]> => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const conditions: Record<string, unknown>[] = [{ _type: typeName }];
          const sm = scopeMatch();
          if (sm) conditions.push(sm);
          if (userFilter) {
            conditions.push(toStoredFilter(userFilter));
          }
          const projection = buildProjection(fields as readonly string[]);
          const raw = await findThrough(
            collection,
            { $and: conditions },
            { ...options, projection },
            { ...readOpts(session, options), projection },
          );
          return raw as Projected<T, K, S, P>[];
        };
        return traced(
          tele,
          "findProject",
          () => ({
            [TA.SCOPE]: scopeAttr,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(userFilter),
          }),
          run,
          (docs) => ({ [TA.RETURNED_ROWS]: docs.length }),
        );
      },

      distinct(type, field, userFilter, options) {
        const run = async () => {
          const conditions: Record<string, unknown>[] = [
            { _type: type as string },
          ];
          const sm = scopeMatch();
          if (sm) conditions.push(sm);
          if (userFilter) conditions.push(toStoredFilter(userFilter));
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
            [TA.SCOPE]: scopeAttr,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(userFilter),
          }),
          run,
          (values) => ({ [TA.RETURNED_ROWS]: values.length }),
        );
      },

      countDocuments(type, userFilter, options) {
        const run = () => {
          const typeName = type as string;
          const session = sessionContext.getSession();
          const conditions: Record<string, unknown>[] = [{ _type: typeName }];
          const sm = scopeMatch();
          if (sm) conditions.push(sm);
          if (userFilter) {
            conditions.push(toStoredFilter(userFilter));
          }

          return collection.countDocuments(
            { $and: conditions },
            readOpts(session, options),
          );
        };
        return traced(
          tele,
          "countDocuments",
          () => ({
            [TA.SCOPE]: scopeAttr,
            [TA.DOC_TYPE]: String(type),
            [TA.FILTER_KEYS]: filterKeys(userFilter),
          }),
          run,
        );
      },

      async aggregate<R extends m.Document = m.Document>(
        stageBuilder: (stage: ScopedStageBuilder<T>) => AggregationStage[],
      ) {
        const run = async () => {
          const stage = buildScopedStageBuilder<T>(collectionName, filter);
          const userPipeline = stageBuilder(stage);
          const pipeline: AggregationStage[] = [];
          const sm = scopeMatch();
          if (sm) pipeline.push({ $match: sm });
          pipeline.push(...userPipeline);
          const session = sessionContext.getSession();
          return await aggregateThrough<StoredDocument, R>(
            collection,
            pipeline,
            undefined,
            { session },
          );
        };
        return traced(
          tele,
          "aggregate",
          () => ({ [TA.SCOPE]: scopeAttr }),
          run,
          (rows) => ({ [TA.RETURNED_ROWS]: rows.length }),
        );
      },
    };
  }

  const unscopedView: UnscopedView<T, S> = config.allowUnscoped
    ? buildReadOnlyView(null)
    : new Proxy({} as UnscopedView<T, S>, {
        get(_target, prop) {
          if (prop === "_scopes") return [];
          // Let thenable checks (`then`), JSON serialization (`toJSON`) and any
          // inspection symbol (Symbol.toStringTag / Symbol.iterator / Node's
          // util.inspect.custom, …) probe the object harmlessly — otherwise a
          // bare `console.log(catalog)` or an accidental `await catalog.unscoped`
          // would explode. Only the real view methods stay guarded.
          if (
            typeof prop === "symbol" ||
            prop === "then" ||
            prop === "toJSON"
          ) {
            return undefined;
          }
          throw new Error(
            `unscoped: access to "${String(
              prop,
            )}" is disabled. Set { allowUnscoped: true } on the ` +
              `scopedMultiCollection config to enable cross-scope reads.`,
          );
        },
      });

  return {
    scope(id) {
      const validated = assertScopeValue(id);
      return buildScopedView(validated);
    },
    scopes(ids) {
      const validated = ids.map((id) => assertScopeValue(id));
      return buildReadOnlyView(validated);
    },
    unscoped: unscopedView,

    async listScopes() {
      const run = async () => {
        const session = sessionContext.getSession();
        const values = await collection.distinct("_scope", {}, { session });
        return values.filter((v): v is string => typeof v === "string");
      };
      return traced(tele, "listScopes", undefined, run, (scopes) => ({
        [TA.RETURNED_ROWS]: scopes.length,
      }));
    },

    async scopeExists(id) {
      const validated = assertScopeValue(id);
      const run = async () => {
        const session = sessionContext.getSession();
        const count = await collection.countDocuments(
          { _scope: validated },
          { session, limit: 1 },
        );
        return count > 0;
      };
      return traced(
        tele,
        "scopeExists",
        () => ({
          [TA.SCOPE]: recordScope ? validated : undefined,
        }),
        run,
      );
    },

    async dropScope(id, options) {
      if (!options || options.confirm !== true) {
        throw new Error(
          "dropScope() requires { confirm: true } to proceed — the operation " +
            "deletes every document of the scope and is irreversible.",
        );
      }
      const validated = assertScopeValue(id);
      const run = async () => {
        const session = sessionContext.getSession();
        const result = await collection.deleteMany(
          { _scope: validated },
          { session },
        );
        if (!result.acknowledged) throw new Error("dropScope: delete failed");
        return result.deletedCount;
      };
      return traced(
        tele,
        "dropScope",
        () => ({ [TA.SCOPE]: recordScope ? validated : undefined }),
        run,
        (count) => ({ [TA.DELETED_COUNT]: count }),
      );
    },

    async scopeStats(id) {
      const validated = assertScopeValue(id);
      const run = async () => {
        const session = sessionContext.getSession();
        const cursor = collection.aggregate(
          [
            { $match: { _scope: validated } },
            { $group: { _id: "$_type", count: { $sum: 1 } } },
          ],
          { session },
        );
        const groups = await cursor.toArray();
        const byType: Record<string, number> = {};
        let total = 0;
        for (const g of groups as { _id: string; count: number }[]) {
          byType[g._id] = g.count;
          total += g.count;
        }
        return { total, byType: byType };
      };
      return traced(
        tele,
        "scopeStats",
        () => ({ [TA.SCOPE]: recordScope ? validated : undefined }),
        run,
        (stats) => ({ [TA.RETURNED_ROWS]: Object.keys(stats.byType).length }),
      );
    },

    withSession: sessionContext.withSession,

    collection: ambientSessionCollection(collection),

    async drop(options) {
      // Guard runs INSIDE `run` so a misuse (missing `{ force: true }`) still
      // emits an ERROR span — mirroring `multiCollection().drop`.
      const run = async () => {
        if (!options?.force) {
          throw new Error(
            "drop() requires { force: true } to proceed — the operation " +
              "deletes the underlying collection and all its data.",
          );
        }
        const session = sessionContext.getSession();
        return await collection.drop({ session });
      };
      return traced(tele, "drop", undefined, run);
    },
  };
}

// -------- Stage builder (aggregate) -------------------------------------

/**
 * Build the `_scope` constraint to inject into lookup sub-pipelines, as a
 * query-operator VALUE for the `_scope` key.
 * - `null` means no scope filter (unscoped admin view)
 * - single id → direct equality on `_scope`
 * - multiple ids → `$in` on `_scope`
 */
type ScopeFilterShape =
  | null
  | { kind: "single"; id: string }
  | { kind: "multi"; ids: string[] };

function scopeQueryValue(filter: ScopeFilterShape): unknown {
  if (!filter) return null;
  if (filter.kind === "single") return filter.id;
  return { $in: filter.ids };
}

/**
 * Build a stage builder bound to a scope filter. Lookups inject the same
 * scope constraint into the joined sub-pipeline so cross-scope leakage is
 * structurally impossible (single scope) or limited to the declared set
 * (multi-scope view).
 *
 * When `scopeFilter` is `null` (unscoped admin), no `_scope` constraint is
 * added — every doc is reachable.
 */
function buildScopedStageBuilder<T extends ScopedMultiCollectionTypes>(
  collectionName: string,
  scopeFilter: ScopeFilterShape,
): ScopedStageBuilder<T> {
  const scopeValue = scopeQueryValue(scopeFilter);
  // First $match of a lookup sub-pipeline: the constants (_type, _scope) as
  // query operators, nothing else. The join key is the lookup's own
  // localField / foreignField (see lookupBaseMatch in multi-collection.ts for
  // the measurement behind it). The object is library-built and user
  // sub-pipeline stages are appended AFTER it, so the `_scope` constraint can
  // only be narrowed, never dropped or overridden.
  const lookupBaseMatch = (typeName?: string): AggregationStage => ({
    $match: {
      ...(typeName !== undefined ? { _type: typeName } : {}),
      ...(scopeValue !== null ? { _scope: scopeValue } : {}),
    },
  });
  const joinInto = (
    localField: string,
    foreignField: string,
    typeName: string | undefined,
    asOrOptions:
      | string
      | {
          as?: string;
          pipeline?: (stage: ScopedStageBuilder<T>) => AggregationStage[];
          let?: Record<string, unknown>;
        }
      | undefined,
  ): AggregationStage => {
    if (typeof asOrOptions === "string") {
      return {
        $lookup: {
          from: collectionName,
          localField,
          foreignField,
          let: { localValue: `$${localField}` },
          pipeline: [lookupBaseMatch(typeName)],
          as: asOrOptions,
        },
      };
    }
    const options = asOrOptions || {};
    const as = options.as || localField;
    assertLetDoesNotShadowJoinBinding(options.let);
    const basePipeline: AggregationStage[] = [lookupBaseMatch(typeName)];
    if (options.pipeline) {
      basePipeline.push(...options.pipeline(stage));
    }
    return {
      $lookup: {
        from: collectionName,
        localField,
        foreignField,
        // Join binding spread LAST so it can never be shadowed.
        let: { ...(options.let || {}), localValue: `$${localField}` },
        pipeline: basePipeline,
        as,
      },
    };
  };
  const stage: ScopedStageBuilder<T> = {
    match: (type, filter) => ({
      $match: guardedFilter({ _type: type as string }, filter),
    }),
    unwind: (_type, field) => ({ $unwind: `$${field}` }),
    lookup: (type, localField, foreignField, asOrOptions) =>
      joinInto(localField, foreignField, type as string, asOrOptions),
    anyLookup: (localField, foreignField, asOrOptions) =>
      joinInto(localField, foreignField, undefined, asOrOptions),
    externalLookup: (fromCollection, localField, foreignField, asOrOptions) => {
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
      const options = asOrOptions || {};
      const as = options.as || localField;
      const stageObj: Record<string, unknown> = {
        from: fromCollection,
        localField,
        foreignField,
        as,
      };
      if (options.let) stageObj.let = options.let;
      if (options.pipeline) stageObj.pipeline = options.pipeline;
      return { $lookup: stageObj };
    },
    project: (projection) => ({ $project: projection }),
    addFields: (fields) => ({ $addFields: fields }),
    group: (grouping) => ({ $group: grouping }),
    sort: (sortSpec) => ({ $sort: sortSpec }),
    limit: (l) => ({ $limit: l }),
    skip: (s) => ({ $skip: s }),
  };
  return stage;
}

// -------- Internal helpers ----------------------------------------------

/**
 * Build an inclusion projection from a list of field names, always keeping the
 * meta fields (`_id`/`_type`/`_scope`) so a projected document stays
 * identifiable — matching the `Pick<…, P | "_id" | "_type" | "_scope">`
 * return type of {@link ScopedView.findProject}.
 */
function buildProjection(fields: readonly string[]): Record<string, 1> {
  const projection: Record<string, 1> = { _id: 1, _type: 1, _scope: 1 };
  for (const field of fields) projection[field] = 1;
  return projection;
}

function validateConfig(
  scope: AnySchema | undefined,
  types: ScopedMultiCollectionTypes,
): void {
  if (!scope) {
    throw new Error("scopedMultiCollection: `scope` schema is required");
  }

  const typeNames = Object.keys(types);
  if (typeNames.length === 0) {
    throw new Error(
      "scopedMultiCollection: `types` must define at least one type",
    );
  }

  for (const typeName of typeNames) {
    const fields = types[typeName];
    for (const fieldName of Object.keys(fields)) {
      if (RESERVED_FIELDS.has(fieldName)) {
        throw new Error(
          `scopedMultiCollection: field name "${fieldName}" is reserved ` +
            `and cannot appear in type "${typeName}". ` +
            `Reserved fields are: ${[...RESERVED_FIELDS].join(", ")}.`,
        );
      }
    }
  }
}

async function applyValidator(
  db: Db,
  collectionName: string,
  unionSchema: AnySchema,
): Promise<void> {
  await ensureValidator(db, collectionName, toMongoValidator(unionSchema));
}

// Internal — exported so tests can audit reserved-field handling.
export const __INTERNAL__ = { RESERVED_FIELDS } as const;
