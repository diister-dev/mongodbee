import * as v from "./schema.ts";
import { toMongoValidator } from "./validator.ts";
import { sanitizeForMongoDB } from "./sanitizer.ts";
import {
  assertDisjointPaths,
  checkOperators,
  liftSetOperators,
  type OperatorFor,
} from "./update-operators.ts";
import { COMPUTED_ROOT, refuseComputedWrite } from "./computed-guard.ts";
import { maintainedCollection } from "./computed-maintenance.ts";
import { createDotNotationSchema } from "./dot-notation.ts";
import {
  insertedValues,
  checkPositionalValues,
  isPlainRecord,
  upsertInsertFields,
  VALUE_OPERATORS,
  writtenPaths,
} from "./guarded-write.ts";
import { EventEmitter } from "./events.ts";
import { watchEvent } from "./change-stream.ts";
import { ambientSessionCollection, getSessionContext } from "./session.ts";
import { refuseServerJavaScript } from "./server-javascript.ts";
import {
  type DriverCollectionOptions,
  type ReadOptions,
  type ReadPreferenceInput,
  readingCollection,
  readOpts,
  type WithReadPreferenceInput,
} from "./read-preference.ts";
import { findOneThrough, findThrough } from "./request-context.ts";
import { type ReturningPlan, returnInserted } from "./insert-returning.ts";
import { ensureValidator } from "./utils/ensure-validator.ts";
import { withDatabaseDdlLock } from "./ddl-lock.ts";
import { applyCollectionIndexes } from "./indexes-applier.ts";
import {
  fieldsOf,
  indexesOf,
  type ObjectLikeSchema,
  type TypeDefinition,
} from "./type-definition.ts";
import { retryOnWriteConflict } from "./utils/retry.ts";
import { isSchemaManaged } from "./runtime-config.ts";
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
import {
  createOperationTracer,
  filterKeys,
  type OpContext,
  registerClientTelemetry,
  TELEMETRY_ATTRIBUTES as TA,
  type TelemetryOptions,
  traced,
  updateOperators,
} from "./telemetry.ts";
import type { Db } from "./mongodb.ts";
import type * as m from "mongodb";
import type { StoredDocument } from "./stored-document.ts";
import { DocumentValidationError } from "./validation-error.ts";
import { type Page, warnSkippedInvalid } from "./page.ts";

import type { AggregationStage } from "./types.ts";
import { createLogger } from "./utils/logger.ts";

const log = createLogger("collection");

// `_id` always exists — its cursor rungs stay raw comparisons (no null branch).
const NON_NULLABLE_SORT_FIELDS: ReadonlySet<string> = new Set(["_id"]);

/**
 * Stage builder for simple collections (not multi-collection)
 * Provides helpers for building aggregation pipeline stages
 */
type SimpleStageBuilder = {
  /** Match documents by filter */
  match: (filter: Record<string, unknown>) => AggregationStage;
  /** Unwind an array field */
  unwind: (field: string) => AggregationStage;
  /**
   * Lookup into the same collection
   * Useful for self-referential documents
   */
  lookup: (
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
  /**
   * Lookup into an external collection
   * Useful for joining with other MongoDB collections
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
  /** Project specific fields */
  project: (
    projection: Record<string, 1 | 0 | string | Record<string, unknown>>,
  ) => AggregationStage;
  /** Add computed fields */
  addFields: (fields: Record<string, unknown>) => AggregationStage;
  /** Group documents */
  group: (grouping: Record<string, unknown>) => AggregationStage;
  /** Sort documents */
  sort: (sort: Record<string, 1 | -1>) => AggregationStage;
  /** Limit number of documents */
  limit: (limit: number) => AggregationStage;
  /** Skip documents */
  skip: (skip: number) => AggregationStage;
};

type CollectionOptions = {
  safeDelete?: boolean;
  enableWatching?: boolean;
  /** How to handle undefined values in updates: 'remove' | 'ignore' | 'error' */
  undefinedBehavior?: "remove" | "ignore" | "error";
  // Initialization options
  noInit?: boolean; // If true, skip all initialization (validator, indexes, watching)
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

type WithId<T> = T extends { _id: unknown }
  ? T
  : m.WithId<T> | ({ _id: string } & T);

/**
 * Helper type that recursively allows symbol values (for removeField()) in nested objects
 */
type DeepWithRemovable<T> =
  T extends Record<string, unknown>
    ? { [K in keyof T]?: DeepWithRemovable<T[K]> | symbol }
    : T;

/**
 * Helper type that allows symbol values (for removeField()) in update operations
 * This makes all field values accept either their original type or symbol
 * Also accepts string keys for MongoDB dot notation (e.g., "items.0.price")
 * Recursively applies to nested objects
 */
type WithRemovableFields<T> = {
  [K in keyof T]?: DeepWithRemovable<T[K]> | symbol;
} & {
  [key: string]: unknown;
};

type DeepUpdatable<T> =
  T extends Record<string, unknown>
    ? {
        [K in keyof T]?:
          | DeepUpdatable<T[K]>
          | symbol
          | OperatorFor<NonNullable<T[K]>>;
      }
    : T;

/**
 * `$set` fields: a value, `removeField()`, or an update operator sentinel
 * (`increment()`, `push()`, ...) that becomes its own operator.
 */
type UpdatableFields<T> = {
  [K in keyof T]?:
    | DeepUpdatable<T[K]>
    | symbol
    | OperatorFor<NonNullable<T[K]>>;
} & {
  [key: string]: unknown;
};

/**
 * Update filter type that supports removeField() symbols and update operator
 * sentinels in $set
 */
type UpdateFilterWithRemovable<T> = Omit<
  m.UpdateFilter<T>,
  "$set" | "$setOnInsert"
> & {
  $set?: UpdatableFields<T>;
  $setOnInsert?: WithRemovableFields<T>;
};

function isExplicitId(id: unknown): boolean {
  if (typeof id === "string") return true;
  if (typeof id === "number") return Number.isFinite(id);
  return (
    typeof id === "object" &&
    id !== null &&
    (id as { _bsontype?: unknown })._bsontype === "ObjectId"
  );
}

type TInput<
  T extends Record<
    string,
    v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
  >,
> = v.InferInput<v.ObjectSchema<T, undefined>>;
type TOutput<
  T extends Record<
    string,
    v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
  >,
> = WithId<v.InferOutput<v.ObjectSchema<T, undefined>>>;

type Events<
  T extends Record<
    string,
    v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
  >,
> = {
  insert: (insertEvent: m.ChangeStreamInsertDocument<TOutput<T>>) => void;
  update: (updateEvent: m.ChangeStreamUpdateDocument<TOutput<T>>) => void;
  replace: (replaceEvent: m.ChangeStreamReplaceDocument<TOutput<T>>) => void;
  delete: (deleteEvent: m.ChangeStreamDeleteDocument<TOutput<T>>) => void;
};

/**
 * Type representing the enhanced MongoDB collection with validation and type safety
 * @template T - Schema type containing Valibot schemas for document fields
 */
export type CollectionResult<
  T extends Record<
    string,
    v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
  >,
> = Omit<
  m.Collection<TInput<T>>,
  | "findOne"
  | "find"
  | "insertOne"
  | "updateOne"
  | "updateMany"
  | "distinct"
  | "findOneAndDelete"
  | "findOneAndReplace"
  | "findOneAndUpdate"
  | "indexInformation"
  | "listSearchIndexes"
  | "count"
  | "countDocuments"
  | "estimatedDocumentCount"
  | "aggregate"
  | "watch"
> & {
  /**
   * The driver collection, for what the typed API does not cover (change
   * streams, exotic pipelines). It skips validation, but its operations
   * still join the ambient `withSession` transaction; see
   * {@link ambientSessionCollection}.
   */
  collection: m.Collection<TInput<T>>;
  schema: v.ObjectSchema<
    { readonly _id: v.OptionalSchema<v.UnknownSchema, undefined> } & T,
    undefined
  >;
  on: ReturnType<typeof EventEmitter<Events<T>>>["on"];
  off: ReturnType<typeof EventEmitter<Events<T>>>["off"];
  insertOne: (
    doc: m.OptionalUnlessRequiredId<TInput<T>>,
    options?: m.InsertOneOptions,
  ) => Promise<WithId<TOutput<T>>["_id"]>;
  /**
   * Inserts like `insertOne` and returns the document as `getById` would read
   * it, without the read. A collection with computed fields is read back,
   * since its computed values are filled while the document is written.
   */
  insertOneReturning: (
    doc: m.OptionalUnlessRequiredId<TInput<T>>,
    options?: m.InsertOneOptions,
  ) => Promise<WithId<TOutput<T>>>;
  /**
   * Inserts like `insertMany` and returns the documents, in input order, as
   * `getById` would read them: no read, except one `$in` read back for a
   * collection with computed fields.
   */
  insertManyReturning: (
    docs: readonly m.OptionalUnlessRequiredId<TInput<T>>[],
    options?: m.BulkWriteOptions,
  ) => Promise<WithId<TOutput<T>>[]>;
  findOne: (
    filter: m.Filter<WithId<TInput<T>>>,
    options?: WithReadPreferenceInput<Omit<m.FindOptions, "timeoutMode">> &
      m.Abortable,
  ) => Promise<WithId<TOutput<T>> | null>;
  getById: (
    id: string | m.ObjectId,
    options?: ReadOptions,
  ) => Promise<WithId<TOutput<T>>>;
  /**
   * Deletes the documents whose `_id` is in `ids` and returns how many were
   * removed. The list is explicit: every id must be a string, a finite number
   * or an ObjectId, so an operator or a missing value can never widen the
   * delete. An empty list deletes nothing. Unlike `deleteMany`, needs no
   * other field in the filter.
   */
  deleteIds: (
    ids: ReadonlyArray<string | number | m.ObjectId>,
    options?: m.DeleteOptions,
  ) => Promise<number>;
  find: (
    filter: m.Filter<TInput<T>>,
    options?: WithReadPreferenceInput<m.FindOptions> & m.Abortable,
  ) => m.AbstractCursor<TOutput<T>>;
  findInvalid: (
    filter: m.Filter<TInput<T>>,
    options?: WithReadPreferenceInput<m.FindOptions> & m.Abortable,
  ) => m.AbstractCursor<WithId<TInput<T>>>;
  countDocuments(
    filter?: m.Filter<TInput<T>>,
    options?: WithReadPreferenceInput<m.CountDocumentsOptions> & m.Abortable,
  ): Promise<number>;
  estimatedDocumentCount(
    options?: WithReadPreferenceInput<m.EstimatedDocumentCountOptions>,
  ): Promise<number>;
  aggregate<R extends m.Document = m.Document>(
    pipeline?: m.Document[],
    options?: WithReadPreferenceInput<m.AggregateOptions> & m.Abortable,
  ): m.AggregationCursor<R>;
  watch<
    TLocal extends m.Document = TInput<T>,
    TChange extends m.Document = m.ChangeStreamDocument<TLocal>,
  >(
    pipeline?: m.Document[],
    options?: WithReadPreferenceInput<m.ChangeStreamOptions>,
  ): m.ChangeStream<TLocal, TChange>;
  withSession: Awaited<ReturnType<typeof getSessionContext>>["withSession"];

  // Utilities
  paginate: <E = WithId<TOutput<T>>, R = E>(
    filter: m.Filter<TInput<T>>,
    options?: {
      limit?: number;
      afterId?: string | m.ObjectId;
      beforeId?: string | m.ObjectId;
      sort?: m.Sort | m.SortDirection;
      prepare?: (doc: WithId<TOutput<T>>) => Promise<E> | E;
      filter?: (doc: E) => Promise<boolean> | boolean;
      format?: (doc: E) => Promise<R> | R;
      pipeline?: (stage: SimpleStageBuilder) => AggregationStage[];
      /**
       * Stages that run BEFORE the cursor match and the `$sort`, so `sort`
       * may reference fields they compute (e.g. sort by a `$lookup`ed
       * document's field). Unlike `pipeline` (which runs after the sort,
       * lazily over ~`limit` docs), these stages run over the whole
       * filtered set — keep them lean (join just what the sort needs).
       * Fields they add survive into the returned docs. Sort keys must be
       * scalar (`$first` a lookup result before sorting on it).
       */
      sortPipeline?: (stage: SimpleStageBuilder) => AggregationStage[];
      /**
       * Skip the `countDocuments` call(s). `total` and `position` will be
       * `undefined` in the result. Useful when the caller only needs the
       * page data and doesn't care about absolute position in the result set.
       */
      skipTotal?: boolean;
      /**
       * Fetch one extra document past `limit` to set `hasMore` cheaply
       * (no second count). The extra row is dropped before the result is
       * returned. Combine with `skipTotal: true` for fully count-free
       * pagination.
       */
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
    },
  ) => Promise<Page<R>>;

  // From mongodb.Collection
  updateOne(
    filter: m.Filter<WithId<TInput<T>>>,
    update: UpdateFilterWithRemovable<TInput<T>> | m.Document[],
    options?: m.UpdateOptions,
  ): Promise<m.UpdateResult<TInput<T>>>;
  updateMany(
    filter: m.Filter<TInput<T>>,
    update: UpdateFilterWithRemovable<TInput<T>> | m.Document[],
    options?: m.UpdateOptions,
  ): Promise<m.UpdateResult<TInput<T>>>;
  distinct<Key extends keyof WithId<TInput<T>>>(
    key: Key,
    filter: m.Filter<TInput<T>>,
    options?: WithReadPreferenceInput<m.DistinctOptions>,
  ): Promise<Array<m.Flatten<WithId<TInput<T>>[Key]>>>;
  findOneAndDelete(
    filter: m.Filter<TInput<T>>,
    options: m.FindOneAndDeleteOptions & { includeResultMetadata: true },
  ): Promise<m.ModifyResult<TInput<T>>>;
  findOneAndDelete(
    filter: m.Filter<TInput<T>>,
    options?: m.FindOneAndDeleteOptions & { includeResultMetadata?: false },
  ): Promise<m.WithId<TInput<T>> | null>;
  findOneAndReplace(
    filter: m.Filter<TInput<T>>,
    replacement: m.WithoutId<TInput<T>>,
    options: m.FindOneAndReplaceOptions & { includeResultMetadata: true },
  ): Promise<m.ModifyResult<TInput<T>>>;
  findOneAndReplace(
    filter: m.Filter<TInput<T>>,
    replacement: m.WithoutId<TInput<T>>,
    options?: m.FindOneAndReplaceOptions & { includeResultMetadata?: false },
  ): Promise<m.WithId<TInput<T>> | null>;
  findOneAndUpdate(
    filter: m.Filter<TInput<T>>,
    update: UpdateFilterWithRemovable<TInput<T>> | m.Document[],
    options: m.FindOneAndUpdateOptions & { includeResultMetadata: true },
  ): Promise<m.ModifyResult<TInput<T>>>;
  findOneAndUpdate(
    filter: m.Filter<TInput<T>>,
    update: UpdateFilterWithRemovable<TInput<T>> | m.Document[],
    options?: m.FindOneAndUpdateOptions & { includeResultMetadata?: false },
  ): Promise<m.WithId<TInput<T>> | null>;
  indexInformation(
    options: m.IndexInformationOptions & { full: true },
  ): Promise<m.IndexDescriptionInfo[]>;
  listSearchIndexes(
    name: string,
    options?: m.ListSearchIndexesOptions,
  ): m.ListSearchIndexesCursor;
};

/**
 * Utility type for extracting the schema type from a collection
 * @template T - The CollectionResult type to extract the schema from
 */
export type CollectionSchema<T> =
  T extends CollectionResult<infer U>
    ? WithId<v.InferOutput<v.ObjectSchema<U, undefined>>>
    : never;

// Roadmap
//
// Create a collection with a validator from a valibot schema
//
// Objectives:
// 1. Support CRUD operations with validation
// 2. Support MongoDB json schema validation
// 3. Support aggregation strong typing : https://www.mongodb.com/docs/manual/reference/operator/aggregation/
// 4. Prevent insecure delete operations
//
// Details:
// 1. Support CRUD operations with validation
//    Create:
//        - [x] insertOne
//        - [x] insertMany
//    Read:
//        - [x] findOne
//        - [x] find
//    Update:
//        - [-] updateOne
//        - [x] replaceOne
//        - [-] updateMany
//    Delete:
//        - [x] deleteOne
//        - [x] deleteMany
//    Compound:
//        - [ ] findOneAndUpdate
//        - [ ] findOneAndReplace
//        - [ ] findOneAndDelete
//    Aggregate:
//        - [ ] aggregate
//        - [ ] bulkWrite
// 2. Support MongoDB json schema validation
//    - [x] Create a collection with a validator
//    - [x] Update a collection with a validator
//    - [ ] Validate a collection with a validator
//    - [ ] Validate a document with a validator
// 3. Support deep key validation (e.g. "a.b.c")
/**
 * Creates a type-safe MongoDB collection with schema validation
 *
 * This function creates or updates a MongoDB collection with built-in validation
 * based on the provided Valibot schema. It adds type safety and validation to
 * standard MongoDB operations.
 *
 * @param db - MongoDB database instance
 * @param collectionName - Name of the collection to create or use
 * @param collectionSchema - Valibot schema describing the document structure
 * @param options - Additional options for the collection
 * @returns A Promise resolving to an enhanced MongoDB collection with validation
 *
 * @example
 * ```typescript
 * const users = await collection(db, "users", {
 *   username: v.string(),
 *   email: v.pipe(v.string(), v.email()),
 *   age: v.pipe(v.number(), v.minValue(0))
 * });
 *
 * const userId = await users.insertOne({
 *   username: "john",
 *   email: "john@example.com",
 *   age: 30
 * });
 * ```
 */
export async function collection<
  const T extends Record<
    string,
    v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
  >,
>(
  db: Db,
  collectionName: string,
  collectionSchema: T,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<CollectionResult<T>>;
export async function collection<const S extends ObjectLikeSchema>(
  db: Db,
  collectionName: string,
  definition: TypeDefinition<S>,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<CollectionResult<S["entries"]>>;
export async function collection<
  const T extends Record<
    string,
    v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
  >,
>(
  db: Db,
  collectionName: string,
  input: T | TypeDefinition,
  options?: DriverCollectionOptions & CollectionOptions,
): Promise<CollectionResult<T>> {
  type TInput = v.InferInput<v.ObjectSchema<T, undefined>>;
  type TOutput = WithId<v.InferOutput<v.ObjectSchema<T, undefined>>>;
  type FindOneAndResult = m.ModifyResult<TInput> | m.WithId<TInput> | null;

  const collectionSchema = fieldsOf(input) as T;
  const composites = indexesOf(input);

  const schema = v.object({
    _id: v.optional(v.unknown()),
    ...collectionSchema,
  });

  const dotSchema = createDotNotationSchema(schema);

  const opts: DriverCollectionOptions & CollectionOptions = {
    ...{
      safeDelete: true,
      undefinedBehavior: "remove", // Default behavior
    },
    ...options,
  };

  /**
   * An update document checked before it reaches the driver: the operators
   * that store a value (`$set`, `$setOnInsert`, `$max`, `$min`) are validated
   * against the dot-notation schema, and an upsert first validates the whole
   * document its insert would create — its defaults land in `$setOnInsert`.
   * Update operator sentinels in `$set` (`increment()`, `push()`, ...) become
   * their own operators, checked against the field schema. Raw `$inc`,
   * `$push`, ... pass as written, for the server to judge.
   * A pipeline update (an array) cannot be checked statically and passes as is.
   */
  function checkedUpdate(
    filter: unknown,
    update: unknown,
    upsert: boolean | undefined,
  ): Record<string, unknown> | m.Document[] {
    if (Array.isArray(update)) {
      refuseComputedWrite(update);
      return update;
    }
    const { update: processed, operators } = liftSetOperators(
      "update",
      update as Record<string, unknown>,
    );
    for (const operator of VALUE_OPERATORS) {
      const fields = processed[operator];
      if (isPlainRecord(fields) && Object.keys(fields).length > 0) {
        v.parse(dotSchema, fields);
        checkPositionalValues(schema, fields);
      }
    }
    if (Object.keys(operators).length > 0) {
      checkOperators("update", schema, operators);
      assertDisjointPaths("update", writtenPaths(processed));
    }
    if (upsert) {
      const setOnInsert = isPlainRecord(processed.$setOnInsert)
        ? processed.$setOnInsert
        : undefined;
      const onInsert = upsertInsertFields({
        insertSchema: schema,
        filter: (filter ?? {}) as Record<string, unknown>,
        values: insertedValues(processed),
        setOnInsert,
        written: writtenPaths(processed),
      });
      if (Object.keys(onInsert).length > 0) processed.$setOnInsert = onInsert;
      else delete processed.$setOnInsert;
    }
    return sanitizeForMongoDB(processed, {
      undefinedBehavior: opts.undefinedBehavior || "remove",
      deep: true,
    }) as Record<string, unknown>;
  }

  const events = EventEmitter<Events<T>>();
  const validator = toMongoValidator(schema);
  const invalidValidation: m.Filter<TInput> = { $nor: [validator] };

  function parseStored(document: unknown): TOutput {
    const parsed = v.safeParse(schema, document);
    if (!parsed.success) throw new DocumentValidationError(parsed, document);
    return parsed.output as TOutput;
  }

  async function applyValidator() {
    await ensureValidator(db, collectionName, validator);
  }

  async function applyIndexes() {
    await applyCollectionIndexes(collection, schema, { composites });
  }

  async function startWatching() {
    watchEvent(db, collection, (change) => {
      switch (change.operationType) {
        case "insert":
          events.call(
            "insert",
            change as m.ChangeStreamInsertDocument<TOutput>,
          );
          break;
        case "update":
          events.call(
            "update",
            change as m.ChangeStreamUpdateDocument<TOutput>,
          );
          break;
        case "replace":
          events.call(
            "replace",
            change as m.ChangeStreamReplaceDocument<TOutput>,
          );
          break;
        case "delete":
          events.call(
            "delete",
            change as m.ChangeStreamDeleteDocument<TOutput>,
          );
          break;
        // Special case, watch will be closed (drop, dropDatabase)
        case "drop":
        case "dropDatabase":
          break;
        default:
          // Not handled yet
          break;
      }
    });

    // Prevent issue with MongoDB change stream not being ready
    await new Promise((resolve) => setTimeout(resolve, 100));
  }

  let sessionContext: Awaited<ReturnType<typeof getSessionContext>>;

  async function init() {
    sessionContext = getSessionContext(db.client);

    // If raw mode, skip all initialization
    if (opts.noInit) return;

    // Determine if we should auto-apply schema and indexes
    const shouldAutoApply = (() => {
      // Local option takes precedence
      if (opts.schemaManagement === "auto") return true;
      if (opts.schemaManagement === "managed") return false;
      // Default to "inherit" - use global config
      return !isSchemaManaged();
    })();

    // Prevent applying validator/indexes if a session is active
    const insideSession = !!sessionContext.getSession();

    if (shouldAutoApply && !insideSession) {
      // Validator and indexes are one DDL block, serialised per database
      // (see ddl-lock.ts); both only issue driver commands, so nothing inside
      // can re-enter the lock.
      await withDatabaseDdlLock(db, async () => {
        await applyValidator();
        await applyIndexes();
      });
    }

    // Only start watching if explicitly enabled
    if (opts.enableWatching) {
      await startWatching();
    }
  }

  const collection = refuseServerJavaScript(
    maintainedCollection(
      db,
      readingCollection<TInput, typeof opts>(db, collectionName, opts),
      collectionName,
      COMPUTED_ROOT in collectionSchema,
    ),
    opts.allowServerJavaScript,
  );
  const documents = refuseServerJavaScript(
    maintainedCollection(
      db,
      readingCollection<StoredDocument, typeof opts>(db, collectionName, opts),
      collectionName,
      COMPUTED_ROOT in collectionSchema,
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
    doc: unknown,
    options?: m.InsertOneOptions,
  ): Promise<{ id: WithId<TOutput>["_id"]; stored: Record<string, unknown> }> {
    const validatedDoc = v.parse(
      schema,
      doc,
    ) as m.OptionalUnlessRequiredId<TInput>;

    // Apply sanitization based on configuration
    const safeDoc = sanitizeForMongoDB(validatedDoc, {
      undefinedBehavior: opts.undefinedBehavior || "remove",
      deep: true,
    }) as unknown as m.OptionalUnlessRequiredId<TInput>;

    const session = sessionContext.getSession();
    const inserted = await collection.insertOne(safeDoc, {
      session,
      ...options,
    });
    if (!inserted.acknowledged) {
      throw new Error("Insert failed");
    }
    return {
      id: inserted.insertedId as WithId<TOutput>["_id"],
      stored: safeDoc as Record<string, unknown>,
    };
  }

  async function insertManyStored(
    docs: readonly unknown[],
    options?: m.BulkWriteOptions,
  ): Promise<{
    result: m.InsertManyResult<TInput>;
    stored: Record<string, unknown>[];
  }> {
    const validatedDocs = docs.map((doc) => v.parse(schema, doc));

    // Apply sanitization based on configuration
    const safeDocs = validatedDocs.map(
      (doc) =>
        sanitizeForMongoDB(doc, {
          undefinedBehavior: opts.undefinedBehavior || "remove",
          deep: true,
        }) as unknown as m.OptionalUnlessRequiredId<TInput>,
    );

    const session = sessionContext.getSession();
    const inserted = await collection.insertMany(safeDocs, {
      session,
      ...options,
    });
    if (!inserted.acknowledged) {
      throw new Error("Insert failed");
    }
    return { result: inserted, stored: safeDocs as Record<string, unknown>[] };
  }

  function returningPlan(operation: string): ReturningPlan<WithId<TOutput>> {
    return {
      label: `${operation} in "${collectionName}"`,
      computed: COMPUTED_ROOT in collectionSchema,
      decode: (doc) => {
        const validation = v.safeParse(schema, doc);
        if (validation.success) return validation.output as WithId<TOutput>;
        throw new DocumentValidationError(validation, doc);
      },
      readBack: (ids) =>
        findThrough(
          documents,
          { _id: { $in: [...ids] } } as m.Filter<StoredDocument>,
          undefined,
          { session: sessionContext.getSession() },
        ) as Promise<Record<string, unknown>[]>,
    };
  }

  function findOneAndDelete(
    filter: m.Filter<TInput>,
    options: m.FindOneAndDeleteOptions & { includeResultMetadata: true },
  ): Promise<m.ModifyResult<TInput>>;
  function findOneAndDelete(
    filter: m.Filter<TInput>,
    options?: m.FindOneAndDeleteOptions & { includeResultMetadata?: false },
  ): Promise<m.WithId<TInput> | null>;
  function findOneAndDelete(
    filter: m.Filter<TInput>,
    options?: m.FindOneAndDeleteOptions,
  ): Promise<FindOneAndResult> {
    const run = () => {
      const session = sessionContext.getSession();
      return options?.includeResultMetadata
        ? collection.findOneAndDelete(filter, {
            ...options,
            session,
            includeResultMetadata: true,
          })
        : collection.findOneAndDelete(filter, {
            ...options,
            session,
            includeResultMetadata: false,
          });
    };
    return traced<FindOneAndResult>(
      tele,
      "findOneAndDelete",
      () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
      run,
    );
  }

  function findOneAndReplace(
    filter: m.Filter<TInput>,
    replacement: m.WithoutId<TInput>,
    options: m.FindOneAndReplaceOptions & { includeResultMetadata: true },
  ): Promise<m.ModifyResult<TInput>>;
  function findOneAndReplace(
    filter: m.Filter<TInput>,
    replacement: m.WithoutId<TInput>,
    options?: m.FindOneAndReplaceOptions & { includeResultMetadata?: false },
  ): Promise<m.WithId<TInput> | null>;
  function findOneAndReplace(
    filter: m.Filter<TInput>,
    replacement: m.WithoutId<TInput>,
    options?: m.FindOneAndReplaceOptions,
  ): Promise<FindOneAndResult> {
    const run = () => {
      const validation = v.safeParse(schema, replacement);
      if (!validation.success) {
        throw new DocumentValidationError(validation);
      }

      const sanitizedReplacement = sanitizeForMongoDB(validation.output, {
        undefinedBehavior: opts.undefinedBehavior || "remove",
        deep: true,
      }) as unknown as TInput;

      const session = sessionContext.getSession();
      return options?.includeResultMetadata
        ? collection.findOneAndReplace(filter, sanitizedReplacement, {
            ...options,
            session,
            includeResultMetadata: true,
          })
        : collection.findOneAndReplace(filter, sanitizedReplacement, {
            ...options,
            session,
            includeResultMetadata: false,
          });
    };
    return traced<FindOneAndResult>(
      tele,
      "findOneAndReplace",
      () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
      run,
    );
  }

  function findOneAndUpdate(
    filter: m.Filter<TInput>,
    update: UpdateFilterWithRemovable<TInput> | m.Document[],
    options: m.FindOneAndUpdateOptions & { includeResultMetadata: true },
  ): Promise<m.ModifyResult<TInput>>;
  function findOneAndUpdate(
    filter: m.Filter<TInput>,
    update: UpdateFilterWithRemovable<TInput> | m.Document[],
    options?: m.FindOneAndUpdateOptions & { includeResultMetadata?: false },
  ): Promise<m.WithId<TInput> | null>;
  function findOneAndUpdate(
    filter: m.Filter<TInput>,
    update: UpdateFilterWithRemovable<TInput> | m.Document[],
    options?: m.FindOneAndUpdateOptions,
  ): Promise<FindOneAndResult> {
    const run = () => {
      const sanitizedUpdate = checkedUpdate(filter, update, options?.upsert);
      const session = sessionContext.getSession();
      return options?.includeResultMetadata
        ? collection.findOneAndUpdate(filter, sanitizedUpdate, {
            ...options,
            session,
            includeResultMetadata: true,
          })
        : collection.findOneAndUpdate(filter, sanitizedUpdate, {
            ...options,
            session,
            includeResultMetadata: false,
          });
    };
    return traced<FindOneAndResult>(
      tele,
      "findOneAndUpdate",
      () => ({
        [TA.FILTER_KEYS]: filterKeys(filter),
        [TA.UPDATE_OPERATORS]: updateOperators(update),
      }),
      run,
    );
  }

  function indexes(
    options: m.IndexInformationOptions & { full?: true },
  ): Promise<m.IndexDescriptionInfo[]>;
  function indexes(
    options: m.IndexInformationOptions & { full: false },
  ): Promise<m.IndexDescriptionCompact>;
  function indexes(
    options: m.IndexInformationOptions,
  ): Promise<m.IndexDescriptionCompact | m.IndexDescriptionInfo[]>;
  function indexes(
    options?: m.ListIndexesOptions,
  ): Promise<m.IndexDescriptionInfo[]>;
  function indexes(
    options?: m.IndexInformationOptions | m.ListIndexesOptions,
  ): Promise<m.IndexDescriptionCompact | m.IndexDescriptionInfo[]> {
    const session = sessionContext.getSession();
    return options !== undefined && "full" in options && options.full === false
      ? collection.indexes({ ...options, session, full: false })
      : collection.indexes({ ...options, session, full: true });
  }

  const result: CollectionResult<T> = {
    collection: ambientSessionCollection(collection),

    // Schema
    schema,

    // Events
    on: events.on,
    off: events.off,
    withSession: sessionContext!.withSession,

    get bsonOptions() {
      return collection.bsonOptions;
    },
    get collectionName() {
      return collection.collectionName;
    },
    get db() {
      return collection.db;
    },
    get dbName() {
      return collection.dbName;
    },
    get hint() {
      return collection.hint;
    },
    get namespace() {
      return collection.namespace;
    },
    get readConcern() {
      return collection.readConcern;
    },
    get readPreference() {
      return collection.readPreference;
    },
    get timeoutMS() {
      return collection.timeoutMS;
    },
    get writeConcern() {
      return collection.writeConcern;
    },
    // Document creation operations with validation
    async insertOne(doc, options?) {
      const run = async () => (await insertStored(doc, options)).id;
      return traced(tele, "insertOne", undefined, run, () => ({
        [TA.INSERTED_COUNT]: 1,
      }));
    },
    async insertOneReturning(doc, options?) {
      const run = async () => {
        const { id, stored } = await insertStored(doc, options);
        const [returned] = await returnInserted(
          returningPlan("insertOneReturning"),
          {
            ids: [id],
            stored: [stored],
          },
        );
        return returned;
      };
      return traced(tele, "insertOne", undefined, run, () => ({
        [TA.INSERTED_COUNT]: 1,
      }));
    },
    async insertMany(docs, options?) {
      const run = async () => (await insertManyStored(docs, options)).result;
      return traced(
        tele,
        "insertMany",
        () => ({ [TA.BATCH_SIZE]: docs.length }),
        run,
        (r) => ({ [TA.INSERTED_COUNT]: r.insertedCount }),
      );
    },
    async insertManyReturning(docs, options?) {
      const run = async () => {
        const { result, stored } = await insertManyStored(docs, options);
        const ids = Object.keys(result.insertedIds)
          .map(Number)
          .sort((a, b) => a - b)
          .map((index) => result.insertedIds[index]);
        return await returnInserted(returningPlan("insertManyReturning"), {
          ids,
          stored,
        });
      };
      return traced(
        tele,
        "insertMany",
        () => ({ [TA.BATCH_SIZE]: docs.length }),
        run,
        (inserted) => ({ [TA.INSERTED_COUNT]: inserted.length }),
      );
    },

    // Document read operations with validation
    async findOne(filter, options?) {
      const run = async () => {
        const session = sessionContext.getSession();
        const driverOptions = readOpts(session, options);
        const first = await findOneThrough(
          collection,
          filter as unknown as m.Filter<TInput>,
          options,
          driverOptions,
        );
        if (!first) return null;
        const parsed = v.safeParse(schema, first);
        if (parsed.success) return parsed.output as WithId<TOutput>;

        const result = await findOneThrough(
          collection,
          {
            ...validator,
            ...(filter as unknown as m.Filter<TInput>),
          },
          options,
          driverOptions,
        );

        if (!result) {
          return null;
        }

        const validation = v.safeParse(schema, result);
        if (validation.success) {
          return validation.output as WithId<TOutput>;
        }

        throw new DocumentValidationError(validation, result);
      };
      return traced(
        tele,
        "findOne",
        () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
        run,
        (r) => ({ [TA.RETURNED_ROWS]: r ? 1 : 0 }),
      );
    },
    async getById(id, options?) {
      const run = async () => {
        const session = sessionContext.getSession();
        const result = await findOneThrough(
          documents,
          { _id: id },
          options,
          readOpts(session, options),
        );

        if (!result) {
          throw new Error("No element found");
        }

        const validation = v.safeParse(schema, result);
        if (validation.success) {
          return validation.output as WithId<TOutput>;
        }

        throw new DocumentValidationError(validation, result);
      };
      return traced(
        tele,
        "getById",
        () => ({ [TA.FILTER_KEYS]: "_id" }),
        run,
        () => ({ [TA.RETURNED_ROWS]: 1 }),
      );
    },
    find(filter, options) {
      const session = sessionContext.getSession();
      const cursor = collection
        .find(filter, readOpts(session, options))
        .map(parseStored);

      if (tele) {
        cursor.toArray = tele.wrapToArray(
          "find",
          {
            [TA.FILTER_KEYS]: filterKeys(filter),
          },
          cursor.toArray.bind(cursor),
        );
      }

      return cursor;
    },
    findInvalid(filter, options) {
      const session = sessionContext.getSession();
      const cursor = collection.find(
        { $and: [filter, invalidValidation] } as m.Filter<TInput>,
        readOpts(session, options),
      );

      const originalToArray = cursor.toArray;
      // Override toArray
      cursor.toArray = async function () {
        const results = await originalToArray.call(cursor);
        let invalidsCount = 0;
        const output = results
          .map((item) => {
            const validation = v.safeParse(schema, item);
            if (!validation.success) {
              invalidsCount++;
              return item as m.WithId<TInput>;
            }
            return null;
          })
          .filter((item): item is m.WithId<TInput> => item !== null);

        if (invalidsCount > 0) {
          log.warn(
            `${invalidsCount} invalid documents were found during findInvalid operation`,
          );
        }
        return output;
      };

      if (tele) {
        cursor.toArray = tele.wrapToArray(
          "findInvalid",
          {
            [TA.FILTER_KEYS]: filterKeys(filter),
          },
          cursor.toArray.bind(cursor),
        );
      }

      return cursor as unknown as m.AbstractCursor<TOutput>;
    },
    async paginate<E = WithId<TOutput>, R = E>(
      filter: m.Filter<TInput>,
      options?: {
        limit?: number;
        afterId?: string | m.ObjectId;
        beforeId?: string | m.ObjectId;
        sort?: m.Sort | m.SortDirection;
        prepare?: (doc: WithId<TOutput>) => Promise<E> | E;
        filter?: (doc: E) => Promise<boolean> | boolean;
        format?: (doc: E) => Promise<R> | R;
        pipeline?: (stage: SimpleStageBuilder) => AggregationStage[];
        sortPipeline?: (stage: SimpleStageBuilder) => AggregationStage[];
        skipTotal?: boolean;
        peek?: boolean;
        readPreference?: ReadPreferenceInput;
        hint?: m.Hint;
        countHint?: m.Hint;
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
          prepare,
          filter: customFilter,
          format,
          pipeline: pipelineBuilder,
          sortPipeline: sortPipelineBuilder,
        } = options || {};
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
        const baseQuery: m.Filter<TInput> = { ...filter };
        let query: m.Filter<TInput> = { ...filter };

        // Normalize sort + direction-following `_id` tie-break (see
        // normalizePaginateSort for why the tie-break is not a fixed `1`).
        const sortObj = normalizePaginateSort(sort);
        sort = sortObj;

        // Resolve the anchor and build the flat cursor DNF branches — see
        // paginate-sort.ts for the null-boundary and rooted-$or reasoning.
        const buildCursorBranches = async (
          anchorId: string | m.ObjectId,
          direction: "after" | "before",
        ): Promise<Record<string, unknown>[] | null> => {
          const anchorDoc = await collection.findOne(
            { _id: anchorId } as m.Filter<TInput>,
            readOptions,
          );
          if (!anchorDoc) return null;
          return buildCursorLadderBranches({
            sortObj,
            anchorDoc: anchorDoc as Record<string, unknown>,
            direction,
            nonNullable: NON_NULLABLE_SORT_FIELDS,
          });
        };

        // Stage builder for simple collections
        const stageBuilder: SimpleStageBuilder = {
          match: (matchFilter: Record<string, unknown>) => ({
            $match: matchFilter,
          }),
          unwind: (field: string) => ({
            $unwind: field.startsWith("$") ? field : `$${field}`,
          }),
          lookup: (localField, foreignField, asOrOptions) => {
            const baseAs =
              typeof asOrOptions === "string"
                ? asOrOptions
                : (asOrOptions?.as ?? localField);
            if (
              typeof asOrOptions === "object" &&
              (asOrOptions.pipeline || asOrOptions.let)
            ) {
              return {
                $lookup: {
                  from: collectionName,
                  localField,
                  foreignField,
                  as: baseAs,
                  ...(asOrOptions.let ? { let: asOrOptions.let } : {}),
                  ...(asOrOptions.pipeline
                    ? { pipeline: asOrOptions.pipeline }
                    : {}),
                },
              };
            }
            return {
              $lookup: {
                from: collectionName,
                localField,
                foreignField,
                as: baseAs,
              },
            };
          },
          externalLookup: (
            fromCollection,
            localField,
            foreignField,
            asOrOptions,
          ) => {
            const baseAs =
              typeof asOrOptions === "string"
                ? asOrOptions
                : (asOrOptions?.as ?? localField);
            if (
              typeof asOrOptions === "object" &&
              (asOrOptions.pipeline || asOrOptions.let)
            ) {
              return {
                $lookup: {
                  from: fromCollection,
                  localField,
                  foreignField,
                  as: baseAs,
                  ...(asOrOptions.let ? { let: asOrOptions.let } : {}),
                  ...(asOrOptions.pipeline
                    ? { pipeline: asOrOptions.pipeline }
                    : {}),
                },
              };
            }
            return {
              $lookup: {
                from: fromCollection,
                localField,
                foreignField,
                as: baseAs,
              },
            };
          },
          project: (projection) => ({ $project: projection }),
          addFields: (fields) => ({ $addFields: fields }),
          group: (grouping) => ({ $group: grouping }),
          sort: (sortSpec) => ({ $sort: sortSpec }),
          limit: (limitVal) => ({ $limit: limitVal }),
          skip: (skipVal) => ({ $skip: skipVal }),
        };

        // Build aggregation pipeline if provided
        const customPipeline = pipelineBuilder
          ? pipelineBuilder(stageBuilder)
          : [];
        const sortStages = sortPipelineBuilder
          ? sortPipelineBuilder(stageBuilder)
          : [];
        assertSortResolvableBeforePipeline(
          Object.keys(sortObj),
          sortStages,
          customPipeline,
        );
        assertSortCrossesNoArray(Object.keys(sortObj), [schema], sortStages);
        const sortMachinery =
          sortStages.length > 0 ? buildSortMachinery(sortObj) : null;

        // Resolve the cursor anchor THROUGH the sort pipeline: the sort key
        // may only exist after those stages run (e.g. a $lookup'ed field), so
        // a raw findOne would yield `undefined` anchor values and a cursor
        // that restarts at page 1. Fail loud on a missing/dropped anchor —
        // this API is new, no silent page-1 restart to preserve.
        const resolveSortAnchor = async (
          anchorId: string | m.ObjectId,
          label: "afterId" | "beforeId",
        ): Promise<Record<string, unknown>> => {
          const rows = await collection
            .aggregate(
              [{ $match: { _id: anchorId } }, ...sortStages, { $limit: 1 }],
              readOptions,
            )
            .toArray();
          if (rows[0]) return rows[0] as Record<string, unknown>;
          const exists = await collection.findOne(
            { _id: anchorId } as m.Filter<TInput>,
            readOptions,
          );
          throw new Error(
            exists
              ? `paginate: ${label} was dropped by \`sortPipeline\` — cannot ` +
                  `anchor the page (the anchor must survive the sort pipeline)`
              : `paginate: ${label} was not found — cannot anchor the page`,
          );
        };

        // Add pagination filters. With a sortPipeline, the cursor is an $expr
        // ladder over the hidden normalized sort keys (see paginate-sort.ts) —
        // query operators would silently drop docs whose sort key is missing.
        // Otherwise the cursor DNF is composed as a ROOTED $or with the user
        // filter folded per branch (see composeCursorQuery) — the composed
        // query REPLACES `query`, never merges into it: a spread once let the
        // cursor's $or silently overwrite a user filter's own $or.
        // Anchor-not-found is a DIVERGENT contract, deliberately: here (and
        // on multiCollection) a ghost anchor silently RESTARTS — afterId
        // yields page 1 with position 1, beforeId yields the LAST page with
        // position 0 — because the pinned consumer relies on the restart.
        // scopedMultiCollection throws instead, and the sortPipeline path
        // throws on every surface. Pinned by paginate-anchor-not-found.test.
        let exprCursor: AggregationStage | null = null;
        let cursorBranches: Record<string, unknown>[] | null = null;
        if (afterId) {
          if (sortMachinery) {
            const anchor = await resolveSortAnchor(afterId, "afterId");
            exprCursor = buildExprCursorFilter(sortMachinery, anchor, "after");
          } else {
            cursorBranches = await buildCursorBranches(afterId, "after");
            if (cursorBranches) {
              query = composeCursorQuery(
                [baseQuery as Record<string, unknown>],
                cursorBranches,
              ) as m.Filter<TInput>;
            }
          }
        } else if (beforeId) {
          if (sortMachinery) {
            const anchor = await resolveSortAnchor(beforeId, "beforeId");
            exprCursor = buildExprCursorFilter(sortMachinery, anchor, "before");
          } else {
            cursorBranches = await buildCursorBranches(beforeId, "before");
            if (cursorBranches) {
              query = composeCursorQuery(
                [baseQuery as Record<string, unknown>],
                cursorBranches,
              ) as m.Filter<TInput>;
            }
          }
          // Reverse the sort for beforeId to get items in reverse order
          const reversedSort: Record<string, 1 | -1> = {};
          for (const [field, dir] of Object.entries(sortObj)) {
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
                baseMatch: baseQuery as Record<string, unknown>,
                sortStages,
                machinery,
                cursorFilter: cursor,
                pipeline: customPipeline,
                count: true,
              }),
              countOptions,
            )
            .toArray();
          return (rows[0]?.total as number | undefined) ?? 0;
        };

        // Count total + position. When a custom pipeline is present, the
        // count must reflect docs that pass through the WHOLE pipeline
        // (e.g. $lookup-based JOIN filters), not just the base $match —
        // otherwise the UI shows misleading "2 / 15" when only 2 docs
        // survive the pipeline. We run a sibling aggregation that mirrors
        // the data pipeline up to the matching stages and appends $count.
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
          } else if (customPipeline.length > 0) {
            const countPipeline: m.Document[] = countingPipeline([
              { $match: baseQuery },
              ...customPipeline,
            ]);
            const totalResult = await collection
              .aggregate(countPipeline, countOptions)
              .toArray();
            total = (totalResult[0]?.total as number | undefined) ?? 0;

            if (afterId) {
              if (cursorBranches) {
                const afterPipeline: m.Document[] = countingPipeline([
                  {
                    $match: composeCursorQuery(
                      [baseQuery as Record<string, unknown>],
                      cursorBranches,
                    ),
                  },
                  ...customPipeline,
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
              position = -1; // computed post-fetch (same marker as the find-path)
            } else {
              position = 0;
            }
          } else {
            // Find-style fast path: countDocuments is cheaper than aggregate.
            total = await collection.countDocuments(baseQuery, countOptions);

            if (afterId) {
              if (cursorBranches) {
                const afterCount = await collection.countDocuments(
                  composeCursorQuery(
                    [baseQuery as Record<string, unknown>],
                    cursorBranches,
                  ) as m.Filter<TInput>,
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

        let hardLimit = 10_000;
        let skippedInvalid = 0;
        const elements: R[] = [];
        const pageBatch = pageBatchSize(limit, customFilter);

        // Use aggregation pipeline when custom pipeline is provided
        if (sortMachinery || customPipeline.length > 0) {
          const aggregationPipeline: m.Document[] = sortMachinery
            ? // sortPipeline path: the stages the sort depends on run over the
              // whole filtered set (the sort needs every value); the after-sort
              // `pipeline` stays lazy over the ~`limit` docs the loop consumes.
              buildSortPaginateStages({
                baseMatch: baseQuery as Record<string, unknown>,
                sortStages,
                machinery: sortMachinery,
                cursorFilter: exprCursor,
                pipeline: customPipeline,
                reverse: Boolean(beforeId),
              })
            : [{ $match: query }, { $sort: sort }, ...customPipeline];

          const cursor = collection.aggregate(aggregationPipeline, {
            ...scanOptions,
            ...pageBatch,
          });

          try {
            while (hardLimit-- > 0 && limit > 0) {
              const doc = (await cursor.next()) as WithId<TOutput> | null;
              if (!doc) break;

              // Validate document with schema (only original fields, not lookup fields)
              const validation = v.safeParse(schema, doc);
              if (!validation.success) {
                skippedInvalid++;
                continue;
              }

              // Merge original doc (with lookup fields) with validated output
              const validatedDoc = {
                ...doc,
                ...validation.output,
              } as WithId<TOutput>;

              // Step 1: Prepare - enrich document with external data
              const enrichedDoc = prepare
                ? await prepare(validatedDoc)
                : (validatedDoc as unknown as E);

              // Step 2: Filter - apply custom filtering logic
              const isValid = (await customFilter?.(enrichedDoc)) ?? true;
              if (!isValid) continue;

              // Step 3: Format - transform document to final output format
              const finalDoc = format
                ? await format(enrichedDoc)
                : (enrichedDoc as unknown as R);

              elements.push(finalDoc);
              limit--;
            }
          } finally {
            await cursor.close();
          }
        } else {
          // Use simple find for non-pipeline queries
          const cursor = collection
            .find(query, { ...scanOptions, ...pageBatch })
            .sort(sort as m.Sort);

          try {
            while (hardLimit-- > 0 && limit > 0) {
              const doc = (await cursor.next()) as WithId<TOutput> | null;
              if (!doc) break;

              // Validate document with schema
              const validation = v.safeParse(schema, doc);
              if (!validation.success) {
                skippedInvalid++;
                continue;
              }

              const validatedDoc = validation.output as WithId<TOutput>;

              // Step 1: Prepare - enrich document with external data
              const enrichedDoc = prepare
                ? await prepare(validatedDoc)
                : (validatedDoc as unknown as E);

              // Step 2: Filter - apply custom filtering logic
              const isValid = (await customFilter?.(enrichedDoc)) ?? true;
              if (!isValid) continue;

              // Step 3: Format - transform document to final output format
              const finalDoc = format
                ? await format(enrichedDoc)
                : (enrichedDoc as unknown as R);

              elements.push(finalDoc);
              limit--;
            }
          } finally {
            await cursor.close();
          }
        }

        // If peek was requested, pop the extra row (fetched in cursor's natural order, before any beforeId reverse)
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
          // Calculate position: count of elements before the first returned element
          // After reverse, elements[0] is the earliest in the sorted order
          // Position = total elements before anchor - elements returned
          if (!skipTotal) {
            if (sortMachinery) {
              // exprCursor is always set here — resolveSortAnchor throws
              // instead of returning null.
              const beforeCount = exprCursor
                ? await countViaSortPipeline(sortMachinery, exprCursor)
                : 0;
              position = Math.max(0, beforeCount - elements.length);
            } else if (cursorBranches) {
              // Counted through the SAME shape as `total`: with a filtering
              // `pipeline`, a bare countDocuments would count dropped docs
              // too and `position` would overshoot (multi and scoped already
              // count through the pipeline).
              const beforeQuery = composeCursorQuery(
                [baseQuery as Record<string, unknown>],
                cursorBranches,
              );
              let beforeCount: number;
              if (customPipeline.length > 0) {
                const rows = await collection
                  .aggregate(
                    countingPipeline([
                      { $match: beforeQuery },
                      ...customPipeline,
                    ]),
                    countOptions,
                  )
                  .toArray();
                beforeCount = (rows[0]?.total as number | undefined) ?? 0;
              } else {
                beforeCount = await collection.countDocuments(
                  beforeQuery as m.Filter<TInput>,
                  countOptions,
                );
              }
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
        () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
        run,
        (r) => ({ [TA.RETURNED_ROWS]: r.data.length }),
      );
    },
    countDocuments(filter, options?) {
      const run = () => {
        const session = sessionContext.getSession();
        return collection.countDocuments(filter, readOpts(session, options));
      };
      return traced(
        tele,
        "countDocuments",
        () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
        run,
      );
    },
    estimatedDocumentCount(options?) {
      const run = () => {
        const session = sessionContext.getSession();
        return collection.estimatedDocumentCount(readOpts(session, options));
      };
      return traced(tele, "estimatedDocumentCount", undefined, run);
    },
    distinct(key, filter, options?) {
      const run = () => {
        const session = sessionContext.getSession();
        return collection.distinct(
          key as string,
          filter,
          readOpts(session, options),
        );
      };
      return traced(
        tele,
        "distinct",
        () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
        run,
        (r) => ({ [TA.RETURNED_ROWS]: r.length }),
      );
    },

    // Document update operations
    replaceOne(filter, replacement, options?) {
      const run = () => {
        const validation = v.safeParse(schema, replacement);
        if (!validation.success) {
          throw new DocumentValidationError(validation);
        }

        const sanitizedReplacement = sanitizeForMongoDB(validation.output, {
          undefinedBehavior: opts.undefinedBehavior || "remove",
          deep: true,
        }) as unknown as TInput;
        const session = sessionContext.getSession();
        return collection.replaceOne(filter, sanitizedReplacement, {
          session,
          ...options,
        });
      };
      return traced(
        tele,
        "replaceOne",
        () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
        run,
        (r) => ({
          [TA.MATCHED_COUNT]: r.matchedCount,
          [TA.MODIFIED_COUNT]: r.modifiedCount,
          [TA.UPSERTED_COUNT]: r.upsertedCount,
        }),
      );
    },
    updateOne(filter, update, options?) {
      const run = (op?: OpContext) => {
        const sanitizedUpdate = checkedUpdate(filter, update, options?.upsert);
        return retryOnWriteConflict(
          async () => {
            const session = sessionContext.getSession();
            return await collection.updateOne(
              filter as m.Filter<TInput>,
              sanitizedUpdate,
              {
                session,
                ...options,
              },
            );
          },
          op ? { onRetry: op.onRetry } : undefined,
        );
      };
      return traced(
        tele,
        "updateOne",
        () => ({
          [TA.FILTER_KEYS]: filterKeys(filter),
          [TA.UPDATE_OPERATORS]: updateOperators(update),
        }),
        run,
        (r) => ({
          [TA.MATCHED_COUNT]: r.matchedCount,
          [TA.MODIFIED_COUNT]: r.modifiedCount,
          [TA.UPSERTED_COUNT]: r.upsertedCount,
        }),
      );
    },
    updateMany(filter, update, options?) {
      const run = (op?: OpContext) => {
        const sanitizedUpdate = checkedUpdate(filter, update, options?.upsert);
        return retryOnWriteConflict(
          async () => {
            const session = sessionContext.getSession();
            return await collection.updateMany(filter, sanitizedUpdate, {
              session,
              ...options,
            });
          },
          op ? { onRetry: op.onRetry } : undefined,
        );
      };
      return traced(
        tele,
        "updateMany",
        () => ({
          [TA.FILTER_KEYS]: filterKeys(filter),
          [TA.UPDATE_OPERATORS]: updateOperators(update),
        }),
        run,
        (r) => ({
          [TA.MATCHED_COUNT]: r.matchedCount,
          [TA.MODIFIED_COUNT]: r.modifiedCount,
          [TA.UPSERTED_COUNT]: r.upsertedCount,
        }),
      );
    },

    // Document delete operations
    deleteOne(filter, options?) {
      const run = () => {
        const session = sessionContext.getSession();
        return collection.deleteOne(filter, { session, ...options });
      };
      return traced(
        tele,
        "deleteOne",
        () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
        run,
        (r) => ({ [TA.DELETED_COUNT]: r.deletedCount }),
      );
    },
    deleteMany(filter, options?) {
      const run = () => {
        if (opts.safeDelete) {
          const filterSize = Object.keys(filter ?? {}).length;
          if (filterSize === 0) throw new Error("Filter is empty");

          let anyValidFilter = false;
          for (const key in filter) {
            if (key === "_id") continue;
            const value = filter[key];
            if (value !== undefined) {
              anyValidFilter = true;
              break;
            }
          }

          if (!anyValidFilter) {
            throw new Error("Filter is empty or only contains _id");
          }
        }

        const session = sessionContext.getSession();
        return collection.deleteMany(filter, { session, ...options });
      };
      return traced(
        tele,
        "deleteMany",
        () => ({ [TA.FILTER_KEYS]: filterKeys(filter) }),
        run,
        (r) => ({ [TA.DELETED_COUNT]: r.deletedCount }),
      );
    },
    deleteIds(ids, options?) {
      const run = async () => {
        if (!Array.isArray(ids)) {
          throw new TypeError("deleteIds: ids must be an array");
        }
        for (const id of ids) {
          if (!isExplicitId(id)) {
            throw new TypeError(
              "deleteIds: every id must be a string, a finite number or an ObjectId",
            );
          }
          v.parse(schema.entries._id, id);
        }
        if (ids.length === 0) return 0;
        const session = sessionContext.getSession();
        const result = await collection.deleteMany(
          { _id: { $in: [...ids] } } as m.Filter<TInput>,
          { session, ...options },
        );
        if (!result.acknowledged) throw new Error("Delete failed");
        return result.deletedCount;
      };
      return traced(
        tele,
        "deleteIds",
        () => ({
          [TA.FILTER_KEYS]: "_id",
          [TA.BATCH_SIZE]: Array.isArray(ids) ? ids.length : 0,
        }),
        run,
        (count) => ({ [TA.DELETED_COUNT]: count }),
      );
    },

    findOneAndDelete,
    findOneAndReplace,
    findOneAndUpdate,

    // Bulk operations
    aggregate(pipeline, options?) {
      const session = sessionContext.getSession();
      return collection.aggregate(pipeline, readOpts(session, options));
    },
    bulkWrite(operations, options?) {
      for (const operation of operations) {
        for (const body of Object.values(operation) as Array<
          Record<string, unknown>
        >) {
          refuseComputedWrite(body.document);
          refuseComputedWrite(body.update);
          refuseComputedWrite(body.replacement);
        }
      }
      const run = () => {
        const session = sessionContext.getSession();
        return collection.bulkWrite(operations, { session, ...options });
      };
      return traced(
        tele,
        "bulkWrite",
        () => ({ [TA.BATCH_SIZE]: operations.length }),
        run,
        (r) => ({
          [TA.INSERTED_COUNT]: r.insertedCount,
          [TA.MATCHED_COUNT]: r.matchedCount,
          [TA.MODIFIED_COUNT]: r.modifiedCount,
          [TA.UPSERTED_COUNT]: r.upsertedCount,
          [TA.DELETED_COUNT]: r.deletedCount,
        }),
      );
    },
    initializeOrderedBulkOp(options?) {
      const session = sessionContext.getSession();
      return collection.initializeOrderedBulkOp({ session, ...options });
    },
    initializeUnorderedBulkOp(options?) {
      const session = sessionContext.getSession();
      return collection.initializeUnorderedBulkOp({ session, ...options });
    },

    // Index operations
    createIndex(
      indexSpec: m.IndexSpecification,
      options?: m.CreateIndexesOptions,
    ) {
      const session = sessionContext.getSession();
      return collection.createIndex(indexSpec, { session, ...options });
    },
    createIndexes(indexSpecs, options?) {
      const session = sessionContext.getSession();
      return collection.createIndexes(indexSpecs, { session, ...options });
    },
    dropIndex(indexName, options?) {
      const session = sessionContext.getSession();
      return collection.dropIndex(indexName, { session, ...options });
    },
    dropIndexes(options?) {
      const session = sessionContext.getSession();
      return collection.dropIndexes({ session, ...options });
    },
    indexes,
    listIndexes(options?) {
      const session = sessionContext.getSession();
      return collection.listIndexes({ session, ...options });
    },
    indexExists(indexes, options?) {
      const session = sessionContext.getSession();
      return collection.indexExists(indexes, { session, ...options });
    },
    indexInformation(options) {
      const session = sessionContext.getSession();
      return collection.indexInformation({ session, ...options });
    },

    // Search operations
    createSearchIndex(description) {
      return collection.createSearchIndex(description);
    },
    createSearchIndexes(descriptions) {
      return collection.createSearchIndexes(descriptions);
    },
    dropSearchIndex(name) {
      return collection.dropSearchIndex(name);
    },
    listSearchIndexes(name, options?) {
      const session = sessionContext.getSession();
      return collection.listSearchIndexes(name, { session, ...options });
    },
    updateSearchIndex(name, indexSpec) {
      return collection.updateSearchIndex(name, indexSpec);
    },

    // Collection operations
    drop(options?) {
      const session = sessionContext.getSession();
      return collection.drop({ session, ...options });
    },
    isCapped(options?) {
      const session = sessionContext.getSession();
      return collection.isCapped({ session, ...options });
    },
    options(options?) {
      const session = sessionContext.getSession();
      return collection.options({ session, ...options });
    },
    rename(newName, options?) {
      const session = sessionContext.getSession();
      return collection.rename(newName, { session, ...options });
    },
    watch(pipeline, options?) {
      const session = sessionContext.getSession();
      return collection.watch(pipeline, readOpts(session, options));
    },
  };
  return result;
}
