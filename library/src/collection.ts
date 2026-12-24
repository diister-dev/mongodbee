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
  saysNothing,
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
import { readPage } from "./paginate.ts";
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
import type { Page } from "./page.ts";

import type { AggregationStage } from "./types.ts";
import { createLogger } from "./utils/logger.ts";

const log = createLogger("collection");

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

function simpleStageBuilder(collectionName: string): SimpleStageBuilder {
  const externalLookup: SimpleStageBuilder["externalLookup"] = (
    from,
    localField,
    foreignField,
    asOrOptions,
  ) => {
    const options =
      typeof asOrOptions === "string" ? { as: asOrOptions } : asOrOptions;
    return {
      $lookup: {
        from,
        localField,
        foreignField,
        as: options?.as ?? localField,
        ...(options?.let && { let: options.let }),
        ...(options?.pipeline && { pipeline: options.pipeline }),
      },
    };
  };
  return {
    match: ($match) => ({ $match }),
    unwind: (field) => ({
      $unwind: field.startsWith("$") ? field : `$${field}`,
    }),
    lookup: (...join) => externalLookup(collectionName, ...join),
    externalLookup,
    project: ($project) => ({ $project }),
    addFields: ($addFields) => ({ $addFields }),
    group: ($group) => ({ $group }),
    sort: ($sort) => ({ $sort }),
    limit: ($limit) => ({ $limit }),
    skip: ($skip) => ({ $skip }),
  };
}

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
        const stage = simpleStageBuilder(collectionName);
        return readPage(
          {
            log,
            collection,
            readOptions: readOpts(
              sessionContext.getSession(),
              options?.readPreference && {
                readPreference: options.readPreference,
              },
            ),
            holds: {},
            schema,
            missingAnchor: "restarts",
            sortStages: options?.sortPipeline?.(stage) ?? [],
            pipeline: options?.pipeline?.(stage) ?? [],
          },
          { ...filter },
          options,
        );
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
        const { _id, ...named } = filter ?? {};
        if (opts.safeDelete && saysNothing(named)) {
          throw new Error("Filter is empty or only contains _id");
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
