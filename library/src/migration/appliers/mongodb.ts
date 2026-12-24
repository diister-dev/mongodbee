/**
 * @fileoverview MongoDB applier v2 - Refactored with concise syntax
 *
 * This module provides a MongoDB applier that executes migration operations
 * against real MongoDB databases. Refactored to use a more concise and
 * maintainable syntax similar to the memory applier.
 *
 * @module
 */

import { setImmediate } from "node:timers/promises";
import type { Collection, Document } from "mongodb";
import type { Db } from "../../mongodb.ts";
import type {
  MigrationDefinition,
  MigrationRule,
  MigrationTransformContext,
  SchemasDefinition,
  TransformLookup,
  TransformLookupResults,
} from "../types.ts";
import { resolveLookups } from "../utils/transform-lookups.ts";
import * as v from "valibot";
import { toMongoValidator } from "../../validator.ts";
import { dirtyEquivalent } from "../../utils/object.ts";
import { idAfter } from "../../utils/id-cursor.ts";
import {
  applyCollectionIndexes,
  applyTimeSeriesIndexes,
  applyMultiCollectionIndexes,
} from "../../indexes-applier.ts";
import {
  fieldsOf,
  indexesOf,
  normalizeTypes,
  type TypeInput,
} from "../../type-definition.ts";
import {
  createMetadataSchemas,
  createMultiCollectionInfo,
  discoverMultiCollectionInstances,
  MULTI_COLLECTION_INFO_TYPE,
  MULTI_COLLECTION_MIGRATIONS_TYPE,
  multiCollectionInstanceExists,
  recordMultiCollectionMigration,
  shouldInstanceReceiveMigrationFromChain,
} from "../multicollection-registry.ts";
import {
  extractIdPrefix,
  flowDocumentPrefix,
  flowScopeTargetId,
  flowTargetId,
  resolveSeedId,
} from "../utils/seed-id.ts";
import {
  createLiveTransformContext,
  SIBLING_READ_CAP,
  siblingReadOverCap,
  withTransformScope,
} from "../utils/transform-context.ts";
import { getIrreversibleOperations } from "../builder.ts";
import { scopedMultiCollection } from "../../scoped-multi-collection.ts";
import { getSessionContext } from "../../session.ts";
import { PRIMARY, primaryCollection } from "../../read-preference.ts";
import {
  planTimeSeriesChange,
  type TimeSeriesDefinition,
  TimeSeriesOptionsDriftError,
} from "../../time-series.ts";
import {
  applyTimeSeriesPlan,
  ensureTimeSeries,
  inspectTimeSeries,
} from "../../utils/ensure-time-series.ts";
import { MOVE_MAX_PASSES, moveDocumentsOfType } from "./move-type.ts";
import {
  createUnchangedWrites,
  digestOf,
  type Replacement,
  type Snapshot,
} from "./unchanged-writes.ts";
import { createLogger } from "../../utils/logger.ts";
import { keepMigrationLock, recordApplying } from "../migration-lock.ts";
import { applyComputed } from "../../computed-apply.ts";
import {
  clearValidatorSuspension,
  recordValidatorSuspension,
} from "../validator-guard.ts";
import { computedTopology } from "../../computed-topology.ts";
import {
  computedUnsetPath,
  parentDeclaresComputed,
} from "../computed-operation.ts";

const log = createLogger("migration-applier");

/** The longest the transforms of a page hold the event loop. */
const YIELD_AFTER_MS = 50;

const NOTHING_REFUSED: ReadonlySet<string> = new Set();

/**
 * Resolve the `_id` of a seed document: honour an explicit `_id`, else
 * derive a deterministic one (so apply and reverse compute the same id and
 * rollback can delete exactly what was inserted).
 */
function resolveSeedDocId(
  originalDoc: Record<string, unknown>,
  schemaIdField: unknown,
  fallbackPrefix: string,
  migrationId: string,
  opSignature: string,
  docIndex: number,
): string {
  return resolveSeedId(
    originalDoc,
    schemaIdField,
    fallbackPrefix,
    migrationId,
    opSignature,
    docIndex,
  );
}

/** The sibling documents of every scope a transform will walk, by scope then
 *  by type, so `up` and `down` read them without a query per document. */
export type SiblingsByScope = ReadonlyMap<
  string,
  Readonly<Record<string, readonly Record<string, unknown>[]>>
>;

/** A level at which a collection refuses invalid documents. */
type ValidationLevel = "strict" | "moderate";

/** A batch transformer: the document, plus what its lookups matched. */
type DocumentTransformer = (
  doc: Record<string, unknown>,
  found: TransformLookupResults,
) => Record<string, unknown>;

/** Binds a transform to the siblings of the scope each document lives in. */
export function withScope(
  transform: (
    doc: Record<string, unknown>,
    context: MigrationTransformContext,
  ) => Record<string, unknown>,
  siblings: SiblingsByScope,
  context: MigrationTransformContext,
): DocumentTransformer {
  return (doc, found) => {
    const scope = typeof doc._scope === "string" ? doc._scope : undefined;
    return transform(
      doc,
      withTransformScope(context, {
        scope,
        siblings: (scope !== undefined ? siblings.get(scope) : undefined) ?? {},
        found,
      }),
    );
  };
}

/**
 * Wrap a scoped-collection transformer so the discriminators (`_id`, `_type`,
 * `_scope`) are ALWAYS re-pinned from the original document after the user
 * transform runs. A transform that accidentally drops `_scope`/`_type` would
 * otherwise make its documents invisible to every scoped query — and, because
 * the memory (simulation) applier already force-restores these fields, a
 * dry-run would pass while production silently corrupted the data. Re-pinning
 * here keeps the two appliers in lockstep: the discriminators can never be lost.
 */
function repinScopedDiscriminators(
  transform: DocumentTransformer,
): DocumentTransformer {
  return (doc, found) => {
    const { _id } = doc;
    return {
      ...transform(doc, found),
      _type: doc._type,
      _scope: doc._scope,
      _id,
    };
  };
}

/**
 * A single progress/measurement event emitted from a long-running migration
 * loop. Doubles as a performance probe: `processed` + `elapsedMs` yield live
 * throughput (docs/s) with no external profiler — the foundation for the
 * measure → optimize → re-measure loop.
 */
export interface MigrationProgressEvent {
  /**
   * The operation type or migration phase currently running, e.g.
   * "flow_to_scope", "seed_collection", or "validators+indexes".
   */
  operationType: string;
  /** Collection being written to / transformed (when meaningful). */
  collection?: string;
  /** Lifecycle phase of this operation's loop. */
  phase: "start" | "progress" | "done";
  /** Documents (or instances) processed so far within this operation. */
  processed: number;
  /** Total expected count, when cheaply knowable; `undefined` otherwise. */
  total?: number;
  /** Wall-clock milliseconds since this operation's loop started. */
  elapsedMs: number;
}

/**
 * Configuration options for the MongoDB applier
 */
export interface MongodbApplierOptions {
  /** Whether to validate operations strictly before applying */
  strictValidation?: boolean;
  /** Maximum number of documents to process in a single batch */
  batchSize?: number;
  /** Current migration ID being applied (for version tracking) */
  currentMigrationId?: string;
  /**
   * Optional hook invoked from long-running loops (transform, flow,
   * flow_to_scope). Use it to render live progress AND to measure throughput.
   * Defaults to a no-op, so it costs nothing when unused.
   */
  onProgress?: (event: MigrationProgressEvent) => void;
  /**
   * Limits the operations on "every instance of a model" to this one. A
   * catch-up replays a migration for the instance that missed it, and the
   * others already have it.
   */
  onlyInstance?: string;
}

const DEFAULT_OPTIONS: Required<Omit<MongodbApplierOptions, "onlyInstance">> = {
  strictValidation: true,
  batchSize: 1000,
  currentMigrationId: "unknown",
  onProgress: () => {},
};

export type ApplyMigrationHooks = {
  readonly beforeOperation?: (operation: MigrationRule) => Promise<void>;
  readonly afterOperation?: (operation: MigrationRule) => Promise<void>;
};

export function createMongodbApplier(
  db: Db,
  migration: MigrationDefinition,
  options: MongodbApplierOptions = {},
): {
  applyOperation: (operation: MigrationRule) => Promise<void>;
  reverseOperation: (operation: MigrationRule) => Promise<void>;
  applyMigration: (
    operations: MigrationRule[],
    direction: "up" | "down",
    hooks?: ApplyMigrationHooks,
  ) => Promise<void>;
  catchUp: (
    instance: string,
    operations: readonly MigrationRule[],
  ) => Promise<void>;
  synchronizeModel: (modelType: string) => Promise<void>;
  setCurrentMigrationId: (migrationId: string) => void;
} {
  const opts = { ...DEFAULT_OPTIONS, ...options };
  const context = createLiveTransformContext(migration.id);
  const writes = createUnchangedWrites(db);

  // Track which multi-model instances have been recorded for this migration
  // to avoid duplicate recordings when multiple operations target the same instance
  const recordedInstances = new Set<string>();

  /**
   * Build a progress reporter for one operation. Emits a `start` event now, a
   * throttled `progress` event roughly every `batchSize` items, and a final
   * `done`. `processed` + `elapsedMs` let a consumer compute throughput.
   */
  function makeReporter(
    operationType: string,
    collection: string | undefined,
    total: number | undefined,
  ): { add: (n: number) => void; done: () => void } {
    const start = performance.now();
    let processed = 0;
    let lastEmit = start;
    const emit = (phase: MigrationProgressEvent["phase"]) =>
      opts.onProgress({
        operationType,
        collection,
        phase,
        processed,
        total,
        elapsedMs: performance.now() - start,
      });
    emit("start");
    return {
      add(n) {
        processed += n;
        // Throttle emits by TIME (~20/s) rather than by document count, so the
        // signal works for both doc-batch loops (millions of items) and the
        // per-instance sync loop (one item ≈ one collection).
        const now = performance.now();
        if (now - lastEmit >= 50) {
          lastEmit = now;
          emit("progress");
        }
      },
      done() {
        emit("done");
      },
    };
  }

  /**
   * Insert seed documents in batches, emitting progress so a large seed isn't
   * a silent wait. The total is known up front, so the line shows a bar + %.
   *
   * Writes are idempotent: every seed doc already carries a DETERMINISTIC `_id`
   * (see utils/seed-id.ts), so a `replaceOne {upsert:true}` keyed on `_id` is
   * exactly-once. A plain `insertMany` would throw E11000 on the first already
   * inserted doc when a crashed migration (some pages written, migration not
   * recorded) is retried — permanently bricking it. The upsert form re-runs
   * cleanly.
   */
  async function insertSeedBatches(
    collection: ReturnType<Db["collection"]>,
    documents: unknown[],
    operationType: string,
    collectionName: string,
  ): Promise<void> {
    const reporter = makeReporter(
      operationType,
      collectionName,
      documents.length,
    );
    for (let i = 0; i < documents.length; i += opts.batchSize) {
      const batch = documents.slice(i, i + opts.batchSize);
      const bulkOps = batch.map((doc) => ({
        replaceOne: {
          filter: { _id: (doc as Record<string, unknown>)._id } as Record<
            string,
            unknown
          >,
          replacement: doc,
          upsert: true,
        },
      }));
      if (bulkOps.length > 0) {
        await collection.bulkWrite(bulkOps as any);
      }
      reporter.add(batch.length);
    }
    reporter.done();
  }

  let adopting: ReadonlySet<string> = new Set();

  function instancesOfModel(modelType: string): Promise<string[]> {
    return discoverMultiCollectionInstances(db, modelType, { adopting });
  }

  async function instancesToMigrate(modelType: string): Promise<string[]> {
    const instances = await instancesOfModel(modelType);
    return options.onlyInstance === undefined
      ? instances
      : instances.filter((name) => name === options.onlyInstance);
  }

  /**
   * Run `fn` over every instance with bounded concurrency. Falls back to fully
   * sequential when a MongoDB session is active — sessions are NOT
   * concurrency-safe, so a migration wrapped in `withSession()` stays correct.
   * Errors propagate (the first rejection fails the whole batch). Used for the
   * per-instance validator/index/record loops, which dominate the cost of a
   * migration spanning many multi-model instances.
   */
  async function forEachBounded<T>(
    instances: readonly T[],
    fn: (instance: T) => Promise<void>,
  ): Promise<void> {
    const session = getSessionContext(db.client).getSession();
    const concurrency = session ? 1 : Math.min(16, instances.length || 1);
    let next = 0;
    const worker = async () => {
      while (next < instances.length) {
        const i = next++;
        await fn(instances[i]);
      }
    };
    await Promise.all(Array.from({ length: concurrency }, () => worker()));
  }

  /**
   * Best-effort row count for a filter — instant `estimatedDocumentCount` for
   * the whole-collection case, accurate `countDocuments` for a filtered set.
   * Returns `undefined` (never throws) if counting fails: a missing
   * denominator must not abort a migration.
   */
  async function countForProgress(
    collectionName: string,
    filter: Record<string, unknown>,
  ): Promise<number | undefined> {
    try {
      const collection = primaryCollection(db, collectionName);
      return Object.keys(filter).length === 0
        ? await collection.estimatedDocumentCount()
        : await collection.countDocuments(filter as Record<string, unknown>);
    } catch {
      return undefined;
    }
  }

  /**
   * Every document of `documentType` leaves `from` for `into`, as it is,
   * without losing a write made meanwhile (move-type.ts). The target is created
   * when missing, as `flow` creates its own.
   */
  async function moveScopedType(
    operationType: string,
    from: string,
    into: string,
    documentType: string,
  ): Promise<void> {
    if (opts.strictValidation && !(await collectionExists(from))) {
      throw new Error(`Scoped multi-collection ${from} does not exist`);
    }
    await ensureCollection(into);
    const reporter = makeReporter(
      operationType,
      into,
      await countForProgress(from, { _type: documentType }),
    );
    await moveDocumentsOfType(
      {
        source: primaryCollection(db, from),
        target: primaryCollection(db, into),
        batchSize: opts.batchSize,
        progress: reporter.add,
      },
      { from, into, documentType },
    );
    reporter.done();
  }

  /** The way out when an interrupted run may have renamed `from` already. */
  async function renamedAlready(from: string, to: string): Promise<string> {
    return (await collectionExists(to))
      ? `, but ${to} does. If an interrupted run renamed it, undo that, then run the command again: db.getCollection(${JSON.stringify(to)}).renameCollection(${JSON.stringify(from)})`
      : "";
  }

  /**
   * Helper to check if a collection exists
   */
  async function collectionExists(collectionName: string): Promise<boolean> {
    // Do NOT swallow errors here: listCollections already returns an empty
    // array for a missing collection, so the only thing a catch could hide is a
    // real fault (auth, connection, transient cluster error). Reporting that as
    // "collection does not exist" silently skips validator/index re-sync and
    // masks the true cause — let it propagate so the migration fails loudly.
    const collections = await db
      .listCollections({ name: collectionName }, { readPreference: PRIMARY })
      .toArray();
    return collections.length > 0;
  }

  /**
   * Drops a collection, tolerating ONLY the "collection does not exist" case
   * (so a `consume` re-run stays idempotent). Any other failure — auth denial,
   * write conflict, transient cluster error — must propagate: silently
   * swallowing it would report a green migration while leaving a consumed
   * source collection behind with its data still intact.
   */
  async function dropToleratingMissing(collectionName: string): Promise<void> {
    try {
      await primaryCollection(db, collectionName).drop();
    } catch (error) {
      const e = error as { code?: number; codeName?: string };
      if (e?.code === 26 || e?.codeName === "NamespaceNotFound") return;
      throw error;
    }
  }

  /**
   * Creates a collection, tolerating ONLY "it already exists".
   *
   * A flow writes its target through upserts, which create the collection
   * implicitly — but only when there is something to write. From an empty
   * source the target would never exist, so a following `renameCollection`
   * fails here while the memory applier (which creates the bucket regardless)
   * passes `check`.
   */
  async function ensureCollection(collectionName: string): Promise<void> {
    try {
      await db.createCollection(collectionName);
    } catch (error) {
      const e = error as { code?: number; codeName?: string };
      if (e?.code === 48 || e?.codeName === "NamespaceExists") return;
      throw error;
    }
  }

  /**
   * Helper to disable validator for a collection temporarily
   */
  async function disableValidator(collectionName: string): Promise<void> {
    if (await collectionExists(collectionName)) {
      try {
        await db.command({
          collMod: collectionName,
          validator: {},
          validationLevel: "off",
        });
      } catch (error) {
        // Tolerate errors (collection might not have validators)
        log.warn(`Could not disable validator for ${collectionName}:`, error);
      }
    }
  }

  async function applyTimeSeriesDeclaredIndexes(
    collectionName: string,
    definition: TimeSeriesDefinition,
  ): Promise<void> {
    await applyTimeSeriesIndexes(
      primaryCollection(db, collectionName),
      v.object(definition.schema.entries),
      { composites: definition.indexes },
    );
  }

  /**
   * Brings an existing time series collection to `target` with `collMod`,
   * or throws when it is missing, of another kind, or when a difference
   * cannot be applied — before anything is changed.
   */
  async function updateTimeSeriesOptions(
    collectionName: string,
    target: TimeSeriesDefinition,
    context: string,
  ): Promise<void> {
    const inspection = await inspectTimeSeries(
      db,
      collectionName,
      target.options,
    );
    if (inspection.state === "missing") {
      if (opts.strictValidation) {
        throw new Error(
          `${context}: time series collection ${collectionName} does not exist`,
        );
      }
      return;
    }
    if (inspection.state === "not-time-series") {
      throw new TimeSeriesOptionsDriftError(collectionName, [
        `"${collectionName}" exists as a ${inspection.type === "view" ? "view" : "regular collection"}, not as a time series collection`,
      ]);
    }
    await applyTimeSeriesPlan(db, collectionName, inspection.plan);
  }

  /**
   * Synchronizes validators and indexes for all collections, multi-collections, and multi-models
   * based on the target schemas
   */
  async function synchronizeValidatorsAndIndexes(
    schemas: SchemasDefinition,
  ): Promise<void> {
    // Each collection is restored on its own: one failure (a unique index
    // that existing documents violate, a transient error) used to abort the
    // whole pass and leave every LATER collection without its validator,
    // silently. Now every collection is attempted and the failures are
    // thrown together at the end.
    const failures: string[] = [];

    // One listCollections for the whole pass, instead of one per collection:
    // the pass creates and drops nothing, so the snapshot stays true.
    const stored = new Map<string, Record<string, unknown>>();
    for (const info of await db
      .listCollections({}, { readPreference: PRIMARY })
      .toArray()) {
      if (info.type === "view") continue;
      stored.set(
        info.name,
        (info as { options?: Record<string, unknown> }).options ?? {},
      );
    }
    // A validator already in place and enforced is not written again: the
    // collMod it skips would leave exactly what is stored — the level is
    // compared as stored, not defaulted, so a collection created without one
    // still gets it written. validationAction is not compared because these
    // collMods never set it.
    const setValidator = async (
      collectionName: string,
      validator: Record<string, unknown>,
    ): Promise<void> => {
      const options = stored.get(collectionName) ?? {};
      if (
        options.validationLevel === "strict" &&
        dirtyEquivalent(options.validator ?? {}, validator)
      ) {
        return;
      }
      await db.command({
        collMod: collectionName,
        validator,
        validationLevel: "strict",
      });
    };

    const attempt = async (
      name: string,
      work: () => Promise<void>,
    ): Promise<void> => {
      try {
        await work();
      } catch (error) {
        failures.push(
          `${name}: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
    };

    // Synchronize simple collections
    if (schemas.collections) {
      for (const [collectionName, schema] of Object.entries(
        schemas.collections,
      )) {
        await attempt(collectionName, async () => {
          if (stored.has(collectionName)) {
            // Update validator
            const collectionSchema = v.object(fieldsOf(schema));
            const validator = toMongoValidator(collectionSchema);
            await setValidator(collectionName, validator);

            // Synchronize indexes using shared applier
            const collection = primaryCollection(db, collectionName);
            await applyCollectionIndexes(collection, collectionSchema, {
              composites: indexesOf(schema),
            });
          }
        });
      }
    }

    // Synchronize multi-collections (WITH metadata)
    if (schemas.multiCollections) {
      for (const [collectionName, multiSchema] of Object.entries(
        schemas.multiCollections,
      )) {
        await attempt(collectionName, async () => {
          if (stored.has(collectionName)) {
            // Build union validator with metadata schemas
            const typeSchemas = Object.entries(multiSchema).map(
              ([typeName, typeSchema]) =>
                v.object({
                  _type: v.literal(typeName),
                  ...fieldsOf(typeSchema),
                }),
            );

            // Include metadata schemas so _information and _migrations documents can be inserted
            const allSchemas = [...typeSchemas, ...createMetadataSchemas()];

            const unionSchema =
              allSchemas.length > 0
                ? v.union(allSchemas as any)
                : v.object({ _type: v.string() });

            const validator = toMongoValidator(unionSchema);
            await setValidator(collectionName, validator);

            // Synchronize indexes using shared applier
            const collection = primaryCollection(db, collectionName);
            const schemasPerType = Object.entries(multiSchema).reduce<
              Record<
                string,
                v.ObjectSchema<
                  Record<
                    string,
                    v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
                  >,
                  undefined
                >
              >
            >((acc, [typeName, typeSchema]) => {
              acc[typeName] = v.object(fieldsOf(typeSchema));
              return acc;
            }, {});
            await applyMultiCollectionIndexes(collection, schemasPerType, {
              composites: normalizeTypes(multiSchema).indexes,
            });
          }
        });
      }
    }

    // Synchronize multi-models (WITH metadata). The validator + per-type index
    // schemas are IDENTICAL for every instance of a model type, so build them
    // ONCE per type, then fan out across instances with bounded concurrency —
    // this loop is the dominant cost of a migration over many instances.
    if (schemas.multiModels) {
      for (const [modelType, multiSchema] of Object.entries(
        schemas.multiModels,
      )) {
        const instances = await instancesOfModel(modelType);
        if (instances.length === 0) continue;

        // Build union validator with metadata schemas (once per model type).
        const typeSchemas = Object.entries(multiSchema).map(
          ([typeName, typeSchema]) =>
            v.object({
              _type: v.literal(typeName),
              ...fieldsOf(typeSchema),
            }),
        );
        const allSchemas = [...typeSchemas, ...createMetadataSchemas()];
        const unionSchema =
          allSchemas.length > 0
            ? v.union(allSchemas as any)
            : v.object({ _type: v.string() });
        const validator = toMongoValidator(unionSchema);
        const schemasPerType = Object.entries(multiSchema).reduce(
          (acc, [typeName, typeSchema]) => {
            acc[typeName] = v.object(fieldsOf(typeSchema));
            return acc;
          },
          {} as Record<
            string,
            v.ObjectSchema<
              Record<
                string,
                v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
              >,
              undefined
            >
          >,
        );

        const modelComposites = normalizeTypes(multiSchema).indexes;

        // `discoverMultiCollectionInstances` only returns existing collections,
        // so the previous per-instance `collectionExists` guard was a redundant
        // listCollections round-trip — dropped.
        const syncReporter = makeReporter(
          "validators+indexes",
          modelType,
          instances.length,
        );
        await forEachBounded(instances, (instanceName) =>
          attempt(instanceName, async () => {
            await setValidator(instanceName, validator);
            await applyMultiCollectionIndexes(
              primaryCollection(db, instanceName),
              schemasPerType,
              { composites: modelComposites },
            );
            syncReporter.add(1);
          }),
        );
        syncReporter.done();
      }
    }

    // Synchronize scoped multi-collections — delegate to the runtime factory
    // so validator + scoped indexes match exactly what scopedMultiCollection()
    // would apply.
    if (schemas.scopedMultiCollections) {
      for (const [collectionName, scopedSchema] of Object.entries(
        schemas.scopedMultiCollections,
      )) {
        await attempt(collectionName, async () => {
          const options = stored.get(collectionName);
          if (options) {
            // This run switched the validator off itself. Put the level back
            // first (the rules follow, from `ensureValidator`), so that
            // `ensureValidator` does not report its own planned restore as
            // "validation was off": that warning fired for every scoped
            // collection of every migration, and drowned the one case it
            // exists for, a validator something ELSE left off.
            if (
              options.validationLevel !== "strict" ||
              options.validationAction !== "error"
            ) {
              await db.command({
                collMod: collectionName,
                validationLevel: "strict",
                validationAction: "error",
              });
            }
            await scopedMultiCollection(db, collectionName, {
              scope: scopedSchema.scope,
              types: scopedSchema.types as any,
              schemaManagement: "auto",
            });
          }
        });
      }
    }

    // Time series collections have no validator to restore. Their indexes
    // are reconciled, and their options compared with the snapshot: the
    // operations of a migration are the only thing that changes them, so a
    // difference left here is drift — reported, never applied on the quiet.
    if (schemas.timeSeriesCollections) {
      for (const [collectionName, definition] of Object.entries(
        schemas.timeSeriesCollections,
      )) {
        await attempt(collectionName, async () => {
          if (!stored.has(collectionName)) return;
          await applyTimeSeriesDeclaredIndexes(collectionName, definition);
          const inspection = await inspectTimeSeries(
            db,
            collectionName,
            definition.options,
          );
          if (inspection.state === "not-time-series") {
            throw new TimeSeriesOptionsDriftError(collectionName, [
              `"${collectionName}" exists as a ${inspection.type === "view" ? "view" : "regular collection"}, not as a time series collection`,
            ]);
          }
          if (inspection.state !== "exists") return;
          if (inspection.plan.blocked.length > 0) {
            throw new TimeSeriesOptionsDriftError(
              collectionName,
              inspection.plan.blocked,
            );
          }
          if (inspection.plan.changes.length > 0) {
            log.warn(
              `Time series "${collectionName}" differs from the migration's schema: ${inspection.plan.changes.join("; ")}. ` +
                `Not applied: add timeSeriesCollection("${collectionName}").updateOptions() to a migration.`,
            );
          }
        });
      }
    }

    if (failures.length > 0) {
      throw new Error(
        `Could not restore validators/indexes of ${failures.length} collection(s): ${failures.join("; ")}`,
      );
    }
  }

  /** Every collection the target schemas declare, instances included. */
  let declared: string[] = [];

  /** Collections the operations write into and the target schemas no longer
   *  (or do not yet) declare: a rename's source, a rolled back creation. */
  let recorded: string[] = [];
  let undeclared = new Map<string, ValidationLevel>();

  /**
   * Physical collections `operations` write documents into, or `undefined`
   * when one of them is not known here — every declared collection is then
   * suspended, as it always was. Only writes need a validator off: the old
   * validator would reject documents already in the new shape.
   */
  async function collectionsWrittenBy(
    operations: MigrationRule[],
  ): Promise<Set<string> | undefined> {
    const written = new Set<string>();
    const instancesOf = async (modelType: string) => {
      for (const name of await instancesOfModel(modelType)) {
        written.add(name);
      }
    };
    for (const operation of operations) {
      switch (operation.type) {
        case "create_collection":
        case "create_multicollection":
        case "create_scoped_multicollection":
        case "create_timeseries_collection":
        case "update_timeseries_options":
        case "update_indexes":
          break;
        case "create_multimodel_instance":
        case "mark_as_multimodel":
        case "seed_collection":
        case "seed_multicollection_type":
        case "seed_scoped_multicollection_type":
        case "seed_multimodel_instance_type":
        case "transform_collection":
        case "transform_multicollection_type":
        case "transform_scoped_multicollection_type":
        case "transform_multimodel_instance_type":
        case "delete_multicollection_type":
        case "delete_scoped_multicollection_type":
        case "delete_multicollection_documents":
        case "delete_collection_documents":
        case "delete_multimodel_instance_documents":
        case "delete_scoped_multicollection_documents":
        case "dedupe_collection_documents":
        case "dedupe_multicollection_documents":
        case "dedupe_scoped_multicollection_documents":
        case "rename_multicollection_type":
          written.add(operation.collectionName);
          break;
        case "seed_multimodel_instances_type":
        case "transform_multimodel_instances_type":
        case "delete_multimodel_instances_type":
        case "delete_multimodel_instances_documents":
        case "rename_multimodel_instances_type":
          await instancesOf(operation.modelType);
          break;
        case "flow":
          written.add(operation.from.collection);
          written.add(operation.into.collection);
          break;
        case "flow_to_scope":
          written.add(operation.into.collection);
          if (operation.from.kind === "collection") {
            written.add(operation.from.name);
          } else if (operation.from.kind === "multiModelInstances") {
            await instancesOf(operation.from.model);
          } else {
            written.add(operation.from.collectionName);
          }
          break;
        case "rename_collection":
          written.add(operation.from);
          written.add(operation.to);
          break;
        case "move_scoped_multicollection_type":
          written.add(operation.collectionName);
          written.add(operation.into.collection);
          break;
        default:
          return undefined;
      }
    }
    return written;
  }

  /**
   * Disables the validators of the declared collections the operations
   * write into (all of them when the operations cannot be read), so the old
   * validators cannot reject documents being moved to the new shape.
   */
  async function disableAllValidators(
    schemas: SchemasDefinition,
    direction: "up" | "down",
    operations: MigrationRule[],
  ): Promise<void> {
    declared = [
      ...Object.keys(schemas.collections ?? {}),
      ...Object.keys(schemas.multiCollections ?? {}),
      ...Object.keys(schemas.scopedMultiCollections ?? {}),
    ];
    for (const modelType of Object.keys(schemas.multiModels ?? {})) {
      declared.push(...(await instancesOfModel(modelType)));
    }
    // Switching off and back on a collection nothing writes into was most of
    // a migration's apply time: two collMods per collection per migration.
    const written = await collectionsWrittenBy(operations);
    const names = written
      ? declared.filter((name) => written.has(name))
      : declared;
    const known = new Set(declared);
    undeclared = await enforcedAmong(
      [...(written ?? [])].filter((name) => !known.has(name)),
    );

    if (names.length === 0 && undeclared.size === 0) return;

    // Recorded BEFORE anything is switched off: if the process dies between
    // here and the restore, the next command finds the record and repairs
    // (see validator-guard.ts). Only a full restore clears it. A rename takes
    // the level along, so the name it gives is recorded too.
    recorded = [
      ...names,
      ...undeclared.keys(),
      ...operations.flatMap((operation) =>
        undeclared.size > 0 && operation.type === "rename_collection"
          ? [operation.from, operation.to]
          : [],
      ),
    ];
    await recordValidatorSuspension(db, {
      migrationId: migration.id,
      direction,
      collections: [...new Set(recorded)],
    });

    await forEachBounded(names, (name) => disableValidator(name));
    await suspendLevels(undeclared);
  }

  async function suspendLevels(
    levels: ReadonlyMap<string, ValidationLevel>,
  ): Promise<void> {
    await forEachBounded([...levels.keys()], (name) =>
      setValidationLevel(name, "off"),
    );
  }

  async function restoreLevels(
    levels: ReadonlyMap<string, ValidationLevel>,
  ): Promise<void> {
    for (const [name, level] of levels) {
      if (await collectionExists(name)) await setValidationLevel(name, level);
    }
  }

  async function setValidationLevel(
    collectionName: string,
    validationLevel: ValidationLevel | "off",
  ): Promise<void> {
    await db.command({ collMod: collectionName, validationLevel });
  }

  /** Those of `names` that exist and refuse invalid documents today, with the
   *  level they do it at. */
  async function enforcedAmong(
    names: readonly string[],
  ): Promise<Map<string, ValidationLevel>> {
    if (names.length === 0) return new Map();
    const infos = await db
      .listCollections(
        { name: { $in: [...names] }, type: "collection" },
        { readPreference: PRIMARY },
      )
      .toArray();
    return new Map(
      infos.flatMap((info): [string, ValidationLevel][] => {
        const stored = (info as { options?: Record<string, unknown> }).options;
        const level = stored?.validationLevel;
        if (stored?.validator === undefined || level === "off") return [];
        return [[info.name, level === "moderate" ? "moderate" : "strict"]];
      }),
    );
  }

  function followRename(from: string, to: string): void {
    const level = undeclared.get(from);
    undeclared.delete(from);
    undeclared.delete(to);
    if (level !== undefined) undeclared.set(to, level);
  }

  /**
   * Creating a collection, or marking it as an instance, sets its final
   * validator. When a later operation of the same migration transforms it, the
   * documents written until then have the shape before that transform, which
   * the validator would refuse: it goes off until the end of the migration.
   */
  async function suspendIfTransformedLater(
    done: MigrationRule,
    remaining: readonly MigrationRule[],
    direction: "up" | "down",
  ): Promise<void> {
    if (
      done.type !== "create_collection" &&
      done.type !== "create_multicollection" &&
      done.type !== "create_scoped_multicollection" &&
      done.type !== "create_multimodel_instance" &&
      done.type !== "mark_as_multimodel"
    ) {
      return;
    }
    const { collectionName } = done;
    const modelType = "modelType" in done ? done.modelType : undefined;
    const transformed = remaining.some((operation) => {
      switch (operation.type) {
        case "transform_collection":
        case "transform_multicollection_type":
        case "transform_scoped_multicollection_type":
        case "transform_multimodel_instance_type":
          return operation.collectionName === collectionName;
        case "transform_multimodel_instances_type":
          return operation.modelType === modelType;
        default:
          return false;
      }
    });
    if (!transformed) return;
    await recordValidatorSuspension(db, {
      migrationId: migration.id,
      direction,
      collections: [collectionName],
    });
    declared.push(collectionName);
    await disableValidator(collectionName);
  }

  /**
   * Helper to transform documents in batches.
   *
   * Pagination is keyed on `_id` (sorted ascending, `_id > lastSeen`) rather
   * than `skip`/`limit`. `skip` is unsafe on a dataset being mutated in place:
   * documents shifting position can be skipped or processed twice. Because the
   * transform uses `replaceOne` (the `_id` never changes), the `_id` cursor
   * advances monotonically and each document is processed exactly once.
   */
  async function deleteDocuments(
    collectionName: string,
    filter: Record<string, unknown>,
    operationType: MigrationRule["type"],
  ): Promise<number> {
    const reporter = makeReporter(
      operationType,
      collectionName,
      await countForProgress(collectionName, filter),
    );
    const result = await primaryCollection(db, collectionName).deleteMany(
      filter as Record<string, unknown>,
    );
    reporter.add(result.deletedCount);
    reporter.done();
    return result.deletedCount;
  }

  async function dedupeDocuments(
    collectionName: string,
    plan: {
      clauses: Record<string, unknown>[];
      by: readonly string[];
      keep: "first" | "last";
      groupOnScope: boolean;
      operationType: MigrationRule["type"];
    },
  ): Promise<number> {
    const presence = plan.by.map((path) => ({ [path]: { $exists: true } }));
    const groupKey: Record<string, string> = {};
    if (plan.groupOnScope) groupKey.scope = "$_scope";
    plan.by.forEach((path, position) => {
      groupKey[`k${position}`] = `$${path}`;
    });

    const groups = await primaryCollection(db, collectionName)
      .aggregate<{ ids: unknown[] }>([
        { $match: { $and: [...plan.clauses, ...presence] } },
        { $sort: { _id: 1 } },
        { $group: { _id: groupKey, ids: { $push: "$_id" }, n: { $sum: 1 } } },
        { $match: { n: { $gt: 1 } } },
      ])
      .toArray();

    const doomed: unknown[] = [];
    for (const group of groups) {
      doomed.push(
        ...(plan.keep === "first"
          ? group.ids.slice(1)
          : group.ids.slice(0, -1)),
      );
    }

    const reporter = makeReporter(
      plan.operationType,
      collectionName,
      doomed.length,
    );
    const BATCH = 500;
    for (let start = 0; start < doomed.length; start += BATCH) {
      const filter: Record<string, unknown> = {
        _id: { $in: doomed.slice(start, start + BATCH) },
      };
      const result = await primaryCollection(db, collectionName).deleteMany(
        filter,
      );
      reporter.add(result.deletedCount);
    }
    reporter.done();
    return doomed.length;
  }

  /** The documents of the sibling types a scoped transform reads, for every
   *  scope the transform's filter reaches. A vocabulary read this way is one
   *  document per scope; the cap refuses a type that is not one. */
  async function loadSiblings(
    collectionName: string,
    filter: Record<string, unknown>,
    reads: readonly string[] | undefined,
  ): Promise<SiblingsByScope> {
    const out = new Map<
      string,
      Record<string, readonly Record<string, unknown>[]>
    >();
    if (!reads || reads.length === 0) return out;
    const collection = primaryCollection(db, collectionName);
    const scopes = (await collection.distinct("_scope", filter)) as unknown[];
    for (const scope of scopes) {
      if (typeof scope !== "string") continue;
      const byType: Record<string, readonly Record<string, unknown>[]> = {};
      for (const type of reads) {
        const docs = await collection
          .find({ _scope: scope, _type: type })
          .limit(SIBLING_READ_CAP + 1)
          .toArray();
        if (docs.length > SIBLING_READ_CAP) {
          throw siblingReadOverCap(type, scope);
        }
        byType[type] = docs as Record<string, unknown>[];
      }
      out.set(scope, byType);
    }
    return out;
  }

  /**
   * Empties `source` of what `filter` matches, each document only while it
   * still holds what was copied from it. A document changed or written since
   * the copy goes through `copy` again first; one that stopped matching stays.
   * `copy` returns the keys of the documents it did not take: they stay too.
   * Resolves to whether nothing was left.
   */
  async function drainSource(
    source: Collection<Document>,
    filter: Record<string, unknown>,
    copied: ReadonlyMap<string, string>,
    copy: (snapshots: readonly Snapshot[]) => Promise<ReadonlySet<string>>,
    refused: ReadonlySet<string>,
  ): Promise<boolean> {
    const kept = new Set(refused);
    const take = async (snapshots: readonly Snapshot[]) => {
      const news = snapshots.filter(
        (snapshot) => copied.get(snapshot.key) !== digestOf(snapshot),
      );
      if (news.length > 0) {
        for (const key of await copy(news)) kept.add(key);
      }
      return await writes.remove(
        source,
        snapshots.filter(({ key }) => !kept.has(key)),
      );
    };
    for (let pass = 1; pass <= MOVE_MAX_PASSES; pass++) {
      let taken = 0;
      let lastId: unknown;
      while (true) {
        const page = await writes.read(
          source,
          lastId === undefined ? filter : { $and: [filter, idAfter(lastId)] },
          opts.batchSize,
        );
        if (page.length === 0) break;
        lastId = page[page.length - 1].id;
        const candidates = page.filter(({ key }) => !kept.has(key));
        taken += candidates.length;
        const changed = await take(candidates);
        await writes.settle(source, filter, changed, (fresh) => take([fresh]));
      }
      if (taken === 0) return kept.size === 0;
    }
    log.warn(
      `${source.collectionName} kept receiving documents while it was being consumed: the last ones stay there.`,
    );
    return false;
  }

  async function transformDocuments(
    collectionName: string,
    filter: Record<string, unknown>,
    transformer: DocumentTransformer,
    operationType?: MigrationRule["type"],
    lookups?: readonly TransformLookup[],
  ): Promise<void> {
    const collection = primaryCollection(db, collectionName);
    const fetchLookup = async (
      name: string,
      field: string,
      keys: readonly (string | number)[],
    ) =>
      (await primaryCollection(db, name)
        .find({ [field]: { $in: [...keys] } } as Record<string, unknown>)
        .sort({ _id: 1 })
        .toArray()) as Record<string, unknown>[];
    const reporter = operationType
      ? makeReporter(
          operationType,
          collectionName,
          await countForProgress(collectionName, filter),
        )
      : undefined;
    const transformAll = async (
      snapshots: readonly Snapshot[],
    ): Promise<Replacement[]> => {
      const looked = await resolveLookups(
        snapshots.map(({ document }) => document),
        lookups,
        fetchLookup,
      );
      const replacements: Replacement[] = [];
      let since = performance.now();
      for (const [i, snapshot] of snapshots.entries()) {
        if (performance.now() - since > YIELD_AFTER_MS) {
          await setImmediate();
          await keepMigrationLock(db);
          since = performance.now();
        }
        // Read before `up` or `down` runs: a transform may edit the document
        // it is given, its `_id` included.
        const id = String(snapshot.document._id);
        try {
          const { found, error } = looked[i];
          if (error) throw error;
          const document = transformer(snapshot.document, found);
          replacements.push({ snapshot, document });
        } catch (error) {
          if (opts.strictValidation) {
            throw new Error(
              `Transform failed for document ${id}: ${
                error instanceof Error ? error.message : String(error)
              }`,
            );
          }
          log.warn(`Skipping document ${id} due to transform error:`, error);
        }
      }
      return replacements;
    };
    let lastId: unknown;
    while (true) {
      const page = await writes.read(
        collection,
        lastId === undefined ? filter : { $and: [filter, idAfter(lastId)] },
        opts.batchSize,
      );
      if (page.length === 0) break;
      const changed = await writes.replace(
        collection,
        await transformAll(page),
      );
      await writes.settle(collection, filter, changed, async (fresh) =>
        writes.replace(collection, await transformAll([fresh])),
      );
      reporter?.add(page.length);
      lastId = page[page.length - 1].id;
    }
    reporter?.done();
  }

  const migrations: {
    [K in MigrationRule["type"]]: {
      apply: (operation: Extract<MigrationRule, { type: K }>) => Promise<void>;
      reverse: (
        operation: Extract<MigrationRule, { type: K }>,
      ) => Promise<void>;
    };
  } = {
    create_collection: {
      apply: async (operation) => {
        const collExist = await collectionExists(operation.collectionName);

        const collOptions: Record<string, unknown> = {};
        if (operation.schema) {
          const wrappedSchema = v.object(fieldsOf(operation.schema));
          collOptions.validator = toMongoValidator(wrappedSchema);
        }

        if (collExist) {
          if (opts.strictValidation) {
            // throw new Error(`Collection ${operation.collectionName} already exists`);
            log.warn(
              `Collection ${operation.collectionName} already exists, skipping creation.`,
            );
          }

          // If collection exists, still apply indexes && update validator if schema provided
          if (operation.schema) {
            const collection = primaryCollection(db, operation.collectionName);
            const collectionSchema = v.object(fieldsOf(operation.schema));
            await applyCollectionIndexes(collection, collectionSchema, {
              composites: indexesOf(operation.schema),
            });

            await db.command({
              collMod: operation.collectionName,
              validator: collOptions.validator || {},
              validationLevel: "strict",
            });
          }
        } else {
          await db.createCollection(operation.collectionName, collOptions);
        }

        if (operation.schema) {
          const collection = primaryCollection(db, operation.collectionName);
          const collectionSchema = v.object(fieldsOf(operation.schema));
          await applyCollectionIndexes(collection, collectionSchema, {
            composites: indexesOf(operation.schema),
          });
        }
      },
      reverse: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        await primaryCollection(db, operation.collectionName).drop();
      },
    },

    rename_collection: {
      apply: async (operation) => {
        if (!(await collectionExists(operation.from))) {
          if (opts.strictValidation) {
            throw new Error(
              `Cannot rename: collection ${operation.from} does not exist${await renamedAlready(operation.from, operation.to)}`,
            );
          }
          return;
        }
        await db.renameCollection(operation.from, operation.to, {
          dropTarget: operation.dropTarget ?? false,
        });
      },
      reverse: async (operation) => {
        if (!(await collectionExists(operation.to))) {
          if (opts.strictValidation) {
            throw new Error(
              `Cannot rename back: collection ${operation.to} does not exist${await renamedAlready(operation.to, operation.from)}`,
            );
          }
          return;
        }
        await db.renameCollection(operation.to, operation.from);
      },
    },

    create_multicollection: {
      apply: async (operation) => {
        const collExist = await collectionExists(operation.collectionName);

        // Create union validator for all types (including metadata schemas)
        const typeSchemas = Object.entries(operation.schema).map(
          ([typeName, typeSchema]) =>
            v.object({
              _type: v.literal(typeName),
              ...fieldsOf(typeSchema),
            }),
        );

        // Include metadata schemas so _information and _migrations documents can be inserted
        const allSchemas = [...typeSchemas, ...createMetadataSchemas()];

        const unionSchema =
          allSchemas.length > 0
            ? v.union(allSchemas as any)
            : v.object({ _type: v.string() });

        const validator = toMongoValidator(unionSchema);

        if (collExist) {
          if (opts.strictValidation) {
            log.warn(
              `Multi-collection ${operation.collectionName} already exists, skipping creation.`,
            );
          }

          // If collection exists, still apply indexes && update validator
          await db.command({
            collMod: operation.collectionName,
            validator,
            validationLevel: "strict",
          });
        } else {
          const collOptions = { validator };
          await db.createCollection(operation.collectionName, collOptions);
        }

        // Apply indexes using shared applier
        const collection = primaryCollection(db, operation.collectionName);
        const schemasPerType = Object.entries(operation.schema).reduce(
          (acc, [typeName, typeSchema]) => {
            acc[typeName] = v.object(fieldsOf(typeSchema));
            return acc;
          },
          {} as Record<
            string,
            v.ObjectSchema<
              Record<
                string,
                v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
              >,
              undefined
            >
          >,
        );
        await applyMultiCollectionIndexes(collection, schemasPerType, {
          composites: normalizeTypes(operation.schema).indexes,
        });
      },
      reverse: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        await primaryCollection(db, operation.collectionName).drop();
      },
    },

    create_multimodel_instance: {
      apply: async (operation) => {
        const collExist = await collectionExists(operation.collectionName);
        // Whether this is a *registered* instance (has the `_information`
        // bookkeeping doc), not merely whether a collection of that name
        // exists. A plain collection colliding with the instance name — or a
        // crash between createCollection and the metadata insert on a
        // non-transactional run — leaves collExist=true but registered=false.
        const registered = collExist
          ? await multiCollectionInstanceExists(db, operation.collectionName)
          : false;

        // Create union validator for all types + metadata schemas
        const typeSchemas = Object.entries(operation.schema).map(
          ([typeName, typeSchema]) =>
            v.object({
              _type: v.literal(typeName),
              ...fieldsOf(typeSchema),
            }),
        );

        const allSchemas = [...typeSchemas, ...createMetadataSchemas()];
        const unionSchema =
          allSchemas.length > 0
            ? v.union(allSchemas as any)
            : v.object({ _type: v.string() });

        const validator = toMongoValidator(unionSchema);

        if (collExist) {
          if (opts.strictValidation && registered) {
            log.warn(
              `Multi-model instance ${operation.collectionName} already exists, skipping creation.`,
            );
          }

          // If collection exists, still apply indexes && update validator
          await db.command({
            collMod: operation.collectionName,
            validator,
            validationLevel: "strict",
          });
        } else {
          const collOptions = { validator };
          await db.createCollection(operation.collectionName, collOptions);
        }

        // Ensure the bookkeeping metadata exists whenever the instance is not
        // yet registered — including the case where the collection pre-existed
        // without metadata. The old behaviour gated this solely on
        // collection-name existence, so a name collision (or a partial prior
        // run) silently left the instance untracked: no `_information` doc,
        // per-instance migration history never recorded, invisible to
        // multiCollectionInstanceExists — yet the migration still reported
        // success.
        if (!registered) {
          await createMultiCollectionInfo(
            db,
            operation.collectionName,
            operation.modelType,
            opts.currentMigrationId,
          );

          // Mark this migration as already recorded for this instance
          // createMultiCollectionInfo already added it to the appliedMigrations array
          if (opts.currentMigrationId) {
            const recordKey = `${operation.collectionName}:${opts.currentMigrationId}:applied`;
            recordedInstances.add(recordKey);
          }
        }

        // Apply indexes using shared applier
        const multiCollection = primaryCollection(db, operation.collectionName);
        const schemasPerType = Object.entries(operation.schema).reduce(
          (acc, [typeName, typeSchema]) => {
            acc[typeName] = v.object(fieldsOf(typeSchema));
            return acc;
          },
          {} as Record<
            string,
            v.ObjectSchema<
              Record<
                string,
                v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
              >,
              undefined
            >
          >,
        );
        await applyMultiCollectionIndexes(multiCollection, schemasPerType, {
          composites: normalizeTypes(operation.schema).indexes,
        });
      },
      reverse: async (operation) => {
        if (
          opts.strictValidation &&
          !(await multiCollectionInstanceExists(db, operation.collectionName))
        ) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        await primaryCollection(db, operation.collectionName).drop();
      },
    },

    mark_as_multimodel: {
      apply: async (operation) => {
        const collection = primaryCollection(db, operation.collectionName);

        if (!(await collectionExists(operation.collectionName))) {
          log.warn(
            `Collection ${operation.collectionName} does not exist, creating it first.`,
          );
          await db.createCollection(operation.collectionName);
        }

        const existing = await collection.findOne({
          _type: MULTI_COLLECTION_INFO_TYPE,
        });
        if (existing) {
          throw new Error(
            `Collection ${operation.collectionName} is already marked as multi-model`,
          );
        }

        // Get the schema for this model type from the migration schemas
        const modelSchema =
          migration.schemas.multiModels?.[operation.modelType];
        if (!modelSchema) {
          throw new Error(
            `Model type ${operation.modelType} not found in migration schemas`,
          );
        }

        // Update validator to include metadata schemas BEFORE inserting _information document
        const typeSchemas = Object.entries(modelSchema).map(
          ([typeName, typeSchema]) =>
            v.object({
              _type: v.literal(typeName),
              ...fieldsOf(typeSchema),
            }),
        );

        const allSchemas = [...typeSchemas, ...createMetadataSchemas()];
        const unionSchema =
          allSchemas.length > 0
            ? v.union(allSchemas as any)
            : v.object({ _type: v.string() });

        const validator = toMongoValidator(unionSchema);
        await db.command({
          collMod: operation.collectionName,
          validator,
          validationLevel: "strict",
        });

        await createMultiCollectionInfo(
          db,
          operation.collectionName,
          operation.modelType,
          opts.currentMigrationId,
        );

        // Mark this migration as already recorded for this instance
        // createMultiCollectionInfo already added it to the appliedMigrations array
        if (opts.currentMigrationId) {
          const recordKey = `${operation.collectionName}:${opts.currentMigrationId}:applied`;
          recordedInstances.add(recordKey);
        }

        // Apply indexes using shared applier (critical for multi-model tracking)
        const modelCollection = primaryCollection(db, operation.collectionName);
        const schemasPerType = Object.entries(modelSchema).reduce(
          (acc, [typeName, typeSchema]) => {
            acc[typeName] = v.object(fieldsOf(typeSchema));
            return acc;
          },
          {} as Record<
            string,
            v.ObjectSchema<
              Record<
                string,
                v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>
              >,
              undefined
            >
          >,
        );
        await applyMultiCollectionIndexes(modelCollection, schemasPerType, {
          composites: normalizeTypes(modelSchema).indexes,
        });
      },
      reverse: async (operation) => {
        const collection = primaryCollection(db, operation.collectionName);
        await collection.deleteMany({
          _type: {
            $in: [MULTI_COLLECTION_INFO_TYPE, MULTI_COLLECTION_MIGRATIONS_TYPE],
          },
        });

        // Restore validator WITHOUT metadata schemas (back to plain multi-collection)
        // Get schema from the model type definition in current migration
        const modelSchema =
          migration.schemas.multiModels?.[operation.modelType];

        if (modelSchema) {
          const typeSchemas = Object.entries(modelSchema).map(
            ([typeName, typeSchema]) =>
              v.object({
                _type: v.literal(typeName),
                ...fieldsOf(typeSchema),
              }),
          );

          // NO metadata schemas - just type schemas
          const unionSchema =
            typeSchemas.length > 0
              ? v.union(typeSchemas as any)
              : v.object({ _type: v.string() });

          const validator = toMongoValidator(unionSchema);
          await db.command({
            collMod: operation.collectionName,
            validator,
            validationLevel: "strict",
          });
        }
      },
    },

    seed_collection: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }

        const collection = primaryCollection(db, operation.collectionName);
        const sig = operation.collectionName;
        const documents = operation.documents.map((doc: unknown, i) => {
          const typedDoc = doc as Record<string, unknown>;
          // Resolve the deterministic _id BEFORE validation so schemas with a
          // required _id (e.g. a bare refId without a default) still validate.
          const _id = resolveSeedDocId(
            typedDoc,
            operation.schema._id,
            "",
            migration.id,
            sig,
            i,
          );
          const value = v.safeParse(v.object(operation.schema), {
            ...typedDoc,
            _id,
          });
          if (!value.success) {
            throw new Error(
              `Document validation failed: ${JSON.stringify(value.issues)}`,
            );
          }
          return { ...(value.output as Record<string, unknown>), _id };
        });

        await insertSeedBatches(
          collection,
          documents,
          operation.type,
          operation.collectionName,
        );
      },
      reverse: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }

        const collection = primaryCollection(db, operation.collectionName);
        const sig = operation.collectionName;
        const documentIds = operation.documents.map((doc: unknown, i) =>
          resolveSeedDocId(
            doc as Record<string, unknown>,
            operation.schema._id,
            "",
            migration.id,
            sig,
            i,
          ),
        );
        if (documentIds.length > 0) {
          await collection.deleteMany({ _id: { $in: documentIds } } as Record<
            string,
            unknown
          >);
        }
      },
    },

    seed_multicollection_type: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }

        const collection = primaryCollection(db, operation.collectionName);
        const sig = `${operation.collectionName}:${operation.documentType}`;
        const documents = operation.documents.map((doc: unknown, i) => {
          const typedDoc = doc as Record<string, unknown>;
          const _id = resolveSeedDocId(
            typedDoc,
            operation.schema._id,
            operation.documentType,
            migration.id,
            sig,
            i,
          );
          const value = v.safeParse(
            v.object({
              _type: v.literal(operation.documentType),
              ...operation.schema,
            }),
            {
              ...typedDoc,
              _id,
              _type: operation.documentType,
            },
          );
          if (!value.success) {
            throw new Error(
              `Document validation failed: ${JSON.stringify(value.issues)}`,
            );
          }
          return { ...(value.output as Record<string, unknown>), _id };
        });

        await insertSeedBatches(
          collection,
          documents,
          operation.type,
          operation.collectionName,
        );
      },
      reverse: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }

        const collection = primaryCollection(db, operation.collectionName);
        const sig = `${operation.collectionName}:${operation.documentType}`;
        const documentIds = operation.documents.map((doc: unknown, i) =>
          resolveSeedDocId(
            doc as Record<string, unknown>,
            operation.schema._id,
            operation.documentType,
            migration.id,
            sig,
            i,
          ),
        );
        if (documentIds.length > 0) {
          await collection.deleteMany({ _id: { $in: documentIds } } as Record<
            string,
            unknown
          >);
        }
      },
    },

    seed_multimodel_instance_type: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await multiCollectionInstanceExists(db, operation.collectionName))
        ) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }

        const collection = primaryCollection(db, operation.collectionName);
        const sig = `${operation.collectionName}:${operation.modelType}:${operation.documentType}`;
        const documents = operation.documents.map((doc: unknown, i) => {
          const typedDoc = doc as Record<string, unknown>;
          const _id = resolveSeedDocId(
            typedDoc,
            operation.schema._id,
            operation.documentType,
            migration.id,
            sig,
            i,
          );
          const value = v.safeParse(
            v.object({
              _type: v.literal(operation.documentType),
              ...operation.schema,
            }),
            {
              ...typedDoc,
              _id,
              _type: operation.documentType,
            },
          );
          if (!value.success) {
            throw new Error(
              `Document validation failed: ${JSON.stringify(value.issues)}`,
            );
          }
          return { ...(value.output as Record<string, unknown>), _id };
        });

        await insertSeedBatches(
          collection,
          documents,
          operation.type,
          operation.collectionName,
        );
      },
      reverse: async (operation) => {
        if (
          opts.strictValidation &&
          !(await multiCollectionInstanceExists(db, operation.collectionName))
        ) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }

        const collection = primaryCollection(db, operation.collectionName);
        const sig = `${operation.collectionName}:${operation.modelType}:${operation.documentType}`;
        const documentIds = operation.documents.map((doc: unknown, i) =>
          resolveSeedDocId(
            doc as Record<string, unknown>,
            operation.schema._id,
            operation.documentType,
            migration.id,
            sig,
            i,
          ),
        );
        if (documentIds.length > 0) {
          await collection.deleteMany({ _id: { $in: documentIds } } as Record<
            string,
            unknown
          >);
        }
      },
    },

    seed_multimodel_instances_type: {
      apply: async (operation) => {
        const instances = await instancesToMigrate(operation.modelType);

        if (instances.length === 0) {
          log.warn(`No instances found for model type ${operation.modelType}`);
          return;
        }

        for (const collectionName of instances) {
          // Check if this instance should receive this migration. Uses the
          // chain-based comparison (walks `migration.parent` chain) — safe
          // even when migration IDs from different generators coexist
          // (legacy padded vs. timestamp+ULID).
          const shouldReceive = await shouldInstanceReceiveMigrationFromChain(
            db,
            collectionName,
            migration,
          );
          if (!shouldReceive) {
            log.info(
              `Skipping instance ${collectionName} - already has this migration`,
            );
            continue;
          }

          const collection = primaryCollection(db, collectionName);
          const sig = `${operation.modelType}:${operation.documentType}`;
          const documents = operation.documents.map((doc: unknown, i) => {
            const typedDoc = doc as Record<string, unknown>;
            return {
              ...typedDoc,
              _id: resolveSeedDocId(
                typedDoc,
                operation.schema._id,
                operation.documentType,
                migration.id,
                sig,
                i,
              ),
              _type: operation.documentType,
            };
          });

          await insertSeedBatches(
            collection,
            documents,
            operation.type,
            collectionName,
          );

          // Record migration for this instance (only once per migration, even if multiple seed operations)
          if (opts.currentMigrationId) {
            const recordKey = `${collectionName}:${opts.currentMigrationId}`;
            if (!recordedInstances.has(recordKey)) {
              await recordMultiCollectionMigration(
                db,
                collectionName,
                opts.currentMigrationId,
              );
              recordedInstances.add(recordKey);
            }
          }
        }
      },
      reverse: async (operation) => {
        const instances = await instancesToMigrate(operation.modelType);

        const sig = `${operation.modelType}:${operation.documentType}`;
        for (const collectionName of instances) {
          const collection = primaryCollection(db, collectionName);
          const documentIds = operation.documents.map((doc: unknown, i) =>
            resolveSeedDocId(
              doc as Record<string, unknown>,
              operation.schema._id,
              operation.documentType,
              migration.id,
              sig,
              i,
            ),
          );
          if (documentIds.length > 0) {
            await collection.deleteMany({ _id: { $in: documentIds } } as Record<
              string,
              unknown
            >);
          }

          // Record rollback for this instance (only once per migration, even if multiple seed operations)
          if (opts.currentMigrationId) {
            const recordKey = `${collectionName}:${opts.currentMigrationId}:reverted`;
            if (!recordedInstances.has(recordKey)) {
              await recordMultiCollectionMigration(
                db,
                collectionName,
                opts.currentMigrationId,
                "reverted",
              );
              recordedInstances.add(recordKey);
            }
          }
        }
      },
    },

    transform_collection: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        await transformDocuments(
          operation.collectionName,
          {},
          (doc: Record<string, unknown>) => operation.up(doc, context),
          operation.type,
        );
      },
      reverse: async (operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        await transformDocuments(
          operation.collectionName,
          {},
          (doc: Record<string, unknown>) => operation.down(doc, context),
        );
      },
    },

    transform_multicollection_type: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        await transformDocuments(
          operation.collectionName,
          { _type: operation.documentType } as Record<string, unknown>,
          (doc: Record<string, unknown>) => operation.up(doc, context),
          operation.type,
        );
      },
      reverse: async (operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        await transformDocuments(
          operation.collectionName,
          { _type: operation.documentType } as Record<string, unknown>,
          (doc: Record<string, unknown>) => operation.down(doc, context),
        );
      },
    },

    transform_multimodel_instance_type: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await multiCollectionInstanceExists(db, operation.collectionName))
        ) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        await transformDocuments(
          operation.collectionName,
          { _type: operation.documentType } as Record<string, unknown>,
          (doc: Record<string, unknown>) => operation.up(doc, context),
          operation.type,
        );
      },
      reverse: async (operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        if (
          opts.strictValidation &&
          !(await multiCollectionInstanceExists(db, operation.collectionName))
        ) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        await transformDocuments(
          operation.collectionName,
          { _type: operation.documentType } as Record<string, unknown>,
          (doc: Record<string, unknown>) => operation.down(doc, context),
        );
      },
    },

    transform_multimodel_instances_type: {
      apply: async (operation) => {
        const instances = await instancesToMigrate(operation.modelType);

        if (instances.length === 0) {
          log.warn(`No instances found for model type ${operation.modelType}`);
          return;
        }

        for (const collectionName of instances) {
          // Check if this instance should receive this migration. Uses the
          // chain-based comparison (walks `migration.parent` chain) — safe
          // even when migration IDs from different generators coexist
          // (legacy padded vs. timestamp+ULID).
          const shouldReceive = await shouldInstanceReceiveMigrationFromChain(
            db,
            collectionName,
            migration,
          );
          if (!shouldReceive) {
            log.info(
              `Skipping instance ${collectionName} - already has this migration`,
            );
            continue;
          }

          await transformDocuments(
            collectionName,
            { _type: operation.documentType } as Record<string, unknown>,
            (doc: Record<string, unknown>) => operation.up(doc, context),
            operation.type,
          );

          // Record migration for this instance (only once per migration, even if multiple operations)
          if (opts.currentMigrationId) {
            const recordKey = `${collectionName}:${opts.currentMigrationId}`;
            if (!recordedInstances.has(recordKey)) {
              await recordMultiCollectionMigration(
                db,
                collectionName,
                opts.currentMigrationId,
              );
              recordedInstances.add(recordKey);
            }
          }
        }
      },
      reverse: async (operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }

        const instances = await instancesToMigrate(operation.modelType);

        for (const collectionName of instances) {
          await transformDocuments(
            collectionName,
            { _type: operation.documentType } as Record<string, unknown>,
            (doc: Record<string, unknown>) => operation.down(doc, context),
          );

          // Record rollback for this instance (only once per migration, even if multiple operations)
          if (opts.currentMigrationId) {
            const recordKey = `${collectionName}:${opts.currentMigrationId}:reverted`;
            if (!recordedInstances.has(recordKey)) {
              await recordMultiCollectionMigration(
                db,
                collectionName,
                opts.currentMigrationId,
                "reverted",
              );
              recordedInstances.add(recordKey);
            }
          }
        }
      },
    },

    flow: {
      apply: async (operation) => {
        const prefix = extractIdPrefix(operation.targetIdSchema, "");
        const source = primaryCollection(db, operation.from.collection);
        const target = primaryCollection(db, operation.into.collection);
        const baseFilter = (operation.from.where ?? {}) as Record<
          string,
          unknown
        >;
        const consumes = operation.sourceDisposition === "consume";
        const reporter = makeReporter(
          operation.type,
          operation.into.collection,
          await countForProgress(operation.from.collection, baseFilter),
        );
        await ensureCollection(operation.into.collection);

        const copy = async (snapshots: readonly Snapshot[]) => {
          const mapped = snapshots.map(({ document: doc }) => {
            const out = operation.map({ ...doc }) as Record<string, unknown>;
            out._id = flowTargetId(
              flowDocumentPrefix(operation.targetIsTyped, prefix, out),
              migration.id,
              operation.from.collection,
              String(doc._id),
            );
            return out;
          });
          // Idempotent copy: the target `_id` is DETERMINISTIC (flowTargetId),
          // so upsert-by-`_id` re-runs cleanly. A plain insertMany would throw
          // E11000 on a retry after a crash left some pages already written.
          await target.bulkWrite(
            mapped.map((doc) => ({
              replaceOne: {
                filter: { _id: doc._id } as Record<string, unknown>,
                replacement: doc,
                upsert: true,
              },
            })),
          );
          return NOTHING_REFUSED;
        };

        // Batch by _id cursor (stable on a mutating set; see transformDocuments).
        const copied = new Map<string, string>();
        let lastId: unknown;
        while (true) {
          const page = await writes.read(
            source,
            lastId === undefined
              ? baseFilter
              : { $and: [baseFilter, idAfter(lastId)] },
            opts.batchSize,
          );
          if (page.length === 0) break;
          await copy(page);
          reporter.add(page.length);
          if (consumes) {
            for (const read of page) copied.set(read.key, digestOf(read));
          }
          lastId = page[page.length - 1].id;
        }
        reporter.done();

        if (consumes) {
          await drainSource(source, baseFilter, copied, copy, NOTHING_REFUSED);
        }
      },
      reverse: async (operation) => {
        if (operation.irreversible) {
          throw new Error(
            "Flow with source: 'consume' (move) is irreversible — cannot roll back",
          );
        }
        const prefix = extractIdPrefix(operation.targetIdSchema, "");
        const source = primaryCollection(db, operation.from.collection);
        const target = primaryCollection(db, operation.into.collection);
        const baseFilter = (operation.from.where ?? {}) as Record<
          string,
          unknown
        >;

        // Copy reverse: recompute target ids from the still-present source and
        // delete those copies, batched by _id cursor.
        let lastId: unknown = undefined;
        while (true) {
          const pageFilter =
            lastId === undefined
              ? baseFilter
              : { $and: [baseFilter, idAfter(lastId)] };
          const docs = await source
            .find(pageFilter as Record<string, unknown>)
            .sort({ _id: 1 })
            .limit(opts.batchSize)
            .toArray();
          if (docs.length === 0) break;

          const ids = docs.map((doc) => {
            const out = operation.map({ ...doc }) as Record<string, unknown>;
            return flowTargetId(
              flowDocumentPrefix(operation.targetIsTyped, prefix, out),
              migration.id,
              operation.from.collection,
              String(doc._id),
            );
          });
          await target.deleteMany({ _id: { $in: ids } } as Record<
            string,
            unknown
          >);
          lastId = docs[docs.length - 1]._id;
        }
      },
    },
    flow_to_scope: {
      /**
       * Route documents from a source into a scoped multi-collection.
       *
       * Conflict handling (`onConflict`) is keyed on the target `_id` — the
       * primary key of the single physical scoped collection, so an `_id`
       * match already implies a `(scope, type, _id)` conflict.
       *
       * `source: "consume"` deletes the source only for documents that
       * ACTUALLY landed in the target (inserted or merged). With
       * `onConflict: "skip"`, a skipped document never lands, so its source is
       * preserved: the whole-collection drop / `deleteMany(where)` fast path is
       * used ONLY when zero documents were skipped, otherwise the consume falls
       * back to per-`_id` deletes of the landed docs and leaves skipped source
       * docs in place.
       *
       * Writes use deterministic ids + upsert, so a retry never DUPLICATES an
       * already-flowed document. Idempotent replay is only clean under
       * `onConflict: "skip"` or `"merge"`, though: with the DEFAULT
       * `onConflict: "error"`, a retry (or a C8 catch-up re-applying a
       * `source: "keep"` flow) hits its own previously-written docs and throws a
       * conflict — fail-loud, not a silent no-op. Prefer `skip`/`merge` for
       * consolidations expected to be retried or caught up.
       */
      apply: async (operation) => {
        const target = primaryCollection(db, operation.into.collection);
        const from = operation.from;

        // Resolve the concrete source collections + the context for each.
        const sources: {
          coll: string;
          ctx: {
            sourceCollection?: string;
            instanceName?: string;
            documentType?: string;
          };
          where?: Record<string, unknown>;
        }[] = [];
        if (from.kind === "collection") {
          sources.push({
            coll: from.name,
            ctx: { sourceCollection: from.name },
            where: from.where,
          });
        } else if (from.kind === "multiModelInstances") {
          const instances = await instancesToMigrate(from.model);
          for (const inst of instances) {
            sources.push({
              coll: inst,
              ctx: { instanceName: inst },
              // Skip the multi-collection's internal bookkeeping docs
              // (`_information`/`_migrations`) — they are mongodbee plumbing,
              // not real sub-documents, and would collide on `_id` across
              // instances when flowed into one scoped collection.
              where: {
                _type: {
                  $nin: [
                    MULTI_COLLECTION_INFO_TYPE,
                    MULTI_COLLECTION_MIGRATIONS_TYPE,
                  ],
                },
              },
            });
          }
        } else {
          sources.push({
            coll: from.collectionName,
            ctx: { documentType: from.documentType },
            where: { _type: from.documentType },
          });
        }

        const reporter = makeReporter(
          operation.type,
          operation.into.collection,
          undefined,
        );
        const onConflict = operation.onConflict ?? "error";
        const consumes = operation.sourceDisposition === "consume";
        await ensureCollection(operation.into.collection);

        for (const src of sources) {
          // Never flow a collection into itself: the target is not a source
          // (guards against discovery returning the in-progress target, which
          // would re-read + re-insert and collide on `_id`).
          if (src.coll === operation.into.collection) continue;
          const sourceColl = primaryCollection(db, src.coll);
          const baseWhere = (src.where ?? {}) as Record<string, unknown>;

          // The target `_id` each source document landed on, for a `consume`.
          const landed = new Map<string, string>();

          // One bulk existence read + one bulkWrite per page.
          const copy = async (snapshots: readonly Snapshot[]) => {
            // Compute the target shape for every source doc up front.
            const computed = snapshots.map(({ key, document: doc }) => {
              const scope = operation.scope(doc, src.ctx);
              const mapped = operation.map
                ? operation.map({ ...doc }, src.ctx)
                : { ...doc };
              const toType = operation.toType
                ? operation.toType(doc, src.ctx)
                : ((mapped._type ?? doc._type) as string);
              let id = mapped._id;
              if (id === undefined || id === null) {
                // DETERMINISTIC id (not a random UUID): a retry recomputes the
                // same id, so an already-flowed doc is recognised by the
                // existence read below instead of being silently duplicated.
                id = flowScopeTargetId(
                  toType,
                  migration.id,
                  src.coll,
                  String(doc._id),
                );
              }
              const outDoc = {
                ...mapped,
                _id: id,
                _type: toType,
                _scope: scope,
              };
              return {
                id: id as string,
                key,
                scope,
                toType,
                outDoc,
              };
            });

            // One existence read for the whole page. `_id` is the primary key,
            // so a match by `_id` already means a (scope, type, id) conflict —
            // the extra `_type`/`_scope` of the old per-doc findOne were
            // redundant given `_id` uniqueness.
            const existingDocs = await target
              .find({ _id: { $in: computed.map((c) => c.id) } } as Record<
                string,
                unknown
              >)
              .toArray();
            const existingMap = new Map<string, Record<string, unknown>>(
              existingDocs.map((d) => [
                String(d._id),
                d as Record<string, unknown>,
              ]),
            );

            // Plan one write per id, collapsing duplicates WITHIN the page and
            // resolving conflicts against already-persisted docs. Track which
            // source docs land so a `consume` deletes ONLY those (skipped docs
            // must survive in the source).
            const planned = new Map<string, Record<string, unknown>>();
            const superseded: string[] = [];
            const refused = new Set<string>();
            for (const c of computed) {
              const earlier = landed.get(c.key);
              if (
                earlier !== undefined &&
                earlier !== String(c.id) &&
                onConflict !== "merge"
              ) {
                superseded.push(earlier);
              }
              // Its own earlier copy is not a conflict: it is written again.
              const base =
                earlier === String(c.id) && onConflict !== "merge"
                  ? undefined
                  : (planned.get(c.id) ?? existingMap.get(c.id));
              if (base) {
                if (onConflict === "error") {
                  throw new Error(
                    `flow_to_scope: conflict on (${c.scope}, ${c.toType}, ${c.id})`,
                  );
                }
                if (onConflict === "skip") {
                  // Incoming doc dropped — it never lands, so its source stays.
                  refused.add(c.key);
                  continue;
                }
                const merged = operation.merge
                  ? operation.merge(base, c.outDoc)
                  : { ...base, ...c.outDoc };
                planned.set(c.id, {
                  ...merged,
                  _id: c.id,
                  _type: c.toType,
                  _scope: c.scope,
                });
              } else {
                planned.set(c.id, c.outDoc);
              }
              if (consumes) landed.set(c.key, String(c.id));
            }

            // Every write is an idempotent upsert keyed on `_id` — a crashed
            // run that already wrote some of this page is retryable without an
            // E11000 on re-insert.
            const bulkOps = [...planned.values()].map((doc) => ({
              replaceOne: {
                filter: { _id: doc._id } as Record<string, unknown>,
                replacement: doc,
                upsert: true,
              },
            }));
            if (bulkOps.length > 0) {
              await target.bulkWrite(bulkOps as any);
            }
            // A document changed while it was consumed may now have another
            // target `_id`: its earlier copy must not stay beside the new one.
            if (superseded.length > 0) {
              await target.deleteMany({
                _id: { $in: superseded },
              } as Record<string, unknown>);
            }
            return refused;
          };

          // Batch by `_id` cursor. The source is consumed only AFTER the whole
          // loop, never mutated mid-iteration, so the cursor is stable.
          const copied = new Map<string, string>();
          const skipped = new Set<string>();
          let lastId: unknown;
          while (true) {
            const page = await writes.read(
              sourceColl,
              lastId === undefined
                ? baseWhere
                : { $and: [baseWhere, idAfter(lastId)] },
              opts.batchSize,
            );
            if (page.length === 0) break;
            lastId = page[page.length - 1].id;
            for (const key of await copy(page)) skipped.add(key);
            if (consumes) {
              for (const read of page) copied.set(read.key, digestOf(read));
            }
            reporter.add(page.length);
          }

          if (!consumes) continue;
          // Delete ONLY what landed: a skipped document exists nowhere else. A
          // source consumed whole goes entirely, a multi-model instance with
          // its bookkeeping documents.
          const drained = await drainSource(
            sourceColl,
            baseWhere,
            copied,
            copy,
            skipped,
          );
          const whole = src.where === undefined || src.ctx.instanceName;
          if (whole && drained) await dropToleratingMissing(src.coll);
        }
        reporter.done();
      },
      reverse: async (_operation) => {
        throw new Error("flow_to_scope is irreversible — cannot roll back");
      },
    },
    update_indexes: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        const collection = primaryCollection(db, operation.collectionName);
        const source = operation.schema as TypeInput;
        const collectionSchema = v.object(fieldsOf(source));
        await applyCollectionIndexes(collection, collectionSchema, {
          composites: indexesOf(source),
        });
      },
      reverse: (_operation) => {
        // Index updates are idempotent, no reversal needed
        return Promise.resolve();
      },
    },

    delete_multicollection_type: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const collection = primaryCollection(db, operation.collectionName);
        await collection.deleteMany({ _type: operation.documentType } as Record<
          string,
          unknown
        >);
      },
      reverse: async (_operation) => {
        // Cannot restore deleted documents - this is irreversible
        throw new Error(
          `Cannot reverse delete_multicollection_type: operation is irreversible`,
        );
      },
    },

    delete_multicollection_documents: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        await deleteDocuments(
          operation.collectionName,
          { $and: [operation.where, { _type: operation.documentType }] },
          operation.type,
        );
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse delete_multicollection_documents: operation is irreversible`,
        );
      },
    },

    delete_collection_documents: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        await deleteDocuments(
          operation.collectionName,
          operation.where,
          operation.type,
        );
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse delete_collection_documents: operation is irreversible`,
        );
      },
    },

    delete_multimodel_instance_documents: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await multiCollectionInstanceExists(db, operation.collectionName))
        ) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        await deleteDocuments(
          operation.collectionName,
          { $and: [operation.where, { _type: operation.documentType }] },
          operation.type,
        );
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse delete_multimodel_instance_documents: operation is irreversible`,
        );
      },
    },

    delete_multimodel_instances_documents: {
      apply: async (operation) => {
        const instances = await instancesToMigrate(operation.modelType);
        if (instances.length === 0) {
          log.warn(`No instances found for model type ${operation.modelType}`);
          return;
        }
        for (const collectionName of instances) {
          await deleteDocuments(
            collectionName,
            { $and: [operation.where, { _type: operation.documentType }] },
            operation.type,
          );
        }
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse delete_multimodel_instances_documents: operation is irreversible`,
        );
      },
    },

    delete_scoped_multicollection_documents: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const clauses: Record<string, unknown>[] = [
          operation.where,
          { _type: operation.documentType },
        ];
        if (operation.scopeFilter && operation.scopeFilter.length > 0) {
          clauses.push({ _scope: { $in: [...operation.scopeFilter] } });
        }
        const filter: Record<string, unknown> = { $and: clauses };
        await deleteDocuments(operation.collectionName, filter, operation.type);
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse delete_scoped_multicollection_documents: operation is irreversible`,
        );
      },
    },

    dedupe_collection_documents: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        await dedupeDocuments(operation.collectionName, {
          clauses: operation.where ? [operation.where] : [],
          by: operation.by,
          keep: operation.keep,
          groupOnScope: false,
          operationType: operation.type,
        });
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse dedupe_collection_documents: operation is irreversible`,
        );
      },
    },

    dedupe_multicollection_documents: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        await dedupeDocuments(operation.collectionName, {
          clauses: [
            ...(operation.where ? [operation.where] : []),
            { _type: operation.documentType },
          ],
          by: operation.by,
          keep: operation.keep,
          groupOnScope: false,
          operationType: operation.type,
        });
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse dedupe_multicollection_documents: operation is irreversible`,
        );
      },
    },

    dedupe_scoped_multicollection_documents: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const clauses: Record<string, unknown>[] = [
          ...(operation.where ? [operation.where] : []),
          { _type: operation.documentType },
        ];
        if (operation.scopeFilter && operation.scopeFilter.length > 0) {
          clauses.push({ _scope: { $in: [...operation.scopeFilter] } });
        }
        await dedupeDocuments(operation.collectionName, {
          clauses,
          by: operation.by,
          keep: operation.keep,
          groupOnScope: true,
          operationType: operation.type,
        });
      },
      reverse: async (_operation) => {
        throw new Error(
          `Cannot reverse dedupe_scoped_multicollection_documents: operation is irreversible`,
        );
      },
    },

    delete_multimodel_instances_type: {
      apply: async (operation) => {
        const instances = await instancesToMigrate(operation.modelType);

        if (instances.length === 0) {
          log.warn(`No instances found for model type ${operation.modelType}`);
          return;
        }

        for (const collectionName of instances) {
          const collection = primaryCollection(db, collectionName);
          await collection.deleteMany({
            _type: operation.documentType,
          } as Record<string, unknown>);
        }
      },
      reverse: async (_operation) => {
        // Cannot restore deleted documents - this is irreversible
        throw new Error(
          `Cannot reverse delete_multimodel_instances_type: operation is irreversible`,
        );
      },
    },

    delete_scoped_multicollection_type: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        // One physical collection holds every scope: dropping the type is a
        // single deleteMany across all scopes.
        const collection = primaryCollection(db, operation.collectionName);
        await collection.deleteMany({ _type: operation.documentType } as Record<
          string,
          unknown
        >);
      },
      reverse: async (_operation) => {
        // Cannot restore deleted documents - this is irreversible
        throw new Error(
          `Cannot reverse delete_scoped_multicollection_type: operation is irreversible`,
        );
      },
    },

    move_scoped_multicollection_type: {
      apply: async (operation) =>
        await moveScopedType(
          operation.type,
          operation.collectionName,
          operation.into.collection,
          operation.documentType,
        ),
      reverse: async (operation) =>
        await moveScopedType(
          operation.type,
          operation.into.collection,
          operation.collectionName,
          operation.documentType,
        ),
    },

    rename_multicollection_type: {
      apply: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const collection = primaryCollection(db, operation.collectionName);
        await collection.updateMany(
          { _type: operation.oldTypeName } as Record<string, unknown>,
          { $set: { _type: operation.newTypeName } } as Record<string, unknown>,
        );
      },
      reverse: async (operation) => {
        if (
          opts.strictValidation &&
          !(await collectionExists(operation.collectionName))
        ) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const collection = primaryCollection(db, operation.collectionName);
        await collection.updateMany(
          { _type: operation.newTypeName } as Record<string, unknown>,
          { $set: { _type: operation.oldTypeName } } as Record<string, unknown>,
        );
      },
    },

    create_scoped_multicollection: {
      apply: async (operation) => {
        // Delegates to the runtime factory so validator + scoped indexes are
        // applied identically to a runtime scopedMultiCollection() call.
        await scopedMultiCollection(db, operation.collectionName, {
          scope: operation.schema.scope,
          types: operation.schema.types as any,
          schemaManagement: "auto",
        });
      },
      reverse: async (operation) => {
        if (await collectionExists(operation.collectionName)) {
          await primaryCollection(db, operation.collectionName).drop();
        }
      },
    },

    create_timeseries_collection: {
      apply: async (operation) => {
        // Same path as a runtime timeSeriesCollection() in "auto" mode: a
        // retried migration finds the collection it created and compares it.
        await ensureTimeSeries(
          db,
          operation.collectionName,
          operation.schema.options,
        );
        await applyTimeSeriesDeclaredIndexes(
          operation.collectionName,
          operation.schema,
        );
      },
      reverse: async (operation) => {
        if (await collectionExists(operation.collectionName)) {
          await primaryCollection(db, operation.collectionName).drop();
        }
      },
    },

    update_timeseries_options: {
      apply: async (operation) => {
        await updateTimeSeriesOptions(
          operation.collectionName,
          operation.schema,
          "update_timeseries_options",
        );
      },
      reverse: async (operation) => {
        const plan = planTimeSeriesChange(
          operation.schema.options,
          operation.parentSchema.options,
        );
        if (plan.blocked.length > 0) {
          throw new Error(
            `Cannot reverse update_timeseries_options on ${operation.collectionName}: ${plan.blocked.join("; ")}`,
          );
        }
        await updateTimeSeriesOptions(
          operation.collectionName,
          operation.parentSchema,
          "reverse update_timeseries_options",
        );
      },
    },

    seed_scoped_multicollection_type: {
      apply: async (operation) => {
        const collection = primaryCollection(db, operation.collectionName);
        const sig = `${operation.collectionName}:${operation.scope}:${operation.documentType}`;
        const documents = operation.documents.map((doc: unknown, i) => {
          const typedDoc = doc as Record<string, unknown>;
          const _id = resolveSeedDocId(
            typedDoc,
            operation.schema._id,
            operation.documentType,
            migration.id,
            sig,
            i,
          );
          // Validate the user fields ; meta fields are added afterwards and
          // enforced by the collection's own validator on insert.
          const value = v.safeParse(v.object(operation.schema), {
            ...typedDoc,
            _id,
          });
          if (!value.success) {
            throw new Error(
              `Document validation failed: ${JSON.stringify(value.issues)}`,
            );
          }
          return {
            ...(value.output as Record<string, unknown>),
            _id,
            _type: operation.documentType,
            _scope: operation.scope,
          };
        });

        await insertSeedBatches(
          collection,
          documents,
          operation.type,
          operation.collectionName,
        );
      },
      reverse: async (operation) => {
        const collection = primaryCollection(db, operation.collectionName);
        const sig = `${operation.collectionName}:${operation.scope}:${operation.documentType}`;
        const ids = operation.documents.map((doc: unknown, i) =>
          resolveSeedDocId(
            doc as Record<string, unknown>,
            operation.schema._id,
            operation.documentType,
            migration.id,
            sig,
            i,
          ),
        );
        if (ids.length > 0) {
          await collection.deleteMany({ _id: { $in: ids } } as Record<
            string,
            unknown
          >);
        }
      },
    },

    apply_computed_scoped_multicollection_type: {
      apply: async (operation) => {
        await applyComputed(db, computedTopology(migration.schemas), {
          subject: operation.documentType,
          fields: [operation.field],
        });
      },
      reverse: async (operation) => {
        const keepRoot = parentDeclaresComputed(
          migration,
          operation.documentType,
        );
        await primaryCollection(db, operation.collectionName).updateMany(
          { _type: operation.documentType },
          { $unset: { [computedUnsetPath(operation.field, keepRoot)]: "" } },
        );
      },
    },

    transform_scoped_multicollection_type: {
      apply: async (operation) => {
        const filter: Record<string, unknown> = {
          _type: operation.documentType,
        };
        if (operation.scopeFilter && operation.scopeFilter.length > 0) {
          filter._scope = { $in: operation.scopeFilter };
        }
        const siblings = await loadSiblings(
          operation.collectionName,
          filter,
          operation.reads,
        );
        await transformDocuments(
          operation.collectionName,
          filter,
          repinScopedDiscriminators(withScope(operation.up, siblings, context)),
          operation.type,
          operation.lookups,
        );
      },
      reverse: async (operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        const filter: Record<string, unknown> = {
          _type: operation.documentType,
        };
        if (operation.scopeFilter && operation.scopeFilter.length > 0) {
          filter._scope = { $in: operation.scopeFilter };
        }
        const siblings = await loadSiblings(
          operation.collectionName,
          filter,
          operation.reads,
        );
        await transformDocuments(
          operation.collectionName,
          filter,
          repinScopedDiscriminators(
            withScope(operation.down, siblings, context),
          ),
          undefined,
          operation.lookups,
        );
      },
    },

    rename_multimodel_instances_type: {
      apply: async (operation) => {
        const instances = await instancesToMigrate(operation.modelType);

        if (instances.length === 0) {
          log.warn(`No instances found for model type ${operation.modelType}`);
          return;
        }

        for (const collectionName of instances) {
          const collection = primaryCollection(db, collectionName);
          const oldTypePrefix = `${operation.oldTypeName}:`;
          const newTypePrefix = `${operation.newTypeName}:`;
          await renameTypeInPlace(
            collection,
            operation.oldTypeName,
            operation.newTypeName,
            oldTypePrefix,
            newTypePrefix,
          );
        }
      },
      reverse: async (operation) => {
        const instances = await instancesToMigrate(operation.modelType);

        for (const collectionName of instances) {
          const collection = primaryCollection(db, collectionName);
          const oldTypePrefix = `${operation.oldTypeName}:`;
          const newTypePrefix = `${operation.newTypeName}:`;
          // Reverse direction: newTypeName → oldTypeName
          await renameTypeInPlace(
            collection,
            operation.newTypeName,
            operation.oldTypeName,
            newTypePrefix,
            oldTypePrefix,
          );
        }
      },
    },
  };

  /**
   * Rename every document of `fromType` to `toType` in a multi-model
   * instance collection, rewriting the `_id` prefix when present.
   *
   * Iterates by repeatedly querying `{ _type: fromType }` and processing a
   * batch — no `skip`. Each renamed document stops matching the query, so
   * the loop drains the set without skipping or double-processing (the old
   * `skip(processedCount)` approach silently lost documents because the
   * matching set shrinks as we rename).
   */
  async function renameTypeInPlace(
    collection: Collection<Document>,
    fromType: string,
    toType: string,
    fromPrefix: string,
    toPrefix: string,
  ): Promise<void> {
    const filter = { _type: fromType };
    while (true) {
      const page = await writes.read(collection, filter, opts.batchSize);
      if (page.length === 0) break;
      const moving: { snapshot: Snapshot; _id: string }[] = [];
      const staying: unknown[] = [];
      for (const snapshot of page) {
        const { id } = snapshot;
        if (typeof id === "string" && id.startsWith(fromPrefix)) {
          moving.push({
            snapshot,
            _id: toPrefix + id.slice(fromPrefix.length),
          });
        } else {
          staying.push(id);
        }
      }
      if (staying.length > 0) {
        await collection.updateMany(
          { $and: [filter, { _id: { $in: staying } }] } as Document,
          { $set: { _type: toType } },
        );
      }
      // _id is immutable in MongoDB → delete + re-insert with new id.
      await forEachBounded(moving, ({ snapshot, _id }) =>
        writes.reidentify(collection, snapshot, filter, { _id, _type: toType }),
      );
    }
  }

  async function applyOperation(operation: MigrationRule): Promise<void> {
    const handler = migrations[operation.type]?.apply;
    if (!handler) {
      throw new Error(`No handler for operation type: ${operation.type}`);
    }
    // Type assertion is safe here because we're dispatching to the correct handler
    return await handler(operation as any);
  }

  /**
   * Runs, on one instance that missed them, operations the others already
   * went through. Its validator may be the one of any later migration, which
   * the documents on their way would not satisfy: it is off meanwhile.
   */
  async function catchUp(
    instance: string,
    operations: readonly MigrationRule[],
  ): Promise<void> {
    await recordApplying(db, {
      migration: migration.id,
      direction: "up",
      instance,
    });
    const levels = await enforcedAmong([instance]);
    if (levels.size > 0) {
      await recordValidatorSuspension(db, {
        migrationId: migration.id,
        direction: "up",
        collections: [instance],
      });
      await suspendLevels(levels);
    }
    try {
      for (const operation of operations) await applyOperation(operation);
    } finally {
      await restoreLevels(levels);
      if (levels.size > 0) await clearValidatorSuspension(db, [instance]);
    }
  }

  /** Gives every instance of a model the validator and indexes it has in this
   *  migration's schemas. */
  async function synchronizeModel(modelType: string): Promise<void> {
    const model = migration.schemas.multiModels?.[modelType];
    if (model) {
      await synchronizeValidatorsAndIndexes({
        collections: {},
        multiModels: { [modelType]: model },
      });
    }
  }

  async function reverseOperation(operation: MigrationRule): Promise<void> {
    const handler = migrations[operation.type]?.reverse;
    if (!handler) {
      throw new Error(
        `No reverse handler for operation type: ${operation.type}`,
      );
    }
    // Type assertion is safe here because we're dispatching to the correct handler
    return await handler(operation as any);
  }

  /**
   * Applies a complete migration (all operations + schema synchronization)
   *
   * This is the recommended way to apply migrations as it ensures validators
   * and indexes are synchronized after all operations are executed.
   *
   * Strategy:
   * 1. Disable ALL validators before starting (prevents validation errors during transforms)
   * 2. Apply all operations without validation interference
   * 3. Re-enable and synchronize validators with target schemas
   *
   * @param operations - Array of migration operations to apply
   * @param direction - 'up' for forward migration, 'down' for rollback
   */
  async function applyMigration(
    operations: MigrationRule[],
    direction: "up" | "down",
    hooks: ApplyMigrationHooks = {},
  ): Promise<void> {
    // Pre-scan: refuse to roll back if any operation is irreversible, BEFORE
    // touching validators or data — otherwise we'd leave the database in a
    // partially rolled-back state.
    if (direction === "down") {
      const irreversible = getIrreversibleOperations(operations);
      if (irreversible.length > 0) {
        throw new Error(
          `Cannot roll back: migration contains ${irreversible.length} ` +
            `irreversible operation(s) [${irreversible
              .map((o) => o.type)
              .join(", ")}]. ` +
            `Rollback aborted before any changes were made.`,
        );
      }
    }

    if (operations.length > 0) {
      await recordApplying(db, { migration: migration.id, direction });
    }

    // Determine target schemas based on direction
    const targetSchemas =
      direction === "up"
        ? migration.schemas
        : migration.parent?.schemas || migration.schemas;

    adopting = new Set(
      operations.flatMap((operation) =>
        operation.type === "mark_as_multimodel"
          ? [operation.collectionName]
          : [],
      ),
    );

    // STEP 1: Disable ALL validators (prevents validation errors during transforms)
    // This is critical for both up and down migrations because:
    // - Up: old validators would reject documents transformed to new schema
    // - Down: new validators would reject documents transformed back to old schema
    await disableAllValidators(targetSchemas, direction, operations);

    // STEP 2: Apply all operations without validation interference.
    // Rollback undoes operations in LIFO order — reverse the list for 'down'
    // so dependent operations (e.g. a seed) are undone before the
    // create_collection they rely on.
    //
    // The whole apply/re-enable sequence is wrapped so validators are ALWAYS
    // restored, even if an operation throws mid-migration. Leaving validators
    // disabled is the worst outcome (silent acceptance of invalid documents);
    // re-syncing in `finally` guarantees the collection regains its guard.
    const ordered =
      direction === "down" ? [...operations].reverse() : operations;
    let applyError: unknown;
    try {
      for (const [index, operation] of ordered.entries()) {
        await hooks.beforeOperation?.(operation);
        if (direction === "up") {
          await applyOperation(operation);
        } else {
          await reverseOperation(operation);
        }
        if (operation.type === "rename_collection") {
          const { from, to } = operation;
          if (direction === "up") followRename(from, to);
          else followRename(to, from);
        }
        await suspendIfTransformedLater(
          operation,
          ordered.slice(index + 1),
          direction,
        );
        await hooks.afterOperation?.(operation);
      }
    } catch (err) {
      applyError = err;
    } finally {
      // STEP 3: Re-enable validators/indexes with the target schemas — even
      // on failure. If re-sync itself fails, surface it loudly but don't
      // mask the original error.
      try {
        // Before the pass below, which may rewrite what a rename left there.
        await restoreLevels(undeclared);
        await synchronizeValidatorsAndIndexes(targetSchemas);
        // Every validator is back: the run can no longer leave one off. The
        // whole declared set is cleared, not only what this run switched
        // off: the pass above restored every declared collection, so an
        // earlier interrupted run's record of them is settled too.
        await clearValidatorSuspension(db, [...declared, ...recorded]);
      } catch (syncErr) {
        log.error(
          "CRITICAL: failed to re-enable validators after migration. " +
            "Collections may be left without validation until the next " +
            "`migrate`/`check` run.",
          syncErr,
        );
        if (!applyError) applyError = syncErr;
      }
    }

    if (applyError) throw applyError;

    // STEP 4: Record migration on ALL multi-model instances (even if not affected)
    // This ensures complete tracking of which migrations each instance has seen.
    // Use the direction's target schemas so a `down` on a migration that
    // REMOVED a model still records against the model the parent reinstates.
    if (opts.currentMigrationId && targetSchemas.multiModels) {
      await recordMigrationOnAllMultiModelInstances(
        direction === "up" ? "applied" : "reverted",
        targetSchemas.multiModels,
      );
    }
  }

  /**
   * Records the current migration on all instances of all multi-model types
   * This is called after migration to ensure all instances track the migration,
   * even if they weren't directly affected by it
   */
  async function recordMigrationOnAllMultiModelInstances(
    operation: "applied" | "reverted",
    multiModels: SchemasDefinition["multiModels"],
  ): Promise<void> {
    if (!opts.currentMigrationId) return;
    if (!multiModels) return;

    const modelTypes = Object.keys(multiModels);
    const recordedKey = `${opts.currentMigrationId}:${operation}:all`;

    // Prevent duplicate recording
    if (recordedInstances.has(recordedKey)) {
      return;
    }

    for (const modelType of modelTypes) {
      const instances = await instancesOfModel(modelType);

      await forEachBounded(instances, async (collectionName) => {
        const instanceKey = `${collectionName}:${opts.currentMigrationId}:${operation}`;

        // Skip if already recorded by operation handlers
        if (recordedInstances.has(instanceKey)) return;

        await recordMultiCollectionMigration(
          db,
          collectionName,
          opts.currentMigrationId,
          operation,
        );

        recordedInstances.add(instanceKey);
      });
    }

    recordedInstances.add(recordedKey);
  }

  return {
    applyOperation,
    reverseOperation,
    applyMigration,
    catchUp,
    synchronizeModel,
    setCurrentMigrationId: (migrationId: string) => {
      opts.currentMigrationId = migrationId;
    },
  };
}
