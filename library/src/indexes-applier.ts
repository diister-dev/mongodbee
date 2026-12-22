/**
 * @fileoverview Centralized index application logic for MongoDB collections
 *
 * This module provides reusable functions for applying indexes to both simple
 * collections and multi-collections. It ensures consistency across runtime
 * collection management and migrations.
 *
 * @module
 */

import * as m from "mongodb";
import type * as v from "./schema.ts";
import {
  collationDifferences,
  type CompositeIndexDescriptor,
  deriveCompositeIndexName,
  extractIndexes,
  fieldPaths,
  keyEqual,
  normalizeIndexOptions,
} from "./indexes.ts";
import { sanitizePathName } from "./schema-navigator.ts";
import { createLogger } from "./utils/logger.ts";
import { PRIMARY } from "./read-preference.ts";
import { assertTimeSeriesIndex } from "./time-series.ts";

const log = createLogger("indexes-applier");

export interface IndexTarget {
  readonly collectionName: string;
  indexes(options: {
    readPreference: m.ReadPreference;
  }): Promise<m.IndexDescriptionInfo[]>;
  dropIndex(name: string): Promise<unknown>;
  createIndexes(specs: m.IndexDescription[]): Promise<string[]>;
}

export const COMPOSITE_INDEX_MARKER = "_idx_";

export interface CompositeProjection {
  name: string;
  key: Record<string, number>;
  options: m.CreateIndexesOptions;
}

function compositeOptions(
  descriptor: CompositeIndexDescriptor,
  name: string,
  partialFilterExpression?: m.Document,
): m.CreateIndexesOptions {
  const options: m.CreateIndexesOptions = { name };
  if (descriptor.unique) options.unique = true;
  if (descriptor.collation) {
    options.collation = descriptor.collation;
  } else if (descriptor.insensitive) {
    options.collation = { locale: "en", strength: 2 };
  }
  if (descriptor.expireAfterSeconds !== undefined) {
    options.expireAfterSeconds = descriptor.expireAfterSeconds;
  }
  if (partialFilterExpression) {
    options.partialFilterExpression = partialFilterExpression;
  } else if (descriptor.partialFilterExpression) {
    options.partialFilterExpression = descriptor.partialFilterExpression;
  }
  return options;
}

/**
 * The filter of a per-type index: uniqueness and expiry stay inside the type.
 * The order is fixed, `normalizeIndexOptions` compares filters as text.
 */
function withTypeFilter(
  declared: m.Document | undefined,
  type: string | undefined,
): m.Document {
  const typeFilter = { _type: { $eq: type } };
  return declared ? { $and: [declared, typeFilter] } : typeFilter;
}

export function projectComposites(
  descriptors: readonly CompositeIndexDescriptor[],
  family: "collection" | "multi" | "scoped",
  typeName?: string,
): CompositeProjection[] {
  return descriptors.map((descriptor) => {
    const suffix = deriveCompositeIndexName(descriptor, sanitizePathName);
    const isGlobal = descriptor.global === true;

    let name: string;
    let key: Record<string, number>;
    let partial: m.Document | undefined;

    if (family === "collection") {
      name = `${COMPOSITE_INDEX_MARKER}${suffix}`;
      key = { ...descriptor.key };
      partial = descriptor.partialFilterExpression;
    } else {
      partial = withTypeFilter(descriptor.partialFilterExpression, typeName);
      if (family === "multi") {
        name = `${typeName}_${COMPOSITE_INDEX_MARKER}${suffix}`;
        key = { ...descriptor.key };
      } else if (isGlobal) {
        name = `__type_${typeName}_${COMPOSITE_INDEX_MARKER}${suffix}`;
        key = { _type: 1, ...descriptor.key };
      } else {
        name = `_scope__type_${typeName}_${COMPOSITE_INDEX_MARKER}${suffix}`;
        key = { _scope: 1, _type: 1, ...descriptor.key };
      }
    }

    return { name, key, options: compositeOptions(descriptor, name, partial) };
  });
}

type ExistingIndex = m.IndexDescriptionInfo;

type PlannedIndex = {
  key: Record<string, number>;
  options: m.CreateIndexesOptions;
};

function indexKeyOf(index: ExistingIndex): Record<string, unknown> {
  const key = index.key as unknown;
  if (key instanceof Map) return Object.fromEntries(key);
  return (key ?? {}) as Record<string, unknown>;
}

type IndexFamily = "collection" | "timeSeries" | "multi" | "scoped";

const TYPE_INDEX: PlannedIndex = {
  key: { _type: 1 },
  options: { name: "_type_1" },
};

const SCOPED_BASE_INDEX: PlannedIndex = {
  key: { _scope: 1, _type: 1, _id: 1 },
  options: { name: "_scope_1__type_1__id_1" },
};

/** The base index before it took a trailing `_id`; dropped where it is found. */
const FORMER_SCOPED_BASE_NAME = "_scope_1__type_1";

const SCOPED_SYSTEM_KEYS: Record<string, Record<string, number>> = {
  _type_1: TYPE_INDEX.key,
  _scope_1__type_1__id_1: SCOPED_BASE_INDEX.key,
  [FORMER_SCOPED_BASE_NAME]: { _scope: 1, _type: 1 },
};

const LIBRARY_INDEX_OPTIONS = new Set([
  "v",
  "ns",
  "key",
  "name",
  "background",
  "unique",
  "collation",
  "partialFilterExpression",
  "expireAfterSeconds",
]);

/**
 * The type a per-type index is pinned to by the filter mongodbee writes:
 * `{ _type: { $eq: t } }`, alone or after the declared filter in an `$and`.
 */
function pinnedTypeOf(filter: unknown): string | undefined {
  if (!filter || typeof filter !== "object") return undefined;
  const { _type: pin, $and: clauses, ...others } = filter as m.Document;
  if (Object.keys(others).length > 0) return undefined;
  if (Array.isArray(clauses)) {
    return pin === undefined && clauses.length === 2
      ? pinnedTypeOf(clauses[1])
      : undefined;
  }
  const type = typeof pin === "object" ? pin?.$eq : pin;
  return typeof type === "string" ? type : undefined;
}

/** What `withIndex()` and `index()` put before a field in a name and in a key. */
function indexPrefixes(
  index: ExistingIndex,
  family: IndexFamily,
): { name: string; composite: string; key: string[] }[] {
  if (family === "collection" || family === "timeSeries") {
    return [{ name: "", composite: "", key: [] }];
  }
  const type = pinnedTypeOf(index.partialFilterExpression);
  if (type === undefined) return [];
  if (family === "multi") {
    const name = sanitizePathName(`${type}_`);
    return [{ name, composite: `${type}_`, key: [] }];
  }
  const scoped = `_scope__type_${type}_`;
  const global = `__type_${type}_`;
  return [
    { name: scoped, composite: scoped, key: ["_scope", "_type"] },
    { name: global, composite: global, key: ["_type"] },
  ];
}

/**
 * Whether mongodbee can have created `index`: its name, its key and its type
 * filter are the ones a declaration gives. Only such an index is ever dropped.
 * An index named after a declared field may lack the `_id` suffix: earlier
 * versions did not write it. An orphan without it is not told from a hand-made
 * one, unless it is unique or expires, which never had the suffix.
 */
function isGenerated(
  index: ExistingIndex,
  family: IndexFamily,
  { declared }: { declared: boolean },
): boolean {
  const { name = "" } = index;
  const isForeign = Object.entries(index).some(
    ([option, value]) =>
      value !== false &&
      value !== undefined &&
      !LIBRARY_INDEX_OPTIONS.has(option),
  );
  const systemKey = family === "scoped" ? SCOPED_SYSTEM_KEYS[name] : undefined;
  if (systemKey) {
    const plain = { key: systemKey, options: {} };
    return declared
      ? keyEqual(indexKeyOf(index), systemKey)
      : !isForeign && hasSameSpec(index, indexKeyOf(index), plain);
  }
  const key = Object.entries(indexKeyOf(index));
  if (isForeign || key.some(([, order]) => order !== 1 && order !== -1)) {
    return false;
  }
  return indexPrefixes(index, family).some((prefix) => {
    const paths = key.map(([path]) => path);
    const lead = paths.splice(0, prefix.key.length);
    if (lead.join() !== prefix.key.join() || paths.length === 0) return false;
    if (name.startsWith(`${prefix.composite}${COMPOSITE_INDEX_MARKER}`)) {
      return true;
    }
    const [path, suffix, ...more] = paths;
    if (more.length > 0 || (suffix !== undefined && suffix !== "_id")) {
      return false;
    }
    const isBare =
      index.unique === true ||
      index.expireAfterSeconds !== undefined ||
      family === "timeSeries";
    return (
      name === `${prefix.name}${sanitizePathName(path)}` &&
      key.every(([, order]) => order === 1) &&
      (declared || isBare === (suffix === undefined))
    );
  });
}

function hasSameSpec(
  index: Pick<ExistingIndex, "name">,
  key: Record<string, unknown>,
  planned: PlannedIndex,
): boolean {
  const existing = normalizeIndexOptions(index);
  const desired = normalizeIndexOptions(planned.options);
  return (
    existing.unique === desired.unique &&
    existing.collation === desired.collation &&
    existing.partialFilterExpression === desired.partialFilterExpression &&
    existing.expireAfterSeconds === desired.expireAfterSeconds &&
    keyEqual(key, planned.key)
  );
}

/** A declared index the database does not hold as declared, and why it stays so. */
interface HeldIndex {
  planned: PlannedIndex;
  existing: ExistingIndex;
  message: string;
  /** Whether documents a unique declaration forbids are accepted. */
  isUnenforced: boolean;
}

export interface IndexPlan {
  toCreate: PlannedIndex[];
  toDrop: string[];
  held: HeldIndex[];
  /** Undeclared indexes under a name of ours that mongodbee did not create. */
  foreign: string[];
}

/** A unique index is declared, and an index made by hand keeps it from existing. */
export class UniqueIndexBlockedError extends Error {
  override readonly name = "UniqueIndexBlockedError";
  readonly collectionName: string;
  readonly indexNames: readonly string[];

  constructor(collectionName: string, held: readonly HeldIndex[]) {
    super(
      held
        .map(({ planned, message }) => {
          const { name } = planned.options;
          return `collection "${collectionName}": unique index "${name}" on ${JSON.stringify(planned.key)} ${message}. Nothing enforces its uniqueness: drop or rename that index, then start again`;
        })
        .join("; "),
    );
    this.collectionName = collectionName;
    this.indexNames = held.map(({ planned }) => `${planned.options.name}`);
  }
}

/**
 * Compares the indexes of a collection with the declared ones, without touching
 * the database. A declaration is first matched by name; one with no index under
 * its name is served by an identical index that stays, whatever its name, since
 * MongoDB refuses to build the same index twice. Orphans are the undeclared
 * indexes `isOrphan` recognises. An index mongodbee cannot have created is never
 * planned to be dropped.
 */
function planIndexes(
  family: IndexFamily,
  currentIndexes: readonly ExistingIndex[],
  planned: readonly PlannedIndex[],
  isOrphan: (name: string, index: ExistingIndex) => boolean,
): IndexPlan {
  const toCreate: PlannedIndex[] = [];
  const toDrop: string[] = [];
  const held: HeldIndex[] = [];
  const foreign: string[] = [];
  const expectedNames = new Set(planned.map(({ options }) => options.name));

  for (const index of currentIndexes) {
    const { name } = index;
    if (!name || name === "_id_" || expectedNames.has(name)) continue;
    if (!isOrphan(name, index)) continue;
    const isOurs = isGenerated(index, family, { declared: false });
    (isOurs ? toDrop : foreign).push(name);
  }

  const missing: PlannedIndex[] = [];
  for (const plan of planned) {
    const { name } = plan.options;
    const existing = currentIndexes.find((index) => index.name === name);
    if (!existing) {
      missing.push(plan);
    } else if (hasSameSpec(existing, indexKeyOf(existing), plan)) {
      const ignored = collationDifferences(
        existing.collation,
        plan.options.collation,
      );
      if (ignored.length > 0) {
        held.push({
          planned: plan,
          existing,
          message: `keeps the collation it was built with, its declaration changed ${ignored.join(", ")}: drop it to have it rebuilt`,
          isUnenforced: false,
        });
      }
    } else if (isGenerated(existing, family, { declared: true })) {
      toDrop.push(name!);
      missing.push(plan);
    } else {
      held.push({
        planned: plan,
        existing,
        message: `is declared but not created: an index mongodbee did not create, on ${JSON.stringify(indexKeyOf(existing))}, holds its name`,
        isUnenforced: plan.options.unique === true,
      });
    }
  }

  for (const plan of missing) {
    const kept = currentIndexes.filter(
      (index) =>
        !toDrop.includes(index.name ?? "") &&
        collationDifferences(index.collation, plan.options.collation).length ===
          0,
    );
    const isServed =
      kept.some((index) => hasSameSpec(index, indexKeyOf(index), plan)) ||
      toCreate.some(
        ({ key, options }) =>
          hasSameSpec(options, key, plan) &&
          collationDifferences(options.collation, plan.options.collation)
            .length === 0,
      );
    if (isServed) continue;
    const { expireAfterSeconds: _ttl, ...withoutExpiry } = plan.options;
    const blocking = kept.find(({ expireAfterSeconds: _expiry, ...index }) =>
      hasSameSpec(index, indexKeyOf(index), {
        key: plan.key,
        options: withoutExpiry,
      }),
    );
    if (blocking) {
      held.push({
        planned: plan,
        existing: blocking,
        message: `is declared but not created: "${blocking.name}" has the same key and another expiry`,
        isUnenforced: false,
      });
    } else {
      toCreate.push(plan);
    }
  }
  return { toCreate, toDrop, held, foreign };
}

/**
 * Logs what the plan leaves aside, and refuses it before anything is dropped or
 * created when a unique declaration would be left unenforced.
 */
function assertPlan(
  collectionName: string,
  { held, foreign }: IndexPlan,
): void {
  const unenforced = held.filter(({ isUnenforced }) => isUnenforced);
  if (unenforced.length > 0) {
    throw new UniqueIndexBlockedError(collectionName, unenforced);
  }
  for (const { planned, message } of held) {
    log.warn(`${collectionName}: index "${planned.options.name}" ${message}`);
  }
  for (const name of foreign) {
    log.warn(
      `${collectionName}: index "${name}" is not declared, kept: mongodbee did not create it`,
    );
  }
}

async function applyPlan(
  collection: IndexTarget,
  plan: IndexPlan,
): Promise<void> {
  assertPlan(collection.collectionName, plan);
  await dropIndexes(collection, plan.toDrop);
  await createIndexes(collection, plan.toCreate);
}

/**
 * Strip mongodbee-only sentinel keys from index metadata before the options
 * reach MongoDB's `createIndex`. `global` is a scoped-multi-collection concept
 * (opt out of `_scope` scoping) that MongoDB does not recognize — leaking it
 * into `createIndex` triggers `InvalidIndexSpecificationOption` (code 197) and
 * aborts init. Regular `collection` and `multiCollection` ignore the sentinel
 * semantically, but they must still drop the key so a `withIndex(..., { global:
 * true })` field does not blow up their applier.
 */
function stripIndexSentinels<T extends Record<string, unknown>>(
  metadata: T,
): Omit<T, "global"> {
  const { global: _global, ...rest } = metadata;
  return rest;
}

/**
 * Trailing `_id` key appended to every plain per-field index. The paginate
 * cursor sorts by `(field, _id)` and emits `$or` branches over both fields:
 * without the tie-break in the key, the index can serve neither the sort nor
 * the cursor, and every SORTED page degrades to fetching + blocking-sorting
 * the whole filtered set — measured: 10 000 keys AND docs examined per page
 * of 25 on a 10k scope, on every page, versus ~26 keys with the suffix.
 *
 * Two carve-outs keep their bare shape:
 * - `unique`: appending `_id` would make the constraint vacuous (every
 *   (field, _id) pair is unique by construction);
 * - TTL (`expireAfterSeconds`): the server only honors TTL on the shapes it
 *   already accepts — changing them is not this concern.
 */
function paginationKeySuffix(metadata: {
  unique?: boolean;
  expireAfterSeconds?: number;
}): Record<string, number> {
  return metadata.unique === true || metadata.expireAfterSeconds !== undefined
    ? {}
    : { _id: 1 };
}

export interface ApplyIndexesOptions {
  composites?: Record<string, readonly CompositeIndexDescriptor[]>;
}

export interface ApplyCollectionIndexesOptions {
  composites?: readonly CompositeIndexDescriptor[];
}

/** The name `withIndex()` gives, or would give, to an index on each field. */
function fieldIndexNamesOf(schema: v.ObjectSchema<any, any>): Set<string> {
  return new Set(fieldPaths(schema).map(sanitizePathName));
}

/** `codeName` on current servers; bare code 27 on legacy ones. */
function isIndexNotFound(error: unknown): boolean {
  return (
    (error instanceof m.MongoServerError &&
      error.codeName === "IndexNotFound") ||
    (error as { code?: number }).code === 27
  );
}

/**
 * Drops are the rare path (a declaration changed), so they stay parallel.
 * IndexNotFound is tolerated: two processes booting against the same database
 * (an api and a worker) both plan the same drop, and the loser's index is
 * already gone — same reasoning as NamespaceExists in `ensureValidator`.
 */
async function dropIndexes(
  collection: IndexTarget,
  names: readonly string[],
): Promise<void> {
  await Promise.all(
    names.map((name) =>
      collection.dropIndex(name).catch((error: unknown) => {
        if (!isIndexNotFound(error)) throw error;
      }),
    ),
  );
}

/**
 * The whole create plan of a collection goes out as ONE `createIndexes`
 * command — not one `createIndex` per spec, which is what `b3619ab` had split
 * it into. On a replica set every DDL command costs ~30-45 ms of server-side
 * latency regardless of the write concern (measured: `createCollection` 32 ms,
 * `createIndexes` with three specs 45 ms, versus ~25 ms per single
 * `createIndex`), so the round-trip count is the cost. The server builds all
 * specs in a single index build and skips those that already exist with an
 * identical spec, so this is also the idempotent shape.
 *
 * No catch here: the plan was reconciled against `listIndexes` just before, so
 * a conflict means a concurrent booter changed the collection in between, and
 * that must surface rather than be tolerated as "already exists".
 */
async function createIndexes(
  collection: IndexTarget,
  planned: readonly PlannedIndex[],
): Promise<void> {
  if (planned.length === 0) return;
  await collection.createIndexes(
    planned.map(({ key, options }) => ({ key, ...options })),
  );
}

/**
 * Applies indexes for a simple collection (non-multi-collection).
 *
 * This function:
 * 1. Compares existing indexes with desired indexes from the schema
 * 2. Drops orphaned mongodbee-created indexes that are no longer in the schema
 * 3. Drops and recreates indexes that have changed
 * 4. Creates new indexes
 *
 * @param collection - MongoDB collection to apply indexes to
 * @param schema - Valibot object schema defining the collection structure
 * @param options - Optional composite index declarations
 *
 * @example
 * ```typescript
 * import { applyCollectionIndexes } from "./indexes-applier.ts";
 * import * as v from "valibot";
 *
 * const schema = v.object({
 *   email: withIndex(v.string(), { unique: true }),
 *   name: v.string()
 * });
 *
 * await applyCollectionIndexes(collection, schema);
 * ```
 */
export async function applyCollectionIndexes(
  collection: IndexTarget,
  schema: v.ObjectSchema<any, any>,
  options: ApplyCollectionIndexesOptions = {},
): Promise<void> {
  const currentIndexes = await collection.indexes({ readPreference: PRIMARY });
  await applyPlan(
    collection,
    planCollectionIndexes(currentIndexes, schema, options),
  );
}

/** What {@link applyCollectionIndexes} would do, for a check that only reports. */
export function planCollectionIndexes(
  currentIndexes: readonly ExistingIndex[],
  schema: v.ObjectSchema<any, any>,
  options: ApplyCollectionIndexesOptions = {},
): IndexPlan {
  const planned: PlannedIndex[] = [
    ...extractIndexes(schema).map(({ path, metadata }) => ({
      key: { [path]: 1, ...paginationKeySuffix(metadata) },
      options: {
        ...stripIndexSentinels(metadata),
        name: sanitizePathName(path),
      },
    })),
    ...projectComposites(options.composites ?? [], "collection"),
  ];
  const fieldIndexNames = fieldIndexNamesOf(schema);
  return planIndexes(
    "collection",
    currentIndexes,
    planned,
    (name) =>
      fieldIndexNames.has(name) || name.startsWith(COMPOSITE_INDEX_MARKER),
  );
}

/**
 * Applies indexes for a multi-collection (collection with multiple document types).
 *
 * Each type in a multi-collection gets its own set of indexes with:
 * - Index names prefixed by the type (e.g., "user_email" for type "user")
 * - A partialFilterExpression to filter by _type
 *
 * This function:
 * 1. Compares existing indexes with desired indexes for all types
 * 2. Drops orphaned type-specific indexes that are no longer in the schema
 * 3. Drops and recreates indexes that have changed
 * 4. Creates new indexes with proper type filtering
 *
 * @param collection - MongoDB collection to apply indexes to
 * @param schemasPerType - Map of type names to their valibot schemas
 * @param options - Optional composite index declarations
 *
 * @example
 * ```typescript
 * import { applyMultiCollectionIndexes } from "./indexes-applier.ts";
 * import * as v from "valibot";
 *
 * const schemas = {
 *   user: v.object({
 *     email: withIndex(v.string(), { unique: true }),
 *     name: v.string()
 *   }),
 *   admin: v.object({
 *     email: withIndex(v.string(), { unique: true }),
 *     level: v.number()
 *   })
 * };
 *
 * await applyMultiCollectionIndexes(collection, schemas);
 * ```
 */
/**
 * Apply indexes for a scoped multi-collection.
 *
 * Index strategy :
 * - A base index `{_scope: 1, _type: 1, _id: 1}` is always present. It covers
 *   every query the ScopedView issues under `{_scope, _type}` equality AND
 *   serves the default `paginate` sort, which appends `_id` as a tie-breaker
 *   (effective default sort `{_id: 1}`) — without the trailing `_id` key that
 *   sort forces an in-memory sort instead of an index scan.
 * - A `{_type: 1}` index (named `_type_1`, non-unique) is always present. The
 *   unscoped admin view queries `{_type: ...}` with no `_scope` term, which
 *   would COLLSCAN against the `_scope`-leading base index. The name matches
 *   `applyMultiCollectionIndexes` so a collection converted from a plain
 *   `multiCollection` adopts its existing `_type_1` instead of duplicating it.
 * - `withIndex()` (plain) → compound `{_scope: 1, _type: 1, <field>: 1, _id: 1}`
 *   with `partialFilterExpression: {_type: <typeName>}`. The trailing `_id`
 *   is what lets `paginate`'s `(field, _id)` sort and cursor branches ride
 *   the index (see paginationKeySuffix).
 * - `withIndex({unique: true})` → compound `{_scope: 1, _type: 1, <field>: 1}`
 *   with `unique` + `partialFilterExpression: {_type: <typeName>}`. The
 *   `_type` partial filter prevents inter-type collisions ; the `_scope`
 *   leading key turns the constraint into "(scope, type, field) is unique",
 *   which is the natural per-scope uniqueness. No `_id` suffix — it would
 *   make the constraint vacuous.
 * - `withIndex({unique: true, global: true})` → compound `{_type: 1, <field>: 1}`
 *   with `unique` + `partialFilterExpression: {_type: <typeName>}`. No
 *   `_scope` involved, so the constraint spans every scope (slugs, public
 *   identifiers, etc.).
 * - Any user-provided `partialFilterExpression` is AND-merged with the
 *   automatic `_type` filter.
 *
 * @param collection - MongoDB collection
 * @param schemasPerType - Map of type names to their Valibot schemas
 * @param options - { composites? }
 */
export async function applyScopedMultiCollectionIndexes(
  collection: IndexTarget,
  schemasPerType: Record<string, v.ObjectSchema<any, any>>,
  options: ApplyIndexesOptions = {},
): Promise<void> {
  const collName = collection.collectionName;
  log.debug(
    `applyScopedMultiCollectionIndexes(${collName}): list current indexes`,
  );
  const currentIndexes = await collection.indexes({ readPreference: PRIMARY });

  // The system indexes go through the same comparison as the declared ones, so
  // a unique or collated variant under one of their names is rebuilt.
  const planned: PlannedIndex[] = [SCOPED_BASE_INDEX, TYPE_INDEX];
  for (const [typeName, schema] of Object.entries(schemasPerType)) {
    for (const { path, metadata } of extractIndexes(schema)) {
      const isGlobal = metadata.global === true;
      const prefix = isGlobal
        ? `__type_${typeName}`
        : `_scope__type_${typeName}`;
      planned.push({
        key: {
          ...(isGlobal ? {} : { _scope: 1 }),
          _type: 1,
          [path]: 1,
          ...paginationKeySuffix(metadata),
        },
        options: {
          ...stripIndexSentinels(metadata),
          partialFilterExpression: withTypeFilter(
            metadata.partialFilterExpression,
            typeName,
          ),
          name: `${prefix}_${sanitizePathName(path)}`,
        },
      });
    }
    planned.push(
      ...projectComposites(
        options.composites?.[typeName] ?? [],
        "scoped",
        typeName,
      ),
    );
  }

  // Indexes left by applyMultiCollectionIndexes, for a collection reopened as a
  // scoped one: a unique `{<field>: 1}` pinned to a declared type keeps
  // enforcing uniqueness across scopes, which scoped semantics must relax, and
  // breaks flow_to_scope consolidation. `_type_1` stays, for the unscoped view.
  const legacy = currentIndexes.flatMap((index) => {
    const type = pinnedTypeOf(index.partialFilterExpression);
    return type !== undefined &&
      Object.hasOwn(schemasPerType, type) &&
      isGenerated(index, "multi", { declared: false })
      ? [index.name!]
      : [];
  });
  const plan = planIndexes(
    "scoped",
    currentIndexes.filter(({ name }) => !legacy.includes(name!)),
    planned,
    (name) =>
      name === FORMER_SCOPED_BASE_NAME ||
      name.startsWith("_scope__type_") ||
      name.startsWith("__type_"),
  );

  await applyPlan(collection, { ...plan, toDrop: [...legacy, ...plan.toDrop] });
}

export async function applyMultiCollectionIndexes(
  collection: IndexTarget,
  schemasPerType: Record<string, v.ObjectSchema<any, any>>,
  options: ApplyIndexesOptions = {},
): Promise<void> {
  const collName = collection.collectionName;
  log.debug(`applyMultiCollectionIndexes(${collName}): list current indexes`);
  const currentIndexes = await collection.indexes({ readPreference: PRIMARY });
  log.debug(
    `applyMultiCollectionIndexes(${collName}): found ${currentIndexes.length} existing indexes`,
  );

  const planned: PlannedIndex[] = [];
  for (const [type, schema] of Object.entries(schemasPerType)) {
    for (const { path, metadata } of extractIndexes(schema)) {
      planned.push({
        key: { [path]: 1, ...paginationKeySuffix(metadata) },
        options: {
          ...stripIndexSentinels(metadata),
          partialFilterExpression: withTypeFilter(
            metadata.partialFilterExpression,
            type,
          ),
          name: sanitizePathName(`${type}_${path}`),
        },
      });
    }
    planned.push(
      ...projectComposites(options.composites?.[type] ?? [], "multi", type),
    );
  }

  const typePrefixes = Object.keys(schemasPerType).flatMap((type) => [
    `${type}_`,
    sanitizePathName(`${type}_`),
  ]);
  const plan = planIndexes(
    "multi",
    currentIndexes,
    planned,
    (name, index) =>
      name !== TYPE_INDEX.options.name &&
      (typePrefixes.some((prefix) => name.startsWith(prefix)) ||
        isGenerated(index, "multi", { declared: false })),
  );
  if (!currentIndexes.some(({ name }) => name === TYPE_INDEX.options.name)) {
    plan.toCreate.unshift(TYPE_INDEX);
  }

  const created = plan.toCreate.map(({ options }) => options.name);
  log.debug(
    `applyMultiCollectionIndexes(${collName}): dropping [${plan.toDrop.join(", ")}], creating [${created.join(", ")}]`,
  );
  await applyPlan(collection, plan);
  log.debug(`applyMultiCollectionIndexes(${collName}): done`);
}

/**
 * Applies the secondary indexes of a time series collection.
 *
 * A time series collection has neither a `_type` nor a `_scope`, and MongoDB
 * builds no unique index on it, so none of the multi or scoped shapes apply:
 * - `withIndex()` on a field → `{<field>: 1}`, named after the field. No `_id`
 *   suffix: `_id` is neither unique nor indexed there, and nothing paginates
 *   on it.
 * - `index(...)` declarations → their key as written, named `_idx_<keys>`.
 * - A unique or TTL declaration is refused before anything is sent (see
 *   `assertTimeSeriesIndex`); expiry is the collection's `expireAfterSeconds`.
 *
 * Only indexes mongodbee names are ever dropped. The `{<metaField>: 1,
 * <timeField>: 1}` index MongoDB creates with the collection is left alone,
 * as is any index created by hand.
 */
export async function applyTimeSeriesIndexes(
  collection: IndexTarget,
  schema: v.ObjectSchema<any, any>,
  options: ApplyCollectionIndexesOptions = {},
): Promise<void> {
  const context = `time series "${collection.collectionName}"`;
  const fieldIndexes = extractIndexes(schema);
  for (const { path, metadata } of fieldIndexes) {
    assertTimeSeriesIndex(`on "${path}" (withIndex)`, metadata, context);
  }
  const composites = projectComposites(options.composites ?? [], "collection");
  for (const composite of composites) {
    assertTimeSeriesIndex(`"${composite.name}"`, composite.options, context);
  }

  const currentIndexes = await collection.indexes({ readPreference: PRIMARY });
  const planned: PlannedIndex[] = [
    ...fieldIndexes.map(({ path, metadata }) => ({
      key: { [path]: 1 },
      options: {
        ...stripIndexSentinels(metadata),
        name: sanitizePathName(path),
      },
    })),
    ...composites.map(({ key, options: compositeOptions }) => ({
      key,
      options: compositeOptions,
    })),
  ];
  const fieldIndexNames = fieldIndexNamesOf(schema);

  const plan = planIndexes(
    "timeSeries",
    currentIndexes,
    planned,
    (name) =>
      fieldIndexNames.has(name) || name.startsWith(COMPOSITE_INDEX_MARKER),
  );
  await applyPlan(collection, plan);
}
