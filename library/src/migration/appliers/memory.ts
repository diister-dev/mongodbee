import type {
  DatabaseState,
  MigrationDefinition,
  MigrationRule,
  SchemaContent,
  TransformLookup,
  TransformLookupResults,
  TransformScope,
} from "../types.ts";
import {
  NO_LOOKUPS,
  resolveLookupsInMemory,
} from "../utils/transform-lookups.ts";
import * as v from "valibot";
import { isDeepStrictEqual } from "node:util";
import { ObjectId } from "mongodb";
import { idKey, MoveConflictError } from "./move-type.ts";
import {
  extractIdPrefix,
  flowDocumentPrefix,
  flowScopeTargetId,
  flowTargetId,
  idText,
  resolveSeedId,
} from "../utils/seed-id.ts";
import {
  createDeterministicTransformContext,
  SIBLING_READ_CAP,
  siblingReadOverCap,
  withTransformScope,
} from "../utils/transform-context.ts";
import { getIrreversibleOperations } from "../builder.ts";
import {
  MULTI_COLLECTION_INFO_TYPE,
  MULTI_COLLECTION_MIGRATIONS_TYPE,
} from "../multicollection-registry.ts";
import {
  migrationComputedField,
  parentDeclaresComputed,
  withComputedRevisionBumped,
  withComputedValue,
  withoutComputedValue,
} from "../computed-operation.ts";
import { computeTruthFromDocuments, toSubjects } from "../../computed-apply.ts";
import type { ComputedLocation } from "../../computed-topology.ts";

/** Field-level `where` operators the simulation understands. */
const SUPPORTED_OPERATORS =
  "$eq, $ne, $in, $nin, $gt, $gte, $lt, $lte, $exists";

/**
 * Read a possibly dotted path (`"a.b.c"`) from a document, so a `where` using
 * nested field access matches the same documents the MongoDB applier would.
 * Returns `undefined` for any missing segment.
 */
/**
 * The simulation bucket holding `name`, whichever kind of collection it is.
 *
 * A migration addresses a collection by its physical name, and MongoDB stores
 * every kind in one namespace; the simulation splits them into three buckets.
 * Resolving that in one place is what stops an operation from silently
 * supporting only the first kind: `flow` looked its endpoints up in
 * `collections` alone, so a target the builder had just accepted as "a plain
 * collection, a multi-collection, or a scoped multi-collection" was refused by
 * the validator while the mongodb applier wrote it without trouble.
 *
 * Returns `undefined` when the name is unknown, so each caller keeps deciding
 * whether that is an error or a collection to create.
 */
function resolveStateCollection(
  state: DatabaseState,
  name: string,
): { content: Record<string, unknown>[] } | undefined {
  return (
    state.collections[name] ??
    state.multiCollections[name] ??
    state.scopedMultiCollections[name]
  );
}

const PHYSICAL_BUCKETS = [
  "collections",
  "multiCollections",
  "scopedMultiCollections",
  "multiModels",
] as const;

/** The bucket holding a physical collection name, multi-model instances
 *  included: the mongodb applier reads and drops collections by name alone. */
function locatePhysical(
  state: DatabaseState,
  name: string,
): { content: Record<string, unknown>[] } | undefined {
  for (const bucket of PHYSICAL_BUCKETS) {
    const found = state[bucket][name];
    if (found) return found;
  }
  return undefined;
}

function dropPhysical(state: DatabaseState, name: string): void {
  for (const bucket of PHYSICAL_BUCKETS) delete state[bucket][name];
}

// Every document of `documentType` leaves `from` for `into`, as the mongodb
// applier moves it (move-type.ts): the target is created when missing; a
// document the target already holds with the same content is only removed
// from the source; one it holds with other content is a conflict, left in both,
// reported once the others have moved; one of another type under the same
// `_id` stops the move there, the documents before it already moved.
function moveScopedType(
  state: DatabaseState,
  from: string,
  into: string,
  documentType: string,
): DatabaseState {
  const source = state.scopedMultiCollections[from];
  if (!source)
    throw new Error(`Scoped multi-collection ${from} does not exist`);
  state.scopedMultiCollections[into] ??= { content: [] };
  const target = state.scopedMultiCollections[into];
  const held = new Map(
    target.content
      .filter((doc) => doc._id !== undefined)
      .map((doc) => [idKey(doc._id), doc]),
  );
  const moving = source.content
    .filter((doc) => doc._type === documentType)
    .sort((a, b) => (idKey(a._id) < idKey(b._id) ? -1 : 1));
  const conflicts: unknown[] = [];
  const moved = new Set<Record<string, unknown>>();
  const leave = () => {
    source.content = source.content.filter((doc) => !moved.has(doc));
  };
  for (const doc of moving) {
    // Simulated documents may carry no `_id`; MongoDB would give each its own.
    const there = doc._id === undefined ? undefined : held.get(idKey(doc._id));
    if (there !== undefined && there._type !== documentType) {
      leave();
      throw new Error(
        `Cannot move ${from}.${documentType} into ${into}: _id ${String(doc._id)} is held there by a document of type ${String(there._type)}`,
      );
    }
    if (there !== undefined && !isDeepStrictEqual(there, doc)) {
      conflicts.push(doc._id);
      continue;
    }
    if (there === undefined) {
      target.content.push(doc);
      if (doc._id !== undefined) held.set(idKey(doc._id), doc);
    }
    moved.add(doc);
  }
  leave();
  if (conflicts.length > 0) {
    throw new MoveConflictError(from, into, documentType, conflicts);
  }
  return state;
}

/** Insert-or-replace keyed on `_id`, like the mongodb applier's upserts. */
function upsertById(
  content: Record<string, unknown>[],
  documents: readonly Record<string, unknown>[],
): void {
  const positions = new Map<string, number>();
  content.forEach((doc, i) => {
    positions.set(String(doc._id), i);
  });
  for (const doc of documents) {
    const key = String(doc._id);
    const at = positions.get(key);
    if (at === undefined) {
      positions.set(key, content.length);
      content.push(doc);
    } else {
      content[at] = doc;
    }
  }
}

/** `replaceOne` semantics: a transform's result without `_id` keeps the stored
 *  one, and one carrying a different `_id` is refused (it is immutable). The
 *  stored `_id` is read first: the transform may edit the document itself. */
function replacement(
  doc: Record<string, unknown>,
  transform: (doc: Record<string, unknown>) => Record<string, unknown>,
): Record<string, unknown> {
  const { _id } = doc;
  const replaced = transform(doc);
  if (replaced._id === undefined) return { ...replaced, _id };
  if (!valuesEqual(replaced._id, _id)) {
    throw new Error(
      `Transform changed the immutable _id of document ${String(_id)}`,
    );
  }
  return replaced;
}

/** The unique `_id` index: a rename onto an `_id` already held is refused. */
function refuseTakenIds(
  content: readonly Record<string, unknown>[],
  name: string,
): void {
  const seen = new Set<string>();
  for (const { _id } of content) {
    if (_id === undefined) continue;
    const key = idKey(_id);
    if (seen.has(key)) {
      throw new Error(`Duplicate _id ${String(_id)} in ${name}`);
    }
    seen.add(key);
  }
}

function parsedSeed(
  schema: SchemaContent,
  doc: Record<string, unknown>,
  target: string,
): Record<string, unknown> {
  const value = v.safeParse(v.object(schema), doc);
  if (!value.success) {
    throw new Error(
      `Seed document ${String(doc._id)} in ${target} does not match schema: ${JSON.stringify(value.issues)}`,
    );
  }
  return value.output as Record<string, unknown>;
}

interface DedupePlan {
  by: readonly string[];
  keep: "first" | "last";
  candidate: (doc: Record<string, unknown>) => boolean;
  groupPrefix: (doc: Record<string, unknown>) => string;
}

function dedupeContent(
  content: Record<string, unknown>[],
  plan: DedupePlan,
): Record<string, unknown>[] {
  const groups = new Map<string, Record<string, unknown>[]>();
  for (const doc of content) {
    if (!plan.candidate(doc)) continue;
    if (
      plan.by.some((path) =>
        valuesAtPath(doc, path).every((value) => value === undefined),
      )
    ) {
      continue;
    }
    const key = JSON.stringify([
      plan.groupPrefix(doc),
      ...plan.by.map((path) =>
        groupIdentity(aggregatedAt(doc, path.split("."))),
      ),
    ]);
    const group = groups.get(key);
    if (group) group.push(doc);
    else groups.set(key, [doc]);
  }

  const doomed = new Set<Record<string, unknown>>();
  for (const group of groups.values()) {
    if (group.length < 2) continue;
    const ordered = [...group].sort((a, b) => compareIds(a._id, b._id));
    const losers =
      plan.keep === "first" ? ordered.slice(1) : ordered.slice(0, -1);
    for (const doc of losers) doomed.add(doc);
  }

  return doomed.size === 0
    ? content
    : content.filter((doc) => !doomed.has(doc));
}

/** What the aggregation expression `"$a.b"` reads: through an array, the array
 *  of what each element holds at the rest of the path. */
function aggregatedAt(value: unknown, path: readonly string[]): unknown {
  const [field, ...rest] = path;
  if (field === undefined) return value;
  if (Array.isArray(value)) {
    return value
      .map((element) => aggregatedAt(element, path))
      .filter((element) => element !== undefined);
  }
  if (value === null || typeof value !== "object") return undefined;
  return aggregatedAt((value as Record<string, unknown>)[field], rest);
}

/** A value as `$group` tells it apart: a Date is not the string it prints as. */
function groupIdentity(value: unknown): unknown {
  if (value === undefined || value === null) return null;
  if (typeof value === "number") return ["n", String(value)];
  if (value instanceof Date) return ["d", value.getTime()];
  if (value instanceof ObjectId) return ["o", value.toHexString()];
  if (Array.isArray(value)) return ["a", ...value.map(groupIdentity)];
  if (typeof value === "object") {
    return ["e", Object.entries(value).map(([k, v]) => [k, groupIdentity(v)])];
  }
  return value;
}

/** `{ $sort: { _id: 1 } }`: numbers, then strings, then ObjectIds. */
function compareIds(a: unknown, b: unknown): number {
  const rank = (id: unknown) =>
    typeof id === "number" ? 0 : typeof id === "string" ? 1 : 2;
  if (rank(a) !== rank(b)) return rank(a) - rank(b);
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a) < String(b) ? -1 : String(a) > String(b) ? 1 : 0;
}

/** Structural equality for the JSON-shaped data these migrations deal in. */
function valuesEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || b === null || a === undefined || b === undefined) {
    return a === b;
  }
  if (a instanceof Date && b instanceof Date) {
    return a.getTime() === b.getTime();
  }
  if (typeof a !== "object" || typeof b !== "object") return false;
  if (a instanceof ObjectId || b instanceof ObjectId) {
    return a instanceof ObjectId && a.equals(b as ObjectId);
  }
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) {
      return false;
    }
    return a.every((v, i) => valuesEqual(v, b[i]));
  }
  const ao = a as Record<string, unknown>;
  const bo = b as Record<string, unknown>;
  const ak = Object.keys(ao);
  const bk = Object.keys(bo);
  if (ak.length !== bk.length) return false;
  // MongoDB compares embedded documents field by field, in order.
  return ak.every((k, i) => k === bk[i] && valuesEqual(ao[k], bo[k]));
}

/**
 * True when `cond` is a Mongo operator expression — a plain object whose keys
 * ALL begin with `$` (e.g. `{ $in: [...] }`). A plain object with non-`$` keys
 * is a nested-equality match, not an operator expression.
 */
function isOperatorExpression(cond: unknown): cond is Record<string, unknown> {
  if (cond === null || typeof cond !== "object" || Array.isArray(cond)) {
    return false;
  }
  const keys = Object.keys(cond);
  return keys.length > 0 && keys.every((k) => k.startsWith("$"));
}

/** Ordering comparison for `$gt`/`$gte`/`$lt`/`$lte`; `undefined` if incomparable.
 *  MongoDB also orders arrays and embedded documents: such an operand throws,
 *  as an operator the simulation does not implement does. */
function compareValues(a: unknown, b: unknown): number | undefined {
  if (b === null || b === undefined) {
    return a === null || a === undefined ? 0 : undefined;
  }
  if (typeof a === "boolean" && typeof b === "boolean") {
    return Number(a) - Number(b);
  }
  if (a instanceof ObjectId && b instanceof ObjectId) {
    return a.toHexString() < b.toHexString() ? -1 : a.equals(b) ? 0 : 1;
  }
  if (typeof a === "number" && typeof b === "number") return a - b;
  if (typeof a === "string" && typeof b === "string") {
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (a instanceof Date && b instanceof Date) {
    return a.getTime() - b.getTime();
  }
  return undefined;
}

/** The values a dotted path reaches, walking into arrays the way MongoDB
 *  does: a missing field yields `undefined`, which `null` matches, while an
 *  array holding no document yields nothing at all, which it does not. */
function valuesAtPath(doc: Record<string, unknown>, path: string): unknown[] {
  let current: unknown[] = [doc];
  for (const part of path.split(".")) {
    const next: unknown[] = [];
    for (const value of current) {
      if (Array.isArray(value) && !/^\d+$/.test(part)) {
        for (const element of value) {
          if (
            element !== null &&
            typeof element === "object" &&
            !Array.isArray(element)
          ) {
            next.push((element as Record<string, unknown>)[part]);
          }
        }
      } else if (value !== null && typeof value === "object") {
        next.push((value as Record<string, unknown>)[part]);
      } else {
        next.push(undefined);
      }
    }
    current = next;
  }
  return current;
}

/** MongoDB equality: `null` also matches a missing field, and a scalar
 *  matches an array holding it. */
function equalityMatches(fieldValue: unknown, operand: unknown): boolean {
  // The driver sends an undefined operand as null.
  if (operand === null || operand === undefined) {
    if (fieldValue === null || fieldValue === undefined) return true;
    return Array.isArray(fieldValue) && fieldValue.includes(null);
  }
  if (operand instanceof RegExp) {
    const elements = Array.isArray(fieldValue) ? fieldValue : [fieldValue];
    return elements.some(
      (element) =>
        typeof element === "string" && element.search(operand) !== -1,
    );
  }
  if (valuesEqual(fieldValue, operand)) return true;
  return (
    Array.isArray(fieldValue) &&
    fieldValue.some((element) => valuesEqual(element, operand))
  );
}

function orderingMatches(
  fieldValue: unknown,
  operand: unknown,
  accept: (comparison: number) => boolean,
): boolean {
  if (
    Array.isArray(operand) ||
    (typeof operand === "object" &&
      operand !== null &&
      !(operand instanceof Date) &&
      !(operand instanceof ObjectId))
  ) {
    throw new Error(
      "Ordering against an array or an embedded document is not supported in simulation (memory applier)",
    );
  }
  const elements = Array.isArray(fieldValue) ? fieldValue : [fieldValue];
  return elements.some((element) => {
    const c = compareValues(element, operand);
    return c !== undefined && accept(c);
  });
}

function requireArrayOperand(op: string, operand: unknown): unknown[] {
  if (!Array.isArray(operand)) {
    throw new Error(`Operator "${op}" needs an array operand`);
  }
  return operand;
}

/**
 * Apply a single field-level operator to every value the path reaches. THROWS
 * on any `$`-operator the simulation does not implement — failing loud rather
 * than silently matching nothing (which would let a dry-run disagree with
 * production).
 */
function applyOperator(
  candidates: unknown[],
  op: string,
  operand: unknown,
): boolean {
  const anyEqual = (value: unknown) =>
    candidates.some((c) => equalityMatches(c, value));
  switch (op) {
    case "$eq":
      return anyEqual(operand);
    case "$ne":
      return !anyEqual(operand);
    case "$in":
      return requireArrayOperand(op, operand).some(anyEqual);
    case "$nin":
      return !requireArrayOperand(op, operand).some(anyEqual);
    case "$gt":
      return candidates.some((c) => orderingMatches(c, operand, (n) => n > 0));
    case "$gte":
      return candidates.some((c) => orderingMatches(c, operand, (n) => n >= 0));
    case "$lt":
      return candidates.some((c) => orderingMatches(c, operand, (n) => n < 0));
    case "$lte":
      return candidates.some((c) => orderingMatches(c, operand, (n) => n <= 0));
    case "$exists":
      return candidates.some((c) => c !== undefined) === Boolean(operand);
    default:
      throw new Error(
        `Operator "${op}" is not supported in simulation (memory applier). ` +
          `Supported operators: ${SUPPORTED_OPERATORS}.`,
      );
  }
}

/**
 * Match a document against an in-memory `where` filter with Mongo-like
 * semantics: nested dot-paths (through arrays), array-element and
 * null-matches-missing equality, and the common field operators ($eq, $ne,
 * $in, $nin, $gt, $gte, $lt, $lte, $exists). Any other `$`-operator —
 * including a top-level logical operator such as `$and`/`$or` — throws, so
 * the simulation never silently disagrees with what the real database would
 * move or delete.
 */
function matchesWhere(
  doc: Record<string, unknown>,
  where?: Record<string, unknown>,
): boolean {
  if (!where) return true;
  return Object.entries(where).every(([key, condition]) => {
    if (key.startsWith("$")) {
      throw new Error(
        `Operator "${key}" is not supported in simulation (memory applier). ` +
          `Supported field operators: ${SUPPORTED_OPERATORS}.`,
      );
    }
    const candidates = valuesAtPath(doc, key);
    if (isOperatorExpression(condition)) {
      return Object.entries(condition).every(([op, operand]) =>
        applyOperator(candidates, op, operand),
      );
    }
    return applyOperator(candidates, "$eq", condition);
  });
}

/** The sibling documents a scoped transform reads, by scope then by type,
 *  taken from the simulated content the way the MongoDB applier reads them
 *  from the collection. */
function siblingsOf(
  content: readonly Record<string, unknown>[],
  reads: readonly string[] | undefined,
  walks: (doc: Record<string, unknown>) => boolean,
): ReadonlyMap<
  string,
  Readonly<Record<string, readonly Record<string, unknown>[]>>
> {
  const out = new Map<string, Record<string, Record<string, unknown>[]>>();
  if (!reads || reads.length === 0) return out;
  const wanted = new Set(reads);
  for (const doc of content) {
    const scope = doc._scope;
    const type = doc._type;
    if (
      typeof scope !== "string" ||
      typeof type !== "string" ||
      !wanted.has(type)
    )
      continue;
    const byType = out.get(scope) ?? {};
    (byType[type] ??= []).push(doc);
    out.set(scope, byType);
  }
  const walked = new Set(
    content.filter(walks).map((doc) => doc._scope as string),
  );
  for (const scope of walked) {
    for (const type of reads) {
      if ((out.get(scope)?.[type]?.length ?? 0) > SIBLING_READ_CAP) {
        throw siblingReadOverCap(type, scope);
      }
    }
  }
  return out;
}

function scopeOf(
  doc: Record<string, unknown>,
  siblings: ReadonlyMap<
    string,
    Readonly<Record<string, readonly Record<string, unknown>[]>>
  >,
  found: TransformLookupResults = NO_LOOKUPS,
): TransformScope {
  const scope = typeof doc._scope === "string" ? doc._scope : undefined;
  return {
    scope,
    siblings: (scope !== undefined ? siblings.get(scope) : undefined) ?? {},
    found,
  };
}

/** What each walked document's lookups match, keyed by the document itself.
 *  A key that cannot be computed throws, as a failing `up` does here. */
function lookupsOf(
  state: DatabaseState,
  content: readonly Record<string, unknown>[],
  lookups: readonly TransformLookup[] | undefined,
  walks: (doc: Record<string, unknown>) => boolean,
): ReadonlyMap<Record<string, unknown>, TransformLookupResults> {
  const walked = content.filter(walks);
  const looked = resolveLookupsInMemory(
    walked,
    lookups,
    (name) => locatePhysical(state, name)?.content ?? [],
  );
  const failed = looked.find((entry) => entry.error)?.error;
  if (failed) throw failed;
  return new Map(walked.map((doc, i) => [doc, looked[i].found]));
}

export function createMemoryApplier(migration: MigrationDefinition) {
  const migrationId = migration?.id ?? "unknown";
  const context = createDeterministicTransformContext(migrationId);

  /**
   * Resolve the `_id` for a seed document: honour an explicit `_id`,
   * otherwise derive a deterministic one so apply/reverse agree.
   */
  function seedId(
    doc: Record<string, unknown>,
    schemaIdField: unknown,
    fallbackPrefix: string,
    opSignature: string,
    docIndex: number,
  ): string {
    return resolveSeedId(
      doc,
      schemaIdField,
      fallbackPrefix,
      migrationId,
      opSignature,
      docIndex,
    );
  }

  /** Move a physical collection across whichever bucket currently holds it. */
  function renamePhysical(
    state: DatabaseState,
    from: string,
    to: string,
    dropTarget: boolean,
  ): DatabaseState {
    const source = PHYSICAL_BUCKETS.find((bucket) => state[bucket][from]);
    if (!source) {
      throw new Error(`Cannot rename: collection ${from} does not exist`);
    }
    if (locatePhysical(state, to)) {
      if (!dropTarget) {
        throw new Error(
          `Cannot rename ${from}: target collection ${to} already exists`,
        );
      }
      dropPhysical(state, to);
    }
    const bucket: Record<string, unknown> = state[source];
    bucket[to] = bucket[from];
    delete bucket[from];
    return state;
  }

  const migrations: {
    [K in MigrationRule["type"]]: {
      apply: (
        state: DatabaseState,
        operation: Extract<MigrationRule, { type: K }>,
      ) => DatabaseState | Promise<DatabaseState>;
      reverse: (
        state: DatabaseState,
        operation: Extract<MigrationRule, { type: K }>,
      ) => DatabaseState | Promise<DatabaseState>;
    };
  } = {
    create_collection: {
      apply: (state, operation) => {
        state.collections[operation.collectionName] ??= { content: [] };
        return state;
      },
      reverse: (state, operation) => {
        delete state.collections[operation.collectionName];
        return state;
      },
    },
    rename_collection: {
      apply: (state, operation) =>
        renamePhysical(
          state,
          operation.from,
          operation.to,
          operation.dropTarget ?? false,
        ),
      reverse: (state, operation) =>
        renamePhysical(state, operation.to, operation.from, false),
    },
    create_multicollection: {
      apply: (state, operation) => {
        state.multiCollections[operation.collectionName] ??= { content: [] };
        return state;
      },
      reverse: (state, operation) => {
        delete state.multiCollections[operation.collectionName];
        return state;
      },
    },
    create_multimodel_instance: {
      apply: (state, operation) => {
        state.multiModels[operation.collectionName] ??= {
          modelType: operation.modelType,
          content: [],
        };
        return state;
      },
      reverse: (state, operation) => {
        delete state.multiModels[operation.collectionName];
        return state;
      },
    },
    mark_as_multimodel: {
      apply: (state, operation) => {
        const name = operation.collectionName;
        if (state.multiModels[name]) {
          throw new Error(
            `Collection ${name} is already marked as multi-model`,
          );
        }
        if (!migration.schemas.multiModels?.[operation.modelType]) {
          throw new Error(
            `Model type ${operation.modelType} not found in migration schemas`,
          );
        }
        const source = PHYSICAL_BUCKETS.find((bucket) => state[bucket][name]);
        if (!source) {
          state.multiModels[name] = {
            modelType: operation.modelType,
            content: [],
          };
          return state;
        }
        state.multiModels[name] = {
          modelType: operation.modelType,
          content: state[source][name].content,
        };
        delete state[source][name];
        return state;
      },
      reverse: (state, operation) => {
        const multiModel = state.multiModels[operation.collectionName];
        if (multiModel) {
          state.collections[operation.collectionName] = {
            content: multiModel.content,
          };
          delete state.multiModels[operation.collectionName];
        }
        return state;
      },
    },
    seed_collection: {
      apply: (state, operation) => {
        const collection = state.collections[operation.collectionName];
        if (!collection) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        const sig = operation.collectionName;
        upsertById(
          collection.content,
          operation.documents.map((doc: unknown, i) => {
            const typedDoc = doc as Record<string, unknown>;
            const _id = seedId(typedDoc, operation.schema._id, "", sig, i);
            return {
              ...parsedSeed(
                operation.schema,
                { ...typedDoc, _id },
                `collection "${operation.collectionName}"`,
              ),
              _id,
            };
          }),
        );
        return state;
      },
      reverse: (state, operation) => {
        const collection = state.collections[operation.collectionName];
        if (!collection) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        const sig = operation.collectionName;
        // Recompute the exact ids that were inserted, then filter them out.
        const seededIds = new Set(
          operation.documents.map((doc: unknown, i) =>
            seedId(
              doc as Record<string, unknown>,
              operation.schema._id,
              "",
              sig,
              i,
            ),
          ),
        );
        collection.content = collection.content.filter(
          (doc) => !seededIds.has(String(doc._id)),
        );
        return state;
      },
    },
    seed_multicollection_type: {
      apply: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const sig = `${operation.collectionName}:${operation.documentType}`;
        upsertById(
          multiCollection.content,
          operation.documents.map((doc: unknown, i) => {
            const typedDoc = doc as Record<string, unknown>;
            const _id = seedId(
              typedDoc,
              operation.schema._id,
              operation.documentType,
              sig,
              i,
            );
            return {
              ...parsedSeed(
                {
                  _type: v.literal(operation.documentType),
                  ...operation.schema,
                },
                { ...typedDoc, _id, _type: operation.documentType },
                `multi-collection "${operation.collectionName}" type "${operation.documentType}"`,
              ),
              _id,
            };
          }),
        );
        return state;
      },
      reverse: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const sig = `${operation.collectionName}:${operation.documentType}`;
        const seededIds = new Set(
          operation.documents.map((doc: unknown, i) =>
            seedId(
              doc as Record<string, unknown>,
              operation.schema._id,
              operation.documentType,
              sig,
              i,
            ),
          ),
        );
        multiCollection.content = multiCollection.content.filter(
          (doc) => !seededIds.has(String(doc._id)),
        );
        return state;
      },
    },
    seed_multimodel_instance_type: {
      apply: (state, operation) => {
        const multiCollection = state.multiModels[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        const sig = `${operation.collectionName}:${operation.modelType}:${operation.documentType}`;
        upsertById(
          multiCollection.content,
          operation.documents.map((doc: unknown, i) => {
            const typedDoc = doc as Record<string, unknown>;
            const _id = seedId(
              typedDoc,
              operation.schema._id,
              operation.documentType,
              sig,
              i,
            );
            return {
              ...parsedSeed(
                {
                  _type: v.literal(operation.documentType),
                  ...operation.schema,
                },
                { ...typedDoc, _id, _type: operation.documentType },
                `multi-model instance "${operation.collectionName}" type "${operation.documentType}"`,
              ),
              _id,
            };
          }),
        );
        return state;
      },
      reverse: (state, operation) => {
        const multiCollection = state.multiModels[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        const sig = `${operation.collectionName}:${operation.modelType}:${operation.documentType}`;
        const seededIds = new Set(
          operation.documents.map((doc: unknown, i) =>
            seedId(
              doc as Record<string, unknown>,
              operation.schema._id,
              operation.documentType,
              sig,
              i,
            ),
          ),
        );
        multiCollection.content = multiCollection.content.filter(
          (doc) => !seededIds.has(String(doc._id)),
        );
        return state;
      },
    },
    seed_multimodel_instances_type: {
      apply: (state, operation) => {
        const modelType = operation.modelType;
        const sig = `${operation.modelType}:${operation.documentType}`;
        for (const [_instanceName, instance] of Object.entries(
          state.multiModels,
        )) {
          if (instance.modelType === modelType) {
            upsertById(
              instance.content,
              operation.documents.map((doc: unknown, i) => {
                const typedDoc = doc as Record<string, unknown>;
                return {
                  ...typedDoc,
                  _id: seedId(
                    typedDoc,
                    operation.schema._id,
                    operation.documentType,
                    sig,
                    i,
                  ),
                  _type: operation.documentType,
                };
              }),
            );
          }
        }
        return state;
      },
      reverse: (state, operation) => {
        const modelType = operation.modelType;
        const sig = `${operation.modelType}:${operation.documentType}`;
        const seededIds = new Set(
          operation.documents.map((doc: unknown, i) =>
            seedId(
              doc as Record<string, unknown>,
              operation.schema._id,
              operation.documentType,
              sig,
              i,
            ),
          ),
        );
        for (const [_instanceName, instance] of Object.entries(
          state.multiModels,
        )) {
          if (instance.modelType === modelType) {
            instance.content = instance.content.filter(
              (doc) => !seededIds.has(String(doc._id)),
            );
          }
        }
        return state;
      },
    },
    transform_collection: {
      apply: (state, operation) => {
        const collection = state.collections[operation.collectionName];
        if (!collection) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        collection.content = collection.content.map((doc) =>
          replacement(doc, (given) => operation.up(given, context)),
        );
        return state;
      },
      reverse: (state, operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        const collection = state.collections[operation.collectionName];
        if (!collection) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        collection.content = collection.content.map((doc) =>
          replacement(doc, (given) => operation.down(given, context)),
        );
        return state;
      },
    },
    transform_multicollection_type: {
      apply: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        multiCollection.content = multiCollection.content.map((doc) => {
          if (doc._type === operation.documentType) {
            return replacement(doc, (given) => operation.up(given, context));
          }
          return doc;
        });
        return state;
      },
      reverse: (state, operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        multiCollection.content = multiCollection.content.map((doc) => {
          if (doc._type === operation.documentType) {
            return replacement(doc, (given) => operation.down(given, context));
          }
          return doc;
        });
        return state;
      },
    },
    transform_multimodel_instance_type: {
      apply: (state, operation) => {
        const multiCollection = state.multiModels[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        multiCollection.content = multiCollection.content.map((doc) => {
          if (doc._type === operation.documentType) {
            return replacement(doc, (given) => operation.up(given, context));
          }
          return doc;
        });
        return state;
      },
      reverse: (state, operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        const multiCollection = state.multiModels[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        multiCollection.content = multiCollection.content.map((doc) => {
          if (doc._type === operation.documentType) {
            return replacement(doc, (given) => operation.down(given, context));
          }
          return doc;
        });
        return state;
      },
    },
    transform_multimodel_instances_type: {
      apply: (state, operation) => {
        const modelType = operation.modelType;
        for (const [_instanceName, instance] of Object.entries(
          state.multiModels,
        )) {
          if (instance.modelType === modelType) {
            instance.content = instance.content.map((doc) => {
              if (doc._type === operation.documentType) {
                return replacement(doc, (given) =>
                  operation.up(given, context),
                );
              }
              return doc;
            });
          }
        }
        return state;
      },
      reverse: (state, operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        const modelType = operation.modelType;
        for (const [_instanceName, instance] of Object.entries(
          state.multiModels,
        )) {
          if (instance.modelType === modelType) {
            instance.content = instance.content.map((doc) => {
              if (doc._type === operation.documentType) {
                return replacement(doc, (given) =>
                  operation.down(given, context),
                );
              }
              return doc;
            });
          }
        }
        return state;
      },
    },
    flow: {
      apply: (state, operation) => {
        const src = resolveStateCollection(state, operation.from.collection);
        if (!src) {
          throw new Error(
            `Flow source collection ${operation.from.collection} does not exist`,
          );
        }
        const tgt = resolveStateCollection(state, operation.into.collection);
        if (!tgt) {
          throw new Error(
            `Flow target collection ${operation.into.collection} does not exist`,
          );
        }

        const prefix = extractIdPrefix(operation.targetIdSchema, "");
        const matched = src.content.filter((doc) =>
          matchesWhere(doc, operation.from.where),
        );

        upsertById(
          tgt.content,
          matched.map((doc) => {
            const mapped = operation.map({ ...doc }) as Record<string, unknown>;
            mapped._id = flowTargetId(
              flowDocumentPrefix(operation.targetIsTyped, prefix, mapped),
              migrationId,
              operation.from.collection,
              doc._id,
            );
            return mapped;
          }),
        );

        if (operation.sourceDisposition === "consume") {
          src.content = src.content.filter(
            (doc) => !matchesWhere(doc, operation.from.where),
          );
        }
        return state;
      },
      reverse: (state, operation) => {
        if (operation.irreversible) {
          throw new Error(
            "Flow with source: 'consume' (move) is irreversible — cannot roll back",
          );
        }
        const src = resolveStateCollection(state, operation.from.collection);
        const tgt = resolveStateCollection(state, operation.into.collection);
        if (!src || !tgt) {
          throw new Error(`Flow collections missing for reverse`);
        }
        // Copy reverse: recompute target ids from the still-present source.
        const prefix = extractIdPrefix(operation.targetIdSchema, "");
        const targetIds = new Set(
          src.content
            .filter((doc) => matchesWhere(doc, operation.from.where))
            .map((doc) =>
              flowTargetId(
                flowDocumentPrefix(
                  operation.targetIsTyped,
                  prefix,
                  operation.map({ ...doc }) as Record<string, unknown>,
                ),
                migrationId,
                operation.from.collection,
                doc._id,
              ),
            ),
        );
        tgt.content = tgt.content.filter(
          (doc) => !targetIds.has(String(doc._id)),
        );
        return state;
      },
    },
    flow_to_scope: {
      /**
       * Simulate routing documents into a scoped multi-collection. Kept in
       * lockstep with the mongodb applier:
       * - conflicts are keyed on the target `_id` ALONE (the primary key of the
       *   single physical scoped collection), not on `(_scope, _type, _id)`;
       * - a minted target id (when `map` drops `_id`) is DETERMINISTIC, so a
       *   replay lands on the same id instead of a fresh random one;
       * - `source: "consume"` removes only the source docs that ACTUALLY landed
       *   (inserted/merged). With `onConflict: "skip"`, skipped docs never land,
       *   so the whole-source drop fast path is used only when nothing was
       *   skipped — otherwise skipped docs are left in the source.
       *
       * Skip/landed bookkeeping is tracked PER SOURCE — one instance's skipped
       * doc must not stop a sibling instance from being consumed away. The
       * mongodb applier processes each discovered source independently, so a
       * `skip` in instance A drops only A's landed docs while a clean instance B
       * is still dropped whole; the simulation mirrors that per-source decision.
       *
       * A consume takes an identical target document for the copy an interrupted
       * run left. A `keep` applied again (a C8 catch-up) under the DEFAULT
       * `onConflict: "error"` throws a conflict on its own copies: it requires
       * `onConflict: "skip"` or `"merge"`.
       */
      apply: (state, operation) => {
        const into = operation.into.collection;
        const target =
          locatePhysical(state, into) ??
          (state.scopedMultiCollections[into] = { content: [] });

        // Resolve the concrete source(s) and the docs each contributes. Each
        // source carries `dropWhole` — how to consume it when nothing was
        // skipped (drop the whole collection / instance key). `undefined` means
        // a filtered subset, where non-matching docs must survive, so a consume
        // deletes only the landed docs.
        type Item = {
          doc: Record<string, unknown>;
          ctx: {
            sourceCollection?: string;
            instanceName?: string;
            documentType?: string;
          };
          remove: () => void;
        };
        const sources: {
          srcColl: string;
          items: Item[];
          dropWhole?: () => void;
        }[] = [];
        const from = operation.from;
        if (from.kind === "collection") {
          const coll =
            from.name === into ? undefined : locatePhysical(state, from.name);
          if (coll) {
            const items: Item[] = [];
            for (const doc of [...coll.content]) {
              if (matchesWhere(doc, from.where)) {
                items.push({
                  doc,
                  ctx: { sourceCollection: from.name },
                  remove: () => {
                    coll.content = coll.content.filter((d) => d !== doc);
                  },
                });
              }
            }
            sources.push({
              srcColl: from.name,
              items,
              // A fully-consumed collection is removed entirely (key dropped),
              // so a drained collection no longer "exists"; a `where` is a
              // filtered subset (non-matching docs stay).
              dropWhole: from.where
                ? undefined
                : () => dropPhysical(state, from.name),
            });
          }
        } else if (from.kind === "multiModelInstances") {
          for (const [instanceName, inst] of Object.entries(
            state.multiModels,
          )) {
            if (inst.modelType !== from.model || instanceName === into)
              continue;
            // Instances are named `<model>:<id>` — same rule the mongodb
            // applier gets from `discoverMultiCollectionInstances`. Without it
            // a bare `<model>` registry entry reads as an instance, and its
            // name becomes a `_scope` value that no scope format accepts.
            if (!instanceName.startsWith(`${from.model}:`)) continue;
            const items: Item[] = [];
            for (const doc of [...inst.content]) {
              // Skip the multi-collection's internal bookkeeping docs
              // (`_information`/`_migrations`) — mongodbee plumbing, not real
              // sub-documents (mirrors the mongodb applier).
              if (
                doc._type === MULTI_COLLECTION_INFO_TYPE ||
                doc._type === MULTI_COLLECTION_MIGRATIONS_TYPE
              ) {
                continue;
              }
              items.push({
                doc,
                ctx: { instanceName },
                remove: () => {
                  inst.content = inst.content.filter((d) => d !== doc);
                },
              });
            }
            sources.push({
              srcColl: instanceName,
              items,
              // A whole instance consolidated away is dropped entirely,
              // including its bookkeeping docs (the drop is not a filtered
              // subset), so a drained instance no longer "exists".
              dropWhole: () => delete state.multiModels[instanceName],
            });
          }
        } else {
          const coll =
            from.collectionName === into
              ? undefined
              : locatePhysical(state, from.collectionName);
          if (coll) {
            const items: Item[] = [];
            for (const doc of [...coll.content]) {
              if (doc._type === from.documentType) {
                items.push({
                  doc,
                  ctx: { documentType: from.documentType },
                  remove: () => {
                    coll.content = coll.content.filter((d) => d !== doc);
                  },
                });
              }
            }
            // A single `_type` out of a shared multi-collection is a filtered
            // subset — other types must survive, so consume the landed docs only.
            sources.push({ srcColl: from.collectionName, items });
          }
        }

        const onConflict = operation.onConflict ?? "error";
        const consumes = operation.sourceDisposition === "consume";
        const written = new Set<Record<string, unknown>>();

        // Process each source INDEPENDENTLY so its skip/landed bookkeeping — and
        // therefore its consume decision — is scoped to that source, exactly as
        // the mongodb applier iterates its discovered sources.
        for (const source of sources) {
          // Removers for the source docs that actually landed in the target,
          // and whether any doc was skipped (so `consume` preserves it).
          const landedRemovers: (() => void)[] = [];
          let anySkipped = false;

          for (const { doc, ctx, remove } of source.items) {
            const scope = operation.scope(doc, ctx);
            const mapped = operation.map
              ? operation.map({ ...doc }, ctx)
              : { ...doc };
            const toType = operation.toType
              ? operation.toType(doc, ctx)
              : ((mapped._type ?? doc._type) as string);
            let id = mapped._id;
            if (id === undefined || id === null) {
              // DETERMINISTIC id (not a random UUID) so a replay lands the same
              // id — matching the mongodb applier's retry behaviour.
              id = flowScopeTargetId(
                toType,
                migrationId,
                source.srcColl,
                doc._id,
              );
            }
            const outDoc = { ...mapped, _id: id, _type: toType, _scope: scope };

            // Conflict on `_id` alone — the primary key of the physical scoped
            // collection — exactly like the mongodb applier.
            const key = idText(id);
            const idx = target.content.findIndex((d) => idText(d._id) === key);
            if (
              idx >= 0 &&
              onConflict !== "merge" &&
              consumes &&
              !written.has(target.content[idx]) &&
              isDeepStrictEqual(target.content[idx], outDoc)
            ) {
              // The copy an interrupted run left.
            } else if (idx >= 0) {
              if (onConflict === "error") {
                throw new Error(
                  `flow_to_scope: conflict on (${scope}, ${toType}, ${id})`,
                );
              }
              if (onConflict === "skip") {
                // Incoming doc dropped — it never lands, so its source stays.
                anySkipped = true;
                continue;
              }
              const merged = operation.merge
                ? operation.merge(target.content[idx], outDoc)
                : { ...target.content[idx], ...outDoc };
              target.content[idx] = {
                ...merged,
                _id: id,
                _type: toType,
                _scope: scope,
              };
            } else {
              target.content.push(outDoc);
              written.add(outDoc);
            }
            landedRemovers.push(remove);
          }

          if (consumes) {
            if (anySkipped || !source.dropWhole) {
              // Some docs were skipped (they must survive), OR the source is a
              // filtered subset (non-matching docs must survive) — remove ONLY
              // the docs that landed; everything else stays in place.
              for (const remove of landedRemovers) remove();
            } else {
              source.dropWhole();
            }
          }
        }
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error("flow_to_scope is irreversible — cannot roll back");
      },
    },
    update_indexes: {
      apply: (state) => {
        // Indexes are not modeled in this in-memory representation
        return state;
      },
      reverse: (state) => {
        // Indexes are not modeled in this in-memory representation
        return state;
      },
    },
    delete_multicollection_type: {
      apply: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        // Remove all documents of this type
        multiCollection.content = multiCollection.content.filter(
          (doc) => doc._type !== operation.documentType,
        );
        return state;
      },
      reverse: (_state, _operation) => {
        // Cannot restore deleted documents - this is irreversible
        throw new Error(
          `Cannot reverse delete_multicollection_type: operation is irreversible`,
        );
      },
    },
    delete_multicollection_documents: {
      apply: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        multiCollection.content = multiCollection.content.filter(
          (doc) =>
            doc._type !== operation.documentType ||
            !matchesWhere(doc, operation.where),
        );
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse delete_multicollection_documents: operation is irreversible`,
        );
      },
    },
    delete_collection_documents: {
      apply: (state, operation) => {
        const collection = state.collections[operation.collectionName];
        if (!collection) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        collection.content = collection.content.filter(
          (doc) => !matchesWhere(doc, operation.where),
        );
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse delete_collection_documents: operation is irreversible`,
        );
      },
    },
    delete_multimodel_instance_documents: {
      apply: (state, operation) => {
        const instance = state.multiModels[operation.collectionName];
        if (!instance) {
          throw new Error(
            `Multi-model instance ${operation.collectionName} does not exist`,
          );
        }
        instance.content = instance.content.filter(
          (doc) =>
            doc._type !== operation.documentType ||
            !matchesWhere(doc, operation.where),
        );
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse delete_multimodel_instance_documents: operation is irreversible`,
        );
      },
    },
    delete_multimodel_instances_documents: {
      apply: (state, operation) => {
        for (const instance of Object.values(state.multiModels)) {
          if (instance.modelType !== operation.modelType) continue;
          instance.content = instance.content.filter(
            (doc) =>
              doc._type !== operation.documentType ||
              !matchesWhere(doc, operation.where),
          );
        }
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse delete_multimodel_instances_documents: operation is irreversible`,
        );
      },
    },
    delete_scoped_multicollection_documents: {
      apply: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const scopeSet =
          operation.scopeFilter && operation.scopeFilter.length > 0
            ? new Set(operation.scopeFilter)
            : null;
        coll.content = coll.content.filter(
          (doc) =>
            doc._type !== operation.documentType ||
            (scopeSet !== null && !scopeSet.has(doc._scope as string)) ||
            !matchesWhere(doc, operation.where),
        );
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse delete_scoped_multicollection_documents: operation is irreversible`,
        );
      },
    },
    dedupe_collection_documents: {
      apply: (state, operation) => {
        const collection = state.collections[operation.collectionName];
        if (!collection) {
          throw new Error(
            `Collection ${operation.collectionName} does not exist`,
          );
        }
        collection.content = dedupeContent(collection.content, {
          by: operation.by,
          keep: operation.keep,
          candidate: (doc) =>
            operation.where === undefined || matchesWhere(doc, operation.where),
          groupPrefix: () => "",
        });
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse dedupe_collection_documents: operation is irreversible`,
        );
      },
    },
    dedupe_multicollection_documents: {
      apply: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        multiCollection.content = dedupeContent(multiCollection.content, {
          by: operation.by,
          keep: operation.keep,
          candidate: (doc) =>
            doc._type === operation.documentType &&
            (operation.where === undefined ||
              matchesWhere(doc, operation.where)),
          groupPrefix: () => "",
        });
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse dedupe_multicollection_documents: operation is irreversible`,
        );
      },
    },
    dedupe_scoped_multicollection_documents: {
      apply: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const scopeSet =
          operation.scopeFilter && operation.scopeFilter.length > 0
            ? new Set(operation.scopeFilter)
            : null;
        coll.content = dedupeContent(coll.content, {
          by: operation.by,
          keep: operation.keep,
          candidate: (doc) =>
            doc._type === operation.documentType &&
            (scopeSet === null || scopeSet.has(doc._scope as string)) &&
            (operation.where === undefined ||
              matchesWhere(doc, operation.where)),
          groupPrefix: (doc) => String(doc._scope),
        });
        return state;
      },
      reverse: (_state, _operation) => {
        throw new Error(
          `Cannot reverse dedupe_scoped_multicollection_documents: operation is irreversible`,
        );
      },
    },
    delete_multimodel_instances_type: {
      apply: (state, operation) => {
        const modelType = operation.modelType;
        for (const [_instanceName, instance] of Object.entries(
          state.multiModels,
        )) {
          if (instance.modelType === modelType) {
            // Remove all documents of this type from this instance
            instance.content = instance.content.filter(
              (doc) => doc._type !== operation.documentType,
            );
          }
        }
        return state;
      },
      reverse: (_state, _operation) => {
        // Cannot restore deleted documents - this is irreversible
        throw new Error(
          `Cannot reverse delete_multimodel_instances_type: operation is irreversible`,
        );
      },
    },
    delete_scoped_multicollection_type: {
      apply: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        // One physical collection holds every scope: dropping the type is a
        // single filter across all scopes.
        coll.content = coll.content.filter(
          (doc) => doc._type !== operation.documentType,
        );
        return state;
      },
      reverse: (_state, _operation) => {
        // Cannot restore deleted documents - this is irreversible
        throw new Error(
          `Cannot reverse delete_scoped_multicollection_type: operation is irreversible`,
        );
      },
    },
    move_scoped_multicollection_type: {
      apply: (state, operation) =>
        moveScopedType(
          state,
          operation.collectionName,
          operation.into.collection,
          operation.documentType,
        ),
      reverse: (state, operation) =>
        moveScopedType(
          state,
          operation.into.collection,
          operation.collectionName,
          operation.documentType,
        ),
    },
    rename_multicollection_type: {
      apply: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        // Rename all documents from oldTypeName to newTypeName
        multiCollection.content = multiCollection.content.map((doc) => {
          if (doc._type === operation.oldTypeName) {
            return { ...doc, _type: operation.newTypeName };
          }
          return doc;
        });
        return state;
      },
      reverse: (state, operation) => {
        const multiCollection =
          state.multiCollections[operation.collectionName];
        if (!multiCollection) {
          throw new Error(
            `Multi-collection ${operation.collectionName} does not exist`,
          );
        }
        // Reverse: rename from newTypeName back to oldTypeName
        multiCollection.content = multiCollection.content.map((doc) => {
          if (doc._type === operation.newTypeName) {
            return { ...doc, _type: operation.oldTypeName };
          }
          return doc;
        });
        return state;
      },
    },
    create_scoped_multicollection: {
      apply: (state, operation) => {
        state.scopedMultiCollections[operation.collectionName] ??= {
          content: [],
        };
        return state;
      },
      reverse: (state, operation) => {
        delete state.scopedMultiCollections[operation.collectionName];
        return state;
      },
    },
    // A time series collection has no simulated content: its measurements
    // are never seeded nor transformed by a migration, so there is nothing
    // for a later operation to read. Only the name is checked.
    create_timeseries_collection: {
      apply: (state, operation) => {
        if (locatePhysical(state, operation.collectionName)) {
          throw new Error(
            `Cannot create time series collection ${operation.collectionName}: a collection of another kind already has this name, and MongoDB cannot convert it`,
          );
        }
        return state;
      },
      reverse: (state) => state,
    },
    update_timeseries_options: {
      apply: (state) => state,
      reverse: (state) => state,
    },
    seed_scoped_multicollection_type: {
      apply: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const sig = `${operation.collectionName}:${operation.scope}:${operation.documentType}`;
        upsertById(
          coll.content,
          operation.documents.map((doc: unknown, i) => {
            const typedDoc = doc as Record<string, unknown>;
            const _id = seedId(
              typedDoc,
              operation.schema._id,
              operation.documentType,
              sig,
              i,
            );
            return {
              ...parsedSeed(
                operation.schema,
                { ...typedDoc, _id },
                `scoped multi-collection "${operation.collectionName}" type "${operation.documentType}"`,
              ),
              _id,
              _type: operation.documentType,
              _scope: operation.scope,
            };
          }),
        );
        return state;
      },
      reverse: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const sig = `${operation.collectionName}:${operation.scope}:${operation.documentType}`;
        const seededIds = new Set(
          operation.documents.map((doc: unknown, i) =>
            seedId(
              doc as Record<string, unknown>,
              operation.schema._id,
              operation.documentType,
              sig,
              i,
            ),
          ),
        );
        coll.content = coll.content.filter(
          (doc) => !seededIds.has(String(doc._id)),
        );
        return state;
      },
    },
    apply_computed_scoped_multicollection_type: {
      apply: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const field = migrationComputedField(
          migration,
          operation.documentType,
          operation.field,
        );
        const documentsAt = (location: ComputedLocation) =>
          (
            resolveStateCollection(state, location.collection)?.content ?? []
          ).filter(
            (doc) =>
              location.kind === "collection" || doc._type === location.type,
          );
        const truth = computeTruthFromDocuments(
          field,
          toSubjects(
            coll.content.filter((doc) => doc._type === operation.documentType),
          ),
          documentsAt(field.source),
          field.far ? documentsAt(field.far) : [],
        );
        coll.content = coll.content.map((doc) =>
          doc._type === operation.documentType
            ? withComputedRevisionBumped(
                withComputedValue(doc, field.name, truth.get(String(doc._id))),
              )
            : doc,
        );
        return state;
      },
      reverse: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const keepRoot = parentDeclaresComputed(
          migration,
          operation.documentType,
        );
        coll.content = coll.content.map((doc) =>
          doc._type === operation.documentType
            ? withoutComputedValue(doc, operation.field, keepRoot)
            : doc,
        );
        return state;
      },
    },
    transform_scoped_multicollection_type: {
      apply: (state, operation) => {
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const scopeSet =
          operation.scopeFilter && operation.scopeFilter.length > 0
            ? new Set(operation.scopeFilter)
            : null;
        const walks = (doc: Record<string, unknown>) =>
          doc._type === operation.documentType &&
          (!scopeSet || scopeSet.has(doc._scope as string));
        const siblings = siblingsOf(coll.content, operation.reads, walks);
        const found = lookupsOf(state, coll.content, operation.lookups, walks);
        coll.content = coll.content.map((doc) => {
          if (walks(doc)) {
            const { _id } = doc;
            return {
              ...operation.up(
                doc as Record<string, unknown>,
                withTransformScope(
                  context,
                  scopeOf(doc, siblings, found.get(doc)),
                ),
              ),
              _type: doc._type,
              _scope: doc._scope,
              _id,
            };
          }
          return doc;
        });
        return state;
      },
      reverse: (state, operation) => {
        if (operation.irreversible) {
          throw new Error(`Operation is irreversible`);
        }
        const coll = state.scopedMultiCollections[operation.collectionName];
        if (!coll) {
          throw new Error(
            `Scoped multi-collection ${operation.collectionName} does not exist`,
          );
        }
        const scopeSet =
          operation.scopeFilter && operation.scopeFilter.length > 0
            ? new Set(operation.scopeFilter)
            : null;
        const walks = (doc: Record<string, unknown>) =>
          doc._type === operation.documentType &&
          (!scopeSet || scopeSet.has(doc._scope as string));
        const siblings = siblingsOf(coll.content, operation.reads, walks);
        const found = lookupsOf(state, coll.content, operation.lookups, walks);
        coll.content = coll.content.map((doc) => {
          if (walks(doc)) {
            const { _id } = doc;
            return {
              ...operation.down(
                doc as Record<string, unknown>,
                withTransformScope(
                  context,
                  scopeOf(doc, siblings, found.get(doc)),
                ),
              ),
              _type: doc._type,
              _scope: doc._scope,
              _id,
            };
          }
          return doc;
        });
        return state;
      },
    },
    rename_multimodel_instances_type: {
      apply: (state, operation) => {
        const modelType = operation.modelType;
        const oldTypePrefix = `${operation.oldTypeName}:`;
        const newTypePrefix = `${operation.newTypeName}:`;

        for (const [instanceName, instance] of Object.entries(
          state.multiModels,
        )) {
          if (instance.modelType === modelType) {
            // Rename all documents from oldTypeName to newTypeName
            // Also update _id if it starts with "oldTypeName:"
            instance.content = instance.content.map((doc) => {
              if (doc._type === operation.oldTypeName) {
                const oldId = doc._id;
                let newId = oldId;

                // If _id is a string starting with "oldTypeName:", replace the prefix
                if (
                  typeof oldId === "string" &&
                  oldId.startsWith(oldTypePrefix)
                ) {
                  newId = newTypePrefix + oldId.slice(oldTypePrefix.length);
                }

                return { ...doc, _type: operation.newTypeName, _id: newId };
              }
              return doc;
            });
            refuseTakenIds(instance.content, instanceName);
          }
        }
        return state;
      },
      reverse: (state, operation) => {
        const modelType = operation.modelType;
        const oldTypePrefix = `${operation.oldTypeName}:`;
        const newTypePrefix = `${operation.newTypeName}:`;

        for (const [instanceName, instance] of Object.entries(
          state.multiModels,
        )) {
          if (instance.modelType === modelType) {
            // Reverse: rename from newTypeName back to oldTypeName
            // Also restore _id prefix if it starts with "newTypeName:"
            instance.content = instance.content.map((doc) => {
              if (doc._type === operation.newTypeName) {
                const currentId = doc._id;
                let restoredId = currentId;

                // If _id is a string starting with "newTypeName:", replace the prefix back
                if (
                  typeof currentId === "string" &&
                  currentId.startsWith(newTypePrefix)
                ) {
                  restoredId =
                    oldTypePrefix + currentId.slice(newTypePrefix.length);
                }

                return {
                  ...doc,
                  _type: operation.oldTypeName,
                  _id: restoredId,
                };
              }
              return doc;
            });
            refuseTakenIds(instance.content, instanceName);
          }
        }
        return state;
      },
    },
  };

  async function applyOperation(
    state: DatabaseState,
    operation: MigrationRule,
  ): Promise<DatabaseState> {
    const handler = migrations[operation.type]?.apply;
    if (!handler) {
      throw new Error(`No handler for operation type: ${operation.type}`);
    }
    // Type assertion is safe here because we're dispatching to the correct handler based on operation.type
    return await handler(state, operation as any);
  }

  async function reverseOperation(
    state: DatabaseState,
    operation: MigrationRule,
  ): Promise<DatabaseState> {
    const handler = migrations[operation.type]?.reverse;
    if (!handler) {
      throw new Error(
        `No reverse handler for operation type: ${operation.type}`,
      );
    }
    // Type assertion is safe here because we're dispatching to the correct handler based on operation.type
    return await handler(state, operation as any);
  }

  /**
   * Applies a complete migration (all operations)
   *
   * For memory applier, there's no schema synchronization needed since
   * this is just an in-memory simulation.
   *
   * @param state - Current database state
   * @param operations - Array of migration operations to apply
   * @param direction - 'up' for forward migration, 'down' for rollback
   * @returns Updated database state
   */
  async function applyMigration(
    state: DatabaseState,
    operations: MigrationRule[],
    direction: "up" | "down",
  ): Promise<DatabaseState> {
    let currentState = state;

    // Pre-scan: refuse to roll back if any operation is irreversible, BEFORE
    // mutating anything — otherwise we'd leave a partial rollback behind.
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

    // Rollback undoes operations in LIFO order — reverse the list for 'down'
    // so e.g. a `seed` is undone before the `create_collection` it depends on.
    const ordered =
      direction === "down" ? [...operations].reverse() : operations;

    for (const operation of ordered) {
      if (direction === "up") {
        currentState = await applyOperation(currentState, operation);
      } else {
        currentState = await reverseOperation(currentState, operation);
      }
    }

    // No synchronization needed for memory applier
    return currentState;
  }

  return {
    applyOperation,
    reverseOperation,
    applyMigration,
  };
}
