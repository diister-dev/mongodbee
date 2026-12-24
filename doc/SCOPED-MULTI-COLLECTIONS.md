# Scoped Multi-Collections

## Overview

A **scoped multi-collection** is a
[MultiCollection](../README.md#multi-collection-api) partitioned by a
discriminator key — a `_scope` value such as `tenantId` or `expositionId`. Every
scope lives in a **single physical MongoDB collection**; the API layers
scope-bound views on top of it so a query can never accidentally cross a scope
boundary. Scope safety is enforced _by construction_: you narrow to a scope with
`.scope(id)`, and every read, write, aggregation and paginated query issued
through that view is automatically constrained to it.

Each stored document carries three reserved meta fields injected by the library:

- `_id` — the document identifier (auto-minted as `type:<ulid>` when omitted)
- `_type` — the document-type discriminator (as in a plain multi-collection)
- `_scope` — the partition discriminator

`_scope` and `_type` are **reserved**: they cannot appear in your type field
schemas, and they cannot be passed to `insertOne` / `insertMany` / `updateOne`
(the view injects them for you).

This document covers the parts of the API that need more than the quickstart in
the [README](../README.md#-scoped-multi-collections). For a general
introduction, start there.

## `insertOneReturning` / `insertManyReturning` — insert without reading back

Both insert like `insertOne` / `insertMany` and return the documents as
`getById` reads them: the document that was written, after the insert schema
(defaults, transforms) and the sanitizer, parsed with the stored schema. No
read reaches MongoDB, which removes the usual `insertOne` then `getById` pair.
`insertManyReturning` keeps the input order.

A type with computed fields is the exception: its computed values are filled
by the maintained write, so the documents are read back with one `$in` read
per call. `collection` and `multiCollection` have the same two methods.

## `findProject` — partial, unvalidated projected reads

`findProject` is a **distinct method**, not a flag on `find`, because its result
contract is fundamentally different:

```typescript
findProject<K, P>(
  type: K,
  fields: readonly P[],
  filter?: Filter,
  options?: FindOptions,
): Promise<Pick<Doc, P | "_id" | "_type" | "_scope">[]>
```

- **Partial**: only the fields you list are returned, plus the meta fields
  (`_id`, `_type`, `_scope`) which are always kept so a projected document stays
  identifiable. A field may be a dot path (`"lifecycle.phase"`, `"lines.sku"`
  across an array); the row then has the nested shape
  (`{ lifecycle: { phase } }`).
- **Unvalidated**: projected documents are returned _raw_. Validating a subset
  of fields against the full type schema would reject the omitted ones, so
  `findProject` deliberately skips the per-document parse. Schema transforms are
  **not** applied.

Because it skips validation and returns fewer fields, `findProject` cuts BSON
deserialization — the dominant cost of a large read — and is roughly **2.3×
faster** than a full validated `find`. Reach for it when you need a handful of
fields from many documents (list views, pickers, export projections):

```typescript
const rows = await catalog
  .scope("exposition:abc123")
  .findProject("artwork", ["title", "year"]);
// rows: { _id, _type, _scope, title, year }[]  — partial + unvalidated
```

`findProject` is available on the single-scope view (`.scope(id)`) and on the
read-only multi-scope views (`.scopes([...])` and `.unscoped`), and on
`multiCollection` (meta fields `_id` and `_type`). It is **not** a
`paginate` option — use `paginate`'s `pipeline` / `prepare` / `format` hooks for
projected pagination.

`find` and `findAny` refuse a `projection` option unless `validate: false`
is passed: a projected document fails validation, so it would be silently
dropped. `multiCollection.find` and `findAny` always refuse it.

## `distinct`

`distinct(type, field, filter?, options?)` returns the distinct values of a
dot path across the documents of `type`, bound to the view's scope (or scopes).
An array field contributes each of its items. `field` is typed as a path of the
type and the values as its item type; they are returned as stored, not
validated.

```typescript
const tags = await catalog.scope("exposition:abc123").distinct("artwork", "tags");
const scopes = await catalog.unscoped.distinct("artwork", "_scope");
```

## Guarded writes — `updateWhere` and `findOneAndUpdate`

`updateOne(type, id, doc)` targets one `_id` and throws on a miss. Concurrent
code usually needs more: write *only if* the document is still in the state it
was read in, move a counter forward and never back, or mint a singleton on its
first write. Doing that as read-then-write races; these two methods make the
guard part of the same atomic write, still narrowed to the bound scope.

```typescript
const inbox = catalog.scope(recipient);

// Only if still live — a miss is { matched: 0 }, not an error.
const { matched } = await inbox.updateWhere(
  "notification",
  { _id: id, supersededAt: null },
  { body },
);

// Monotonic field + singleton minted on first write.
await inbox.updateWhere("cursor", { _id: recipient }, { updatedAt: new Date() }, {
  max: { seenUpTo },
  upsert: true,
  setOnInsert: { muted: false },
});

// Take the live head, atomically, and get what it was.
const retired = await inbox.findOneAndUpdate(
  "notification",
  { groupKey, supersededAt: null },
  { supersededAt: new Date() },
  { returnDocument: "before" },
);
```

- `doc` accepts `removeField()` and the update operator sentinels
  (`increment`, `push`, `addToSet`, `pull`, `min`, `max`, see the README), and
  is validated against the type's schema, exactly like `updateOne`. The `max`
  option is the same `$max` as the `max()` sentinel and is validated the same
  way; a field cannot be both written and bounded by `max` in one write.
- An upsert stores what each operator would: `increment(n)` stores `n`,
  `push` / `addToSet` store their items, `min` / `max` their value.
- **Upsert never mints an invalid document.** The document the insert would
  create — filter equalities, `setOnInsert`, `doc`, `max` — is validated
  against the type's insert schema before the write. `_id` comes from a filter
  equality when there is one, else it is minted like `insertOne`. A dotted
  write (`"a.b"`) keeps the inserted document's sibling fields.
- **Every upsert call must be able to create.** Whether the write will insert
  is not known in advance, so the would-be document is validated on every
  `upsert: true` call, even when the document exists: pass the insert-only
  fields in `setOnInsert` each time. A write to a document known to exist
  drops `upsert`.
- The same contract holds on `multiCollection` (`updateWhere`,
  `findOneAndUpdate`) and on `collection`, whose `updateOne` / `updateMany` /
  `findOneAndUpdate` validate `$set`, `$setOnInsert`, `$max` and `$min`
  against the schema, check the sentinels given in `$set` (raw `$inc`,
  `$push`, ... pass as written), and, with `upsert`, validate the document
  the insert would create
  (including what `$inc`, `$push` and `$currentDate` would store); its schema
  defaults land in `$setOnInsert`. A pipeline update passes unchecked.
- Two concurrent upserts of the same unique key surface as the driver's
  duplicate-key error; the caller decides whether to retry (the second attempt
  finds the document and updates it).
- `findOneAndUpdate` returns the document validated against the storage schema,
  or `null` when nothing matched. Of two racing calls on the same guard,
  exactly one gets the document. It takes the same `upsert` / `setOnInsert`
  as `updateWhere` (a miss inserts and returns the new document) and a
  `sort` that picks which match is updated, e.g. `{ createdAt: 1 }` to
  promote the head of a waitlist.
- `updateOne`, `updateWhere` and `findOneAndUpdate` take `arrayFilters` for
  positional paths (`"comments.$[c].reactions"`); the value written there is
  checked against the array item's schema. Update documents, `max` and
  `setOnInsert` are typed with the dot paths of the type, positional ones
  included.

## `deleteMany` — a whole type, or a filter

`deleteMany(type, {})` deletes every document of the type in the bound scope:
the type and the scope already say what to delete. The other kinds refuse an
empty filter.

A filter that has keys but says nothing (`{ tenant: undefined }`,
`{ $or: [{}] }`, `{ $comment: "purge" }`) is refused with `Filter is empty`, as
is a missing one: a value was probably lost on the way. Open the collection with
`safeDelete: false` to accept them.

## `paginate` — options and cursor semantics

```typescript
paginate<K, EN, R>(
  type: K,
  filter?: Filter,
  options?: {
    limit?: number;                 // default 100
    afterId?: string;               // forward cursor  (mutually exclusive with beforeId)
    beforeId?: string;              // backward cursor (mutually exclusive with afterId)
    sort?: Sort | SortDirection;    // default { _id: 1 }
    pipeline?: (stage) => Stage[];  // scope-safe server-side stages
    prepare?: (doc) => EN;          // enrich after validation
    filter?: (doc: EN) => boolean;  // JS-side row filter
    format?: (doc: EN) => R;        // final transform
    skipTotal?: boolean;            // skip the count query
    peek?: boolean;                 // set hasMore without a count
    hint?: string | Document;       // index for the page read and the counts
    countHint?: string | Document;  // index for the counts, instead of hint
  },
): Promise<{
  total?: number;
  position?: number;
  data: R[];
  hasMore?: boolean;
}>
```

### Options

- **`limit`** — page size. Defaults to `100`.
- **`afterId` / `beforeId`** — cursor anchors. They are **mutually exclusive**
  (`afterId` takes precedence if both are set) and must carry the type prefix of
  the page (`"artwork:..."` when paginating `artwork`); a mismatched prefix
  throws. The anchor document is looked up **within the bound scope**, so a
  cross-scope id can never seed a cursor.
- **`sort`** — a sort object (`{ year: -1 }`) or a bare direction
  (`1`/`-1`/`"asc"`/`"desc"`) applied to `_id`. Defaults to `{ _id: 1 }`. An
  `_id` tie-breaker is always appended when it is not already part of the sort,
  so duplicate sort values keep a stable, cursor-safe order.
- **`pipeline`** — scope-safe aggregation stages (see
  [the stage builder](#the-scoped-aggregate-stage-builder)) run server-side
  on the rows once sorted — lookups, `addFields`, join-based filters, etc. When a
  pipeline is present, `total` reflects the documents that survive the **whole**
  pipeline, not just the base `scope` + `type` match.
- **`prepare(doc)`** — async or sync hook to enrich each validated document
  (e.g. resolve a reference) before it is filtered and formatted. Pipeline-added
  fields (like `$lookup` results) are preserved alongside the validated
  document.
- **`filter(doc)`** — a JS-side predicate applied _after_ `prepare`. A rejecting
  filter shrinks the page below `limit`; the cursor is kept open past `limit`
  and the count is enforced in JS (bounded by an internal hard cap to guard
  against a filter that rejects everything).
- **`format(doc)`** — final per-row transform; its return type becomes the type
  of `data`.
- **`skipTotal`** — skip the `countDocuments` call(s). `total` and `position`
  come back `undefined`. Use it when you only need the rows.
- **`peek`** — fetch one extra row to compute `hasMore` cheaply without a count.
  The extra row is dropped from `data`; `hasMore` is present only when `peek`
  was requested.
- **`hint`** — an index name or key spec, as the driver's `find` takes it,
  passed to the page read and to every count (`total`, `position`). The anchor
  lookup by `_id` keeps the planner's choice. Use it when the planner hesitates
  between many plans for a rare filter and the sort's index is the right one.
- **`countHint`** — an index for the counts (`total`, `position`) in place of
  `hint`; the page read keeps `hint`. Use it when the filter and the sort want
  different indexes: the page read walks the sort's index and stops after
  `limit` rows, while a count walks every match and wants an index that holds
  the filtered field. Omitted, the counts take `hint`.

### Return shape

- **`total`** — number of documents matching the scoped query (omitted under
  `skipTotal`).
- **`position`** — the 0-based count of documents _before_ this page's first
  row. It is `0` on the first page, and advances as you page forward. Omitted
  under `skipTotal`. This is the value a downstream helper needs to compute
  `hasMore = position + data.length < total`.
- **`data`** — the page rows (typed by `format`, else the validated documents,
  plus any pipeline-added fields).
- **`hasMore`** — present only with `peek`.

### Cursor semantics

- A **single-field `_id` sort** uses a simple comparison (`$gt` / `$lt`
  depending on direction and paging direction).
- A **compound sort** emits the lexicographic `$or` ladder over the sort keys so
  paging is stable across ties.
- **Backward paging** (`beforeId`) walks the _reversed_ sort, then re-reverses
  the returned page so it comes back in forward order; the absolute `position`
  is resolved after the page length is known.
- A **sort path may not cross an array** (`"lines.price"`, `"lines.0.price"`):
  no cursor can agree with the item `$sort` picks. It throws from the first page
  when the schema shows the array, from the second when only the data does. Sort
  on a stored value, or compute one in `sortPipeline`.

### Limit: `_id`s of several types in a plain `collection`

`collection().paginate()` takes the `_id`s of a collection to be all of one BSON
type. In one that mixes them (strings and ObjectIds, say), a page cursor only
reaches the ids of its own type:

- sorted by `_id`, the walk ends after the last id of the type it started with:
  ascending, every ObjectId is skipped after the strings; descending, every
  string after the ObjectIds;
- sorted by another field, documents that share the anchor's value and have an
  `_id` of a type further along are skipped.

Nothing throws, and `position` is wrong from the second page. `total` is right,
so a walk that returns fewer rows than `total` is the sign. Until this is
handled, page through one type at a time:

```typescript
await things.paginate({ _id: { $type: "string" } }, { limit, afterId });
await things.paginate({ _id: { $type: "objectId" } }, { limit, afterId });
```

Multi-collections and scoped views are not concerned: their ids are strings.

```typescript
const view = catalog.scope("exposition:abc123");

// Page 1
const p1 = await view.paginate("artwork", {}, {
  limit: 25,
  sort: { year: -1 },
});
// p1.position === 0, p1.total === <matching count>

// Next page — anchor on the last row of p1
const p2 = await view.paginate("artwork", {}, {
  limit: 25,
  sort: { year: -1 },
  afterId: p1.data[p1.data.length - 1]._id,
});
// p2.position === 25
```

## The scoped aggregate stage builder

`aggregate(stageBuilder)` and `paginate`'s `pipeline` option both hand your
callback a **scope-aware stage builder**. Every stage it produces respects the
bound scope; in particular, the lookup helpers inject the scope constraint into
the joined sub-pipeline so cross-scope leakage is structurally impossible.

The single-scope view prepends `{ $match: { _scope: <id> } }` to your pipeline;
the multi-scope `.scopes([...])` view prepends
`{ $match: { _scope: { $in: [...] } } }`; the `.unscoped` view prepends nothing.

```typescript
const rows = await catalog.scope("exposition:abc123").aggregate((stage) => [
  stage.match("artwork", { year: { $gte: 1900 } }),
  stage.lookup("artist", "artistId", "_id", "artist"),
  stage.sort({ year: 1 }),
]);
```

### Stage helpers

- **`match(type, filter)`** — `{ $match: { _type: <type>, ...filter } }`.
- **`unwind(type, field)`** — `{ $unwind: "$<field>" }`.
- **`lookup(type, localField, foreignField, asOrOptions?)`** — a `$lookup` into
  the **same** collection, joining to documents of `type`. The sub-pipeline
  matches on `foreignField == localValue`, `_type == type`, **and** the bound
  scope — so the join can only ever pull documents from the same scope. The
  fourth argument is either the output field name (a string, defaulting to
  `localField`) or `{ as?, pipeline?, let? }`. A nested `pipeline` receives the
  same scope-bound stage builder, so nested lookups stay scoped too.
- **`anyLookup(localField, foreignField, asOrOptions?)`** — like `lookup` but
  **without** the `_type` constraint (joins across all document types). Still
  scope-bounded.
- **`externalLookup(fromCollection, localField, foreignField, asOrOptions?)`** —
  a `$lookup` into a **different, external collection**. **No scope injection**
  happens here (the external collection has no `_scope` concept), so this is
  your escape hatch for joining reference data that lives outside the scoped
  collection. Options accept a raw `pipeline` array (not the stage builder) and
  an optional `let`.
- **`project`, `addFields`, `group`, `sort`, `limit`, `skip`** — thin wrappers
  emitting the corresponding `$project` / `$addFields` / `$group` / `$sort` /
  `$limit` / `$skip` stage.

### How scope is injected into a lookup

For `lookup` and `anyLookup`, the generated `$lookup` uses the correlated
sub-pipeline form (`let` + `pipeline`) and adds the scope predicate to the
sub-pipeline's `$match: { $expr: { $and: [...] } }`:

- single scope → `{ $eq: ["$_scope", "<id>"] }`
- multi scope (`.scopes([...])`) → `{ $in: ["$_scope", ["<id>", ...]] }`
- unscoped → no scope predicate is added (every document is reachable)

Because the constraint lives _inside_ the join's sub-pipeline, there is no way
to write a lookup through this builder that reaches documents in another scope.

## Index semantics

Indexes are applied automatically at construction time from the `withIndex(...)`
annotations on your type field schemas (see
[`withIndex`](../README.md#-indexes-with-withindex)). Scoped multi-collections
use a dedicated strategy.

### The always-on base indexes

Two system indexes are **always** created, independent of any `withIndex`
annotations:

- **Base index `{ _scope: 1, _type: 1, _id: 1 }`** (named
  `_scope_1__type_1__id_1`). Every query a scoped view issues leads with
  `_scope` and `_type`, so this covers the common access path even for types
  that declare no `withIndex` fields. The trailing `_id` key exists so the
  default `paginate` sort — which appends `_id` as a tie-breaker (effective
  default sort `{ _id: 1 }` under `{ _scope, _type }` equality) — is served by
  the index instead of forcing an in-memory sort.
- **Unscoped-view index `{ _type: 1 }`** (named `_type_1`, non-unique). The
  unscoped admin view queries `{ _type: ... }` with **no** `_scope` term, which
  would `COLLSCAN` against the `_scope`-leading base index. The name matches the
  plain `multiCollection` index so a collection converted from a
  `multiCollection` adopts its existing `_type_1` instead of duplicating it.

> **Migration note.** Earlier versions created a two-key base index
> `{ _scope: 1, _type: 1 }` named `_scope_1__type_1`. On first construction
> against such a collection, mongodbee performs a one-time, idempotent migration
> that **drops** the old `_scope_1__type_1` index once the `_id`-terminated base
> index is in place. No action is required on your part.

### Per-`(scope, type)` uniqueness by default

`withIndex(schema, { unique: true })` builds a compound index
`{ _scope: 1, _type: 1, <field>: 1 }` with `unique: true` and a
`partialFilterExpression: { _type: { $eq: <type> } }`. The effect is that the
field is unique **per `(scope, type)`**:

- the same value is allowed in **different scopes** (each tenant/exposition can
  reuse it), and
- the same field name on **different types** does not collide (the `_type`
  partial filter separates them).

```typescript
const catalog = await scopedMultiCollection(db, "catalog", {
  scope: refId("exposition"),
  types: {
    user: { email: withIndex(v.string(), { unique: true }), name: v.string() },
  },
});

const a = catalog.scope("exposition:a");
const b = catalog.scope("exposition:b");

await a.insertOne("user", { email: "x@example.com", name: "Alice" });
await b.insertOne("user", { email: "x@example.com", name: "Bob" }); // OK — different scope
await a.insertOne("user", { email: "x@example.com", name: "Eve" }); // E11000 — same scope+type
```

### Cross-scope uniqueness with `global: true`

`withIndex(schema, { unique: true, global: true })` drops `_scope` from the key,
building `{ _type: 1, <field>: 1 }` (unique, same `_type` partial filter). The
constraint then spans **every** scope — the right choice for slugs, public
identifiers and anything that must be globally unique regardless of tenant:

```typescript
types: {
  catalog: {
    slug: withIndex(v.string(), { unique: true, global: true }),
    title: v.string(),
  },
}
// The same slug cannot exist in two scopes.
```

### User `partialFilterExpression`

Any `partialFilterExpression` you pass is **AND-merged** with the automatic
`_type` filter, producing
`{ $and: [ <yourFilter>, { _type: { $eq: <type> } } ] }`. This lets you further
narrow the index (partial indexes, conditional uniqueness).

### Caveat: `unique` + optional field indexes missing values as `null`

The automatic partial filter pins only `_type` — it does **not** add an
`$exists` clause. So for a `unique` index over an **optional** field, documents
that omit the field are still indexed, with the field read as `null`. Two
documents in the same scope+type that both omit the field therefore share the
key `(scope, type, null)` and the second insert fails with **E11000**:

```typescript
types: {
  product: {
    sku: withIndex(v.optional(v.string()), { unique: true }),
    name: v.string(),
  },
}

const s = catalog.scope("exposition:a");
await s.insertOne("product", { name: "no-sku-1" });          // OK
await s.insertOne("product", { name: "no-sku-2" });          // E11000 — both index sku=null
```

To allow multiple documents without the field while still enforcing uniqueness
on present values, supply your own `partialFilterExpression` that requires the
field to exist — it is AND-merged with the `_type` filter, so missing-field
documents drop out of the index:

```typescript
sku: withIndex(v.optional(v.string()), {
  unique: true,
  partialFilterExpression: { sku: { $exists: true } },
}),
// Multiple docs may omit `sku`; duplicates of a present `sku` are still rejected.
```

### Legacy index cleanup

When a collection that was previously managed by a plain `multiCollection` is
re-opened as a scoped multi-collection, its legacy per-field indexes
(`<type>_<field>`, key `{ <field>: 1 }`) enforce **cross-scope** uniqueness —
exactly what scoped semantics must relax. Those legacy unique indexes are
detected (by name prefix _and_ the `_type` partial-filter signature) and
dropped, while user-created custom indexes and the bare `_type_1` index are
preserved.

## Schema management

`scopedMultiCollection()` follows the same `runtime.schemaManagement` setting as
`collection()` and `multiCollection()`:

- `"managed"` (the default): initialisation never issues DDL. The validator and
  the scoped indexes are owned by migrations, which apply them through the
  migration applier. The application account only needs `readWrite`; in
  particular it never runs `collMod`, an action the built-in `readWrite` role
  does not grant.
- `"auto"`: initialisation creates the collection with its validator, or updates
  the validator when the stored one differs, and reconciles the scoped indexes.
  Meant for development, where no migration is written yet.

The per-collection `schemaManagement` option overrides the global setting for
one catalog (`"auto"`, `"managed"`, or `"inherit"`, the default). Initialisation
inside an active session never issues DDL, whatever the mode.

## Moving a type to another scoped collection

A scoped collection holds at most 64 indexes, and each type adds its own. When
one fills up, a type can move out to a scoped collection of its own:

```typescript
migrate(migration) {
  migration.createScopedMultiCollection("+reading");
  migration.scopedMultiCollection("+messaging").moveType("read_state", { into: "+reading" }).end();
  return migration.compile();
}
```

The migration's `schemas` declare the type under the target and no longer under
the source. Every document of the type moves as it is, in every scope: same
`_id`, `_scope`, `_type` and fields, so nothing that refers to one breaks.

The target is created when it does not exist yet, by `migrate` and by `check`
alike.

### How a document moves

The source is read in `_id` order, `batchSize` documents at a time (1000 by
default), with a cursor: each document is examined once per pass, so the move
stays linear in the size of the type. Each document then moves on its own:

1. **Copied into the target only where the target has nothing under its `_id`.**
   If the target already holds the same document (a run cut earlier), nothing is
   written. If it holds the copy this run made and the source changed since, the
   copy is replaced. Any other content is never overwritten.
2. **Deleted from the source only if the source still holds exactly what was
   copied.** A document changed in between stays in the source and is moved
   again.

Passes repeat until the source holds no document of the type. A run cut at any
point and started again duplicates nothing and loses nothing. Rollback moves the
type back the same way, including documents written in the target after the
migration.

### Writers during the move

The move tolerates writers of the type that keep running:

| A writer… | What happens |
|---|---|
| updates a document in the source after its copy | the delete does not match; the next pass copies the new version over this run's copy |
| updates or creates a document in the target | never overwritten; the source's copy, if any, is then a conflict (below) |
| deletes a document from the source after its copy | the copy is withdrawn from the target before the move ends, unless the target changed it |
| inserts a new document in the source | moved by the current or the next pass |

What still needs the writers stopped, or a maintenance window:

- **Code that still writes the source.** Once the move ends, nothing moves a
  document of the type written in the source; deploy the code that writes the
  target before, or with, the migration, and stop the old code first.
- **A document both collections hold with different contents** that this run did
  not copy (a writer of the new code writing the target before the move reaches
  the source's copy, or a run cut in the middle of one). Neither is
  overwritten: the move ends with a `MoveConflictError` naming the `_id`s. Keep
  the right copy, delete the other, and run the migration again.
- **Writers that keep changing the same documents.** After 10 passes over a
  source that still holds documents of the type, the move stops with an error.
  Nothing is lost: before any error, the move withdraws the copies whose source
  it could not delete (unless the target changed them), so each document is in
  one collection only, its latest version in the source. Stop the writers and
  run it again.

### A clash with another type

A document of another type holding the same `_id` in the target stops the move,
in `migrate` and in `check` alike, and `_id`s are compared the way MongoDB does
(the string `"x"` and an ObjectId are two ids). The documents moved before the
clash stay moved, and each document is in exactly one of the two collections:
the clashing one stays in the source, with those not reached yet (on MongoDB,
documents of the clashing batch may have moved already). Resolve the clash and run the
migration again; it carries on from there.

A document of the moving type that the target already holds under another
`_id` with the same value of a unique field (the new code created its own copy
before the move reached the source) stops the move the same way, with
MongoDB's duplicate-key error, rather than passing for a writer that keeps
changing it. Deploy the code that writes the target after the migration.

## See also

- [README — Scoped Multi-Collections](../README.md#-scoped-multi-collections) —
  introduction and quickstart.
- [README — Indexes with `withIndex`](../README.md#-indexes-with-withindex) —
  the `withIndex` annotation used above.
- [MIGRATIONS.md](./MIGRATIONS.md) — evolving schemas over time.
