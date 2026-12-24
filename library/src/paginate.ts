/**
 * `paginate`, for every collection kind: each describes its documents in a
 * {@link PageView}, and `readPage` does the rest. How a cursor agrees with the
 * server's sort is in `paginate-sort.ts`.
 *
 * @module
 */
import type * as m from "mongodb";
import { type Page, warnSkippedInvalid } from "./page.ts";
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
} from "./paginate-sort.ts";
import * as v from "./schema.ts";
import { errorWithSafeMessage } from "./telemetry.ts";
import type { AggregationStage } from "./types.ts";
import type { Logger } from "./utils/logger.ts";

type Doc = Record<string, unknown>;
type Order = Record<string, 1 | -1>;
type AnySchema = v.BaseSchema<unknown, unknown, v.BaseIssue<unknown>>;

/** Rows one page may read, whatever the schema or the `filter` callback refuse. */
const MOST_READS = 10_000;

/** The options every `paginate` takes, whatever their types there. */
type PageRequest<D, E, R> = {
  limit?: number;
  afterId?: unknown;
  beforeId?: unknown;
  sort?: unknown;
  hint?: m.Hint;
  countHint?: m.Hint;
  skipTotal?: boolean;
  peek?: boolean;
  prepare?: (doc: D) => Promise<E> | E;
  filter?: (doc: E) => Promise<boolean> | boolean;
  format?: (doc: E) => Promise<R> | R;
};

/** What a collection kind says of the documents its page is about. */
export type PageView = {
  log: Logger;
  collection: m.Collection<any>;
  readOptions: Doc;
  /** What every document of the view holds: its type, its scope. */
  holds: Doc;
  /** The schema of its documents, or one per type; an id then starts with its type. */
  schema: AnySchema | ReadonlyMap<string, AnySchema>;
  /**
   * An anchor nobody holds restarts the walk, which callers of the first two
   * kinds rely on, or throws and says where it was sought. With `sortStages`
   * it always throws.
   */
  missingAnchor: "restarts" | { sought: string; safely: string };
  /** Stages the sort needs, run on every matching row. */
  sortStages: AggregationStage[];
  /** Stages of the page, run on its rows once sorted. */
  pipeline: AggregationStage[];
  /** Runs `pipeline` before the sort, on every matching row. */
  sortsLast?: boolean;
  /** Orders the ids without their type: the ULIDs of several types mix by time. */
  naturalIds?: boolean;
};

/** The conditions of which a row past the anchor meets one. */
type Cursor = Doc[];

const NATURAL_ID: AggregationStage = {
  $addFields: {
    _ulid: {
      $substr: ["$_id", { $add: [{ $indexOfCP: ["$_id", ":"] }, 1] }, -1],
    },
  },
};
const naturalIdOf = (id: string) => id.slice(id.indexOf(":") + 1);

export async function readPage<D, E, R>(
  view: PageView,
  filter: Doc,
  request: PageRequest<D, E, R> = {},
): Promise<Page<R>> {
  const { collection, readOptions, sortStages, pipeline, naturalIds } = view;
  const { prepare, filter: keeps, format, peek, skipTotal } = request;
  const size = request.limit ?? 100;
  const anchorId = request.afterId || request.beforeId;
  const backward = !request.afterId && Boolean(request.beforeId);

  const sort = normalizePaginateSort(request.sort);
  const order = naturalIds ? naturalOrder(sort) : sort;
  const readOrder = backward ? reversed(order) : order;
  assertSortResolvableBeforePipeline(Object.keys(sort), sortStages, pipeline);
  assertSortCrossesNoArray(
    Object.keys(sort),
    view.schema instanceof Map ? [...view.schema.values()] : [view.schema],
    view.sortsLast && sortStages.length === 0 ? pipeline : sortStages,
  );
  const machinery = sortStages.length > 0 ? buildSortMachinery(sort) : null;

  const base = [view.holds, filter].filter((it) => Object.keys(it).length > 0);
  const everyRow = base.length > 1 ? { $and: base } : (base[0] ?? {});
  const matching = (cursor: Cursor | null): Doc =>
    cursor ? composeCursorQuery(base, cursor) : everyRow;

  /** The rows past `cursor`, in the order they are read, or their count. */
  const stages = (cursor: Cursor | null, count: boolean) => {
    const past = cursor && composeCursorStageMatch(cursor);
    if (machinery) {
      return buildSortPaginateStages({
        baseMatch: everyRow,
        sortStages,
        machinery,
        cursorFilter: past,
        pipeline,
        reverse: backward,
        count,
      });
    }
    const matched: AggregationStage[] = naturalIds
      ? [{ $match: everyRow }, NATURAL_ID, ...(past ? [{ $match: past }] : [])]
      : [{ $match: matching(cursor) }];
    if (count) return countingPipeline([...matched, ...pipeline]);
    return view.sortsLast
      ? [...matched, ...pipeline, { $sort: readOrder }]
      : [...matched, { $sort: readOrder }, ...pipeline];
  };

  const scan = withHint(readOptions, request.hint);
  const counted = withHint(readOptions, request.countHint ?? request.hint);
  const isPlainFind = !machinery && !naturalIds && pipeline.length === 0;
  const count = async (cursor: Cursor | null): Promise<number> => {
    if (isPlainFind) {
      return collection.countDocuments(matching(cursor), counted);
    }
    const [row] = await collection
      .aggregate(stages(cursor, true), counted)
      .toArray();
    return row?.total ?? 0;
  };

  const cursor = anchorId ? await cursorAt(anchorId) : null;
  let total: number | undefined;
  let position: number | undefined;
  if (!skipTotal) {
    total = await count(null);
    position = 0;
    if (anchorId && !backward) {
      position = cursor ? total - (await count(cursor)) : 1;
    }
  }

  let toFill = peek ? size + 1 : size;
  // Bounded, a sort without an index keeps only the page's rows in memory.
  let bound = isPlainFind && !keeps ? toFill : Number.POSITIVE_INFINITY;
  const batch = pageBatchSize(toFill, keeps);
  const find = (bounds: m.FindOptions) =>
    collection
      .find(matching(cursor), { ...scan, ...bounds })
      .sort(readOrder as m.Sort);
  let rows = isPlainFind
    ? find({ ...batch, ...(!keeps && { limit: bound }) })
    : collection.aggregate(stages(cursor, false), { ...scan, ...batch });
  const data: R[] = [];
  let skippedInvalid = 0;
  try {
    for (let reads = 0; reads < MOST_READS && toFill > 0; reads++) {
      if (reads === bound) {
        // It counted the rows the schema refused too: read on, ten times further.
        await rows.close();
        const further = Math.min(bound * 10, MOST_READS);
        rows = find({ skip: bound, limit: further - bound });
        bound = further;
      }
      const row = await rows.next();
      if (!row) break;
      const valid = parsed(row);
      if (!valid) {
        skippedInvalid++;
        continue;
      }
      const prepared = (prepare ? await prepare(valid as D) : valid) as E;
      if (keeps && !(await keeps(prepared))) continue;
      data.push((format ? await format(prepared) : prepared) as R);
      toFill--;
    }
  } finally {
    await rows.close();
  }

  const hasMore = data.length > size;
  if (hasMore) data.pop();
  if (backward) {
    data.reverse();
    if (!skipTotal && cursor) {
      position = Math.max(0, (await count(cursor)) - data.length);
    }
  }
  warnSkippedInvalid(view.log, collection.collectionName, skippedInvalid);
  return {
    total,
    position,
    data,
    ...(peek ? { hasMore } : {}),
    ...(skippedInvalid > 0 && { skippedInvalid }),
  };

  /** The document of a row, with what the caller's stages added to it. */
  function parsed(row: Doc): Doc | undefined {
    const schema =
      view.schema instanceof Map ? view.schema.get(row._type) : view.schema;
    const result = schema && v.safeParse(schema, row);
    if (!result?.success) return undefined;
    const output = result.output as Doc;
    const computes = pipeline.length > 0 || sortStages.length > 0;
    return computes ? { ...row, ...output } : output;
  }

  async function cursorAt(anchorId: unknown): Promise<Cursor | null> {
    const [label, direction] = backward
      ? (["beforeId", "before"] as const)
      : (["afterId", "after"] as const);
    const id = String(anchorId);
    const types = view.schema instanceof Map ? [...view.schema.keys()] : [];
    if (types.length > 0 && !types.some((it) => id.startsWith(`${it}:`))) {
      throw new Error(
        `Invalid ${label} format for type(s) ${types.join(", ")}`,
      );
    }
    const refused = (problem: string, safely = problem) =>
      errorWithSafeMessage(
        `paginate: ${label} "${id}" ${problem} — cannot anchor the page`,
        `paginate: ${label} ${safely} — cannot anchor the page`,
      );

    const match = { _id: anchorId, ...view.holds };
    if (machinery) {
      // The sort key may only exist once the stages ran.
      const [anchor] = await collection
        .aggregate(
          [{ $match: match }, ...sortStages, { $limit: 1 }],
          readOptions,
        )
        .toArray();
      if (anchor) return [buildExprCursorFilter(machinery, anchor, direction)];
    }
    const anchor = await collection.findOne(match, readOptions);
    if (anchor && machinery) throw refused("was dropped by `sortPipeline`");
    if (anchor) {
      return buildCursorLadderBranches({
        sortObj: order,
        anchorDoc: naturalIds ? { ...anchor, _ulid: naturalIdOf(id) } : anchor,
        direction,
        nonNullable: new Set([
          "_id",
          ...(naturalIds ? ["_ulid"] : []),
          ...Object.keys(view.holds),
        ]),
      });
    }
    if (view.missingAnchor !== "restarts") {
      const { sought, safely } = view.missingAnchor;
      throw refused(`was not found ${sought}`, `was not found ${safely}`);
    }
    if (machinery) throw refused("was not found");
    return null;
  }
}

function withHint(options: Doc, hint: m.Hint | undefined): Doc {
  return hint === undefined ? options : { ...options, hint };
}

function reversed(order: Order): Order {
  return Object.fromEntries(
    Object.entries(order).map(([field, way]) => [field, way === 1 ? -1 : 1]),
  );
}

/** `_ulid` in the place of `_id`, which goes last: two types can share a ULID. */
function naturalOrder(sort: Order): Order {
  const renamed = Object.entries(sort).map(([field, way]) => [
    field === "_id" ? "_ulid" : field,
    way,
  ]);
  return { ...Object.fromEntries(renamed), _id: sort._id };
}
