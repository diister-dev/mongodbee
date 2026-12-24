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
  /** Without `sortStages`, runs `pipeline` before the sort, on every matching row. */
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

  const wanted = peek ? size + 1 : size;
  const data: R[] = [];
  let skippedInvalid = 0;
  for await (const row of validRows()) {
    const prepared = (prepare ? await prepare(row as D) : row) as E;
    if (keeps && !(await keeps(prepared))) continue;
    data.push((format ? await format(prepared) : prepared) as R);
    if (data.length === wanted) break;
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

  /**
   * The rows past the anchor that the schema accepts. A plain page asks for its
   * own size, so that a sort without an index keeps no other row in memory;
   * when refused rows leave it short, it asks for ten times more, past the last
   * valid row.
   */
  async function* validRows(): AsyncGenerator<Doc> {
    let from = cursor;
    let bound = isPlainFind && !keeps ? wanted : MOST_READS;
    let batch = pageBatchSize(wanted, keeps);
    for (let reads = 0; wanted > 0; bound *= 10) {
      const until = Math.min(reads + bound, MOST_READS);
      const options = { ...scan, ...batch };
      const rows = isPlainFind
        ? collection
            .find(matching(from), { ...options, limit: until - reads })
            .sort(readOrder as m.Sort)
        : collection.aggregate(stages(from, false), options);
      let last: Doc | undefined;
      let refused = 0;
      for await (const row of rows) {
        reads++;
        const valid = parsed(row);
        if (valid) {
          last = row;
          refused = 0;
          yield valid;
        } else {
          refused++;
          skippedInvalid++;
        }
        if (reads === until) break;
      }
      if (reads < until || until === MOST_READS) return;
      // The refused rows past the last valid one are read again.
      reads -= refused;
      skippedInvalid -= refused;
      if (last) from = cursorPast(last);
      batch = {};
    }
  }

  function cursorPast(row: Doc): Cursor {
    return buildCursorLadderBranches({
      sortObj: order,
      anchorDoc: row,
      direction: backward ? "before" : "after",
      nonNullable: new Set([
        "_id",
        ...(naturalIds ? ["_ulid"] : []),
        ...Object.keys(view.holds),
      ]),
    });
  }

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
      return cursorPast(
        naturalIds ? { ...anchor, _ulid: naturalIdOf(id) } : anchor,
      );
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
