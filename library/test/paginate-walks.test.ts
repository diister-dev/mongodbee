/**
 * What `paginate` answers, on its five ways in, for the same random walks:
 * every page, flag and error is checked against the server's own `$sort`, and
 * the commands each page sent are compared from one way in to the others.
 *
 * A difference between two of them is written here or is a bug.
 */
import { test } from "./+harness.ts";
import { assert, assertEquals } from "./+assert.ts";
import { withDatabase } from "./+shared.ts";
import { collection } from "../src/collection.ts";
import type { Db } from "../src/mongodb.ts";
import { multiCollection } from "../src/multi-collection.ts";
import * as v from "../src/schema.ts";
import { scopedMultiCollection } from "../src/scoped-multi-collection.ts";
import {
  type Command,
  isValid,
  type Plan,
  type Step,
  walkPages,
} from "./fixtures/paginate-walks.ts";

type Doc = Record<string, unknown>;

const naturalKey = {
  $addFields: { _natural: { $arrayElemAt: [{ $split: ["$_id", ":"] }, 1] } },
};

/** Every id of the view in the asked order, and the rows a walk goes through. */
async function serverOrder(db: Db, { surface, plan }: Step) {
  const { _id, ...others } = plan.order;
  const order = surface.naturalIds
    ? { ...others, _natural: _id, _id }
    : plan.order;
  const read = (...stages: Doc[]) =>
    db
      .collection<{ _id: string }>(surface.stored)
      .aggregate<Doc & { _id: string }>([{ $match: surface.view }, ...stages])
      .toArray();
  const sorted = [naturalKey, ...plan.sortStages, { $sort: order }];
  return {
    ids: (await read(...sorted)).map((row) => row._id),
    rows: await read(
      { $match: plan.filter ?? {} },
      ...sorted,
      ...(plan.pipeline ?? []),
    ),
  };
}

/** Why this step is refused, or undefined. */
function expectedError(step: Step, ids: string[]): string | undefined {
  const { surface, plan, anchor } = step;
  const computes = plan.sortStages.length > 0;
  if (surface.naturalIds && computes) return "cannot be combined";
  const rewritesRank = plan.pipeline?.some(
    (stage) => "rank" in ((stage.$addFields as Doc | undefined) ?? {}),
  );
  if (rewritesRank && "rank" in plan.order) return "runs AFTER the $sort";

  const id = anchor.afterId ?? anchor.beforeId;
  if (id === undefined) return undefined;
  const label = anchor.afterId === undefined ? "beforeId" : "afterId";
  const types = surface.stored === "mixed" ? ["person", "robot"] : ["person"];
  const named = types.some((type) => id.startsWith(`${type}:`));
  if (!named && surface.stored === "scoped") {
    return `paginate: invalid ${label} format`;
  }
  if (!named && surface.name !== "collection") {
    return `Invalid ${label} format for type(s) ${types.join(", ")}`;
  }
  if (ids.includes(id)) return undefined;
  const stored = [...Array(40).keys()].some((i) => surface.idOf(i) === id);
  if (computes) return stored ? `${label}.* was dropped` : `${label}.* was not`;
  return surface.ghostAnchor === "throws" ? `${label}.* was not` : undefined;
}

/** The page this step owes, from the order the server gave. */
function expectedPage(
  { plan, anchor }: Step,
  { ids, rows }: Awaited<ReturnType<typeof serverOrder>>,
) {
  const id = anchor.afterId ?? anchor.beforeId;
  const backward = anchor.afterId === undefined && id !== undefined;
  const at = id === undefined ? -1 : ids.indexOf(id);
  const beyond = rows.filter((row) => {
    if (at < 0) return true;
    const rank = ids.indexOf(row._id);
    return backward ? rank < at : rank > at;
  });
  if (backward) beyond.reverse();

  const wanted = plan.limit ?? 100;
  const data: string[] = [];
  let skipped = 0;
  for (const row of beyond) {
    if (data.length === (plan.peek ? wanted + 1 : wanted)) break;
    if (!isValid(row)) skipped++;
    else if (plan.keeps?.(row) !== false) data.push(row._id);
  }
  const hasMore = data.length > wanted;
  if (hasMore) data.pop();
  if (backward) data.reverse();

  let position = 0;
  if (id !== undefined && !backward) {
    position = at < 0 ? 1 : rows.length - beyond.length;
  } else if (backward && at >= 0) {
    position = Math.max(0, beyond.length - data.length);
  }
  return {
    data,
    total: plan.skipTotal ? undefined : rows.length,
    position: plan.skipTotal ? undefined : position,
    ...(plan.peek && { hasMore }),
    ...(skipped > 0 && { skippedInvalid: skipped }),
  };
}

const stagesOf = (body: Doc) =>
  (body.pipeline as Doc[]).map((stage) => Object.keys(stage)[0]);

/** One command, without what each way in pins: `find limit 4 hint {...}`. */
function told({ name, body }: Command): string {
  if (body.singleBatch) return "find the anchor";
  const batch = body.batchSize ?? (body.cursor as Doc | undefined)?.batchSize;
  return [
    name,
    ...(name === "aggregate" ? stagesOf(body) : []),
    ...(batch === undefined ? [] : [`batch ${batch}`]),
    ...(body.limit === undefined ? [] : [`limit ${body.limit}`]),
    ...(body.hint === undefined ? [] : [`hint ${JSON.stringify(body.hint)}`]),
  ].join(" ");
}

/** The multi-collection sorts after `pipeline`, the others before it. */
const sortedFirst = (line: string) =>
  line.replace(/^aggregate (.*?) ?\$sort/, "aggregate $sort $1");

/** Only the scoped view bounds its plain page on the server; it then asks for
 *  the rows that replace the refused ones. */
function withoutPlainPage(lines: string[], step: Step): string[] {
  const plain = !step.plan.pipeline?.length && !step.plan.sortStages.length;
  return plain && !step.error
    ? lines.filter(
        (line) => line === "find the anchor" || !/^(find|getMore)/.test(line),
      )
    : lines;
}

test("paginate: the same walks give the server's order, the same flags, errors and commands on every way in", async () => {
  const ofCollection = new Map<string, string[]>();
  const orders = new Map<Plan, ReturnType<typeof serverOrder>>();
  const seen = { pages: 0, errors: 0, invalid: 0, backward: 0, compared: 0 };
  await walkPages(7, 30, async (step, db) => {
    const { surface, plan, anchor, page, error, commands } = step;
    const at = `${surface.name} ${JSON.stringify({ ...plan, anchor })}`;
    const order = await (orders.get(plan) ?? serverOrder(db, step));
    orders.set(plan, Promise.resolve(order));
    const refused = expectedError(step, order.ids);
    if (refused !== undefined) {
      seen.errors++;
      assert(
        error !== undefined &&
          refused.split(".*").every((part) => error.includes(part)),
        `${at}: expected "${refused}", got ${error ?? "a page"}`,
      );
    } else {
      assert(page !== undefined, `${at}: ${error}`);
      const { data, ...flags } = page;
      assertEquals(
        { data: data.map((row) => row._id), ...flags },
        expectedPage(step, order),
        at,
      );
      for (const row of data) {
        assertEquals("orgs" in row, joinsOrgs(step), at);
        assertEquals(row.formatted, plan.hooks ? true : undefined, at);
        if (!plan.pipeline && !plan.sortStages.length) {
          assertEquals("note" in row || "_ulid" in row, false, at);
        }
      }
      seen.pages++;
      if (flags.skippedInvalid) seen.invalid++;
      if (anchor.beforeId) seen.backward++;
    }

    for (const { name, body } of commands) {
      assertEquals(
        body.autocommit,
        plan.inTransaction ? false : undefined,
        `${at}: ${name} outside the caller's transaction`,
      );
    }

    // The two last ways in hold other ids, so other anchors.
    if (error !== undefined || surface.stored === "mixed") return;
    const lines = commands.map(told).map(sortedFirst);
    const key = JSON.stringify([plan, anchor, plan.keeps !== undefined]);
    if (surface.name === "collection") {
      ofCollection.set(key, lines);
      return;
    }
    // A pipeline of no stage is still an aggregate on the multi-collection.
    if (plan.pipeline?.length === 0) return;
    const reference = ofCollection.get(key);
    if (reference === undefined) return;
    const compared =
      surface.name === "scoped"
        ? [lines, reference].map((each) => withoutPlainPage(each, step))
        : [lines, reference];
    assertEquals(compared[0], compared[1], at);
    seen.compared++;
  });
  for (const [what, count] of Object.entries(seen)) {
    assert(count > 40, `the walks met only ${count} ${what}`);
  }
});

test("paginate: `pipeline` runs after the sort, except on a multi-collection, which sorts what it gives", async (t) => {
  await withDatabase(t.name, async (db) => {
    const types = { item: { _id: v.string(), rank: v.number() } };
    const items = await collection(db, "items", types.item);
    const catalog = await multiCollection(db, "catalog", types);
    const scoped = await scopedMultiCollection(db, "scoped", {
      schemaManagement: "auto",
      scope: v.string(),
      types,
    });
    const view = scoped.scope("a");
    for (const rank of [1, 2, 3, 4]) {
      const item = { _id: `item:${rank}`, rank };
      await items.insertOne(item);
      await catalog.insertOne("item", item);
      await view.insertOne("item", item);
    }
    const options = {
      sort: { rank: -1 },
      pipeline: () => [{ $limit: 2 }],
    } as const;
    const ranks = async (page: Promise<{ data: { rank: number }[] }>) =>
      (await page).data.map((row) => row.rank);
    assertEquals(await ranks(items.paginate({}, options)), [4, 3]);
    assertEquals(await ranks(view.paginate("item", {}, options)), [4, 3]);
    assertEquals(await ranks(catalog.paginate("item", {}, options)), [2, 1]);
  });
});

function joinsOrgs({ plan }: Step): boolean {
  return [...(plan.pipeline ?? []), ...plan.sortStages].some(
    (stage) => "$lookup" in stage,
  );
}
