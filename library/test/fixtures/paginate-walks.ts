/**
 * Random walks through the five ways into `paginate`: a collection, one type
 * of a multi-collection, several types of it, several types in the natural
 * order of their ids, and one type of a scoped view. The same seed gives every
 * way in the same rows, options and anchors.
 */
import { closeAllWatchers } from "../../src/change-stream.ts";
import { collection } from "../../src/collection.ts";
import { type Db, MongoClient } from "../../src/mongodb.ts";
import { multiCollection } from "../../src/multi-collection.ts";
import type { Page } from "../../src/page.ts";
import * as v from "../../src/schema.ts";
import { scopedMultiCollection } from "../../src/scoped-multi-collection.ts";
import { getSessionContext } from "../../src/session.ts";
import { setLogSink } from "../../src/utils/logger.ts";
import { TEST_URI } from "../+shared.ts";

type Doc = Record<string, unknown>;
type Order = Record<string, 1 | -1>;
export type Found = Doc & { _id: string };
export type Command = { name: string; body: Doc };

export type Surface = {
  name: string;
  /** The physical collection, and what every document of the view meets. */
  stored: string;
  view: Doc;
  idOf: (index: number) => string;
  /** What an anchor nobody holds does. */
  ghostAnchor: "restarts" | "throws";
  /** Compares ids without their type. */
  naturalIds: boolean;
  page: (filter: Doc | undefined, options: Doc) => Promise<Page<Found>>;
};

const ROWS = 40;
const person = {
  _id: v.string(),
  name: v.string(),
  rank: v.optional(v.nullable(v.number())),
  mixed: v.optional(v.any()),
  at: v.object({ day: v.number() }),
  org: v.string(),
  dropped: v.optional(v.boolean()),
  parts: v.array(v.number()),
};

export function randomFrom(seed: number) {
  let state = seed;
  const next = () => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  const pick = <T>(among: readonly T[]): T =>
    among[Math.floor(next() * among.length)];
  return { next, pick, chance: (odds: number) => next() < odds };
}
type Random = ReturnType<typeof randomFrom>;

const digits = (index: number) => String(index).padStart(2, "0");
const isInvalidRow = (random: Random, index: number) =>
  (index >= 12 && index < 21) || random.chance(0.2);
export const isValid = (row: Doc) => typeof row.name === "string";

function rowsFrom(random: Random): Doc[] {
  return Array.from({ length: ROWS }, (_, index) => {
    const rank = random.pick([undefined, null, 1, 2, 2, 3]);
    const mixed = random.pick([
      undefined,
      null,
      Number.NaN,
      1,
      2.5,
      "a",
      "b",
      true,
      new Date(0),
      { x: 1 },
    ]);
    return {
      name: isInvalidRow(random, index) ? index : `n${digits(index)}`,
      ...(rank !== undefined && { rank }),
      ...(mixed !== undefined && { mixed }),
      at: { day: random.pick([1, 2, 3]) },
      org: random.pick(["org:0", "org:1", "org:nowhere"]),
      ...(random.chance(0.25) && { dropped: true }),
      parts: random.pick([[], [1], [1, 2]]),
      note: "not in the schema",
    };
  });
}

/** The five ways in, on `db`, filled with the same rows. */
async function openSurfaces(db: Db, random: Random): Promise<Surface[]> {
  const rows = rowsFrom(random);
  const people = await collection(db, "people", person);
  const catalog = await multiCollection(db, "catalog", {
    person,
    robot: person,
  });
  const mixed = await multiCollection(db, "mixed", {
    person,
    robot: person,
    other: person,
  });
  const scoped = await scopedMultiCollection(db, "scoped", {
    schemaManagement: "auto",
    scope: v.string(),
    types: { person, robot: person },
  });

  const personId = (index: number) => `person:${digits(index)}`;
  // Two types share every suffix, which ties them in the natural order.
  const twinId = (index: number) =>
    `${index % 2 === 0 ? "person" : "robot"}:${digits(index >> 1)}`;
  const fill = (
    name: string,
    own: (index: number) => Doc,
    decoys: Doc[] = [],
  ) =>
    db
      .collection(name)
      .insertMany(
        [
          ...rows.map((row, index) => ({ ...row, ...own(index) })),
          ...decoys.map((decoy) => ({ ...rows[0], ...decoy })),
        ] as never[],
        { bypassDocumentValidation: true },
      );
  await db
    .collection("orgs")
    .insertMany([0, 1].map((i) => ({ _id: `org:${i}`, size: 5 - i }) as never));
  await fill("people", (index) => ({ _id: personId(index) }));
  await fill(
    "catalog",
    (index) => ({ _id: personId(index), _type: "person" }),
    [{ _id: "robot:05", _type: "robot" }],
  );
  await fill(
    "mixed",
    (index) => ({ _id: twinId(index), _type: twinId(index).split(":")[0] }),
    [{ _id: "other:05", _type: "other" }],
  );
  await fill(
    "scoped",
    (index) => ({ _id: personId(index), _type: "person", _scope: "a" }),
    [
      { _id: "robot:05", _type: "robot", _scope: "a" },
      { _id: "person:05b", _type: "person", _scope: "b" },
    ],
  );

  const both = ["person", "robot"] as const;
  const inBoth = { _type: { $in: [...both] } };
  const asPage = (page: Promise<unknown>) => page as Promise<Page<Found>>;
  return [
    {
      name: "collection",
      stored: "people",
      view: {},
      idOf: personId,
      ghostAnchor: "restarts",
      naturalIds: false,
      page: (filter, options) =>
        asPage(people.paginate((filter ?? {}) as never, options as never)),
    },
    {
      name: "multi, one type",
      stored: "catalog",
      view: { _type: "person" },
      idOf: personId,
      ghostAnchor: "restarts",
      naturalIds: false,
      page: (filter, options) =>
        asPage(catalog.paginate("person", filter as never, options as never)),
    },
    {
      name: "scoped",
      stored: "scoped",
      view: { _type: "person", _scope: "a" },
      idOf: personId,
      ghostAnchor: "throws",
      naturalIds: false,
      page: (filter, options) =>
        asPage(
          scoped
            .scope("a")
            .paginate("person", filter as never, options as never),
        ),
    },
    {
      name: "multi, several types",
      stored: "mixed",
      view: inBoth,
      idOf: twinId,
      ghostAnchor: "restarts",
      naturalIds: false,
      page: (filter, options) =>
        asPage(mixed.paginate([...both], filter as never, options as never)),
    },
    {
      name: "multi, natural ids",
      stored: "mixed",
      view: inBoth,
      idOf: twinId,
      ghostAnchor: "restarts",
      naturalIds: true,
      page: (filter, options) =>
        asPage(
          mixed.paginate([...both], filter as never, {
            ...(options as object),
            naturalIdSort: true,
          }),
        ),
    },
  ];
}

const joinOrgs = {
  $lookup: { from: "orgs", localField: "org", foreignField: "_id", as: "orgs" },
};
const firstOrg = { $addFields: { joined: { $first: "$orgs" } } };
const weigh = { $addFields: { weight: { $strLenCP: "$org" } } };
const undropped = { $match: { dropped: { $ne: true } } };

const SORTS: { sort: unknown; order: Order }[] = [
  { sort: undefined, order: { _id: 1 } },
  { sort: -1, order: { _id: -1 } },
  { sort: "rank", order: { rank: 1, _id: 1 } },
  { sort: { rank: -1 }, order: { rank: -1, _id: -1 } },
  { sort: { rank: 1, name: -1 }, order: { rank: 1, name: -1, _id: -1 } },
  { sort: { rank: -1, _id: 1 }, order: { rank: -1, _id: 1 } },
  { sort: { mixed: 1 }, order: { mixed: 1, _id: 1 } },
  { sort: { mixed: -1 }, order: { mixed: -1, _id: -1 } },
  { sort: [["at.day", "desc"]], order: { "at.day": -1, _id: -1 } },
];

const COMPUTED_SORTS: { sort: Order; order: Order; sortStages: Doc[] }[] = [
  {
    sort: { weight: 1 },
    order: { weight: 1, _id: 1 },
    sortStages: [weigh],
  },
  {
    sort: { "joined.size": -1, rank: 1 },
    order: { "joined.size": -1, rank: 1, _id: 1 },
    sortStages: [joinOrgs, firstOrg],
  },
  {
    sort: { weight: -1 },
    order: { weight: -1, _id: -1 },
    sortStages: [undropped, weigh],
  },
];

const FILTERS: (Doc | undefined)[] = [
  undefined,
  {},
  { rank: { $gte: 2 } },
  { $or: [{ rank: 1 }, { "at.day": 2 }] },
  { $and: [{ org: { $ne: "org:1" } }], "at.day": { $lt: 3 } },
  { org: "nothing" },
];

/** After the sort: a join, a filter, rows repeated, and one paginate refuses. */
const PIPELINES: Doc[][] = [
  [],
  [joinOrgs],
  [joinOrgs, undropped, { $unset: "dropped" }],
  [{ $addFields: { part: "$parts" } }, { $unwind: "$part" }],
  [{ $addFields: { rank: 9 } }],
];

export type Plan = {
  sort: unknown;
  order: Order;
  sortStages: Doc[];
  pipeline: Doc[] | undefined;
  filter: Doc | undefined;
  /** Rows the `filter` callback keeps. */
  keeps: ((row: Doc) => boolean) | undefined;
  hooks: boolean;
  limit: number | undefined;
  peek: boolean;
  skipTotal: boolean;
  hint: Doc | undefined;
  inTransaction: boolean;
};

function planFrom(random: Random): Plan {
  return {
    ...(random.chance(0.25)
      ? random.pick(COMPUTED_SORTS)
      : { ...random.pick(SORTS), sortStages: [] }),
    pipeline: random.chance(0.5) ? random.pick(PIPELINES) : undefined,
    filter: random.pick(FILTERS),
    keeps: random.chance(0.2)
      ? (row) => (row.at as { day: number }).day !== 1
      : undefined,
    hooks: random.chance(0.2),
    limit: random.pick([1, 2, 3, 5, 8, 13, undefined]),
    peek: random.chance(0.5),
    skipTotal: random.chance(0.3),
    hint: random.chance(0.1) ? { _id: 1 } : undefined,
    inTransaction: random.chance(0.1),
  };
}

export type Anchor = { afterId?: string; beforeId?: string };
export type Step = {
  surface: Surface;
  plan: Plan;
  anchor: Anchor;
  page?: Page<Found>;
  error?: string;
  commands: Command[];
};

const STEPS = 6;
const NOWHERE = ["person:05c", "person:05b", "robot:05", "other:05", "nope"];

/** One step's anchor, from the last page, from any row, or from nowhere. */
function anchorFrom(
  random: Random,
  surface: Surface,
  last: Page<Found> | undefined,
): Anchor {
  const rows = last?.data ?? [];
  const [toEnd, move, row, ghost] = [
    random.chance(0.6),
    random.next(),
    random.pick([...Array(ROWS).keys()]),
    random.pick(NOWHERE),
  ];
  if (move < 0.65) {
    const id = (toEnd ? rows.at(-1) : rows[0])?._id;
    return id === undefined ? {} : toEnd ? { afterId: id } : { beforeId: id };
  }
  const id = move < 0.85 ? surface.idOf(row) : ghost;
  // `afterId` wins.
  if (move > 0.95) return { afterId: surface.idOf(row), beforeId: id };
  return toEnd ? { afterId: id } : { beforeId: id };
}

function optionsOf(plan: Plan, anchor: Anchor): Doc {
  const { pipeline, sortStages, keeps } = plan;
  return {
    ...anchor,
    peek: plan.peek,
    skipTotal: plan.skipTotal,
    ...(plan.limit !== undefined && { limit: plan.limit }),
    ...(plan.sort !== undefined && { sort: plan.sort }),
    ...(plan.hint && { hint: plan.hint }),
    ...(pipeline && { pipeline: () => pipeline }),
    ...(sortStages.length > 0 && { sortPipeline: () => sortStages }),
    ...(keeps && { filter: keeps }),
    ...(plan.hooks && {
      prepare: async (row: Doc) => ({ ...row, prepared: true }),
      format: async (row: Doc) => ({ ...row, formatted: row.prepared }),
    }),
  };
}

const SERVER_READS = new Set(["find", "aggregate", "getMore"]);

/** Hands every step of `walks` walks on the five surfaces to `check`. */
export async function walkPages(
  seed: number,
  walks: number,
  check: (step: Step, db: Db) => Promise<void> | void,
): Promise<void> {
  const client = new MongoClient(TEST_URI, { monitorCommands: true });
  const sent: Command[] = [];
  client.on("commandStarted", ({ commandName, command }) => {
    if (SERVER_READS.has(commandName)) {
      sent.push({ name: commandName, body: { ...(command as Doc) } });
    }
  });
  const suffix = crypto.randomUUID().slice(0, 8);
  const db = client.db(`@TEST_pgwalks@${suffix}`);
  setLogSink(() => {});
  try {
    const surfaces = await openSurfaces(db, randomFrom(seed));
    const { withSession } = await getSessionContext(client);
    for (let walk = 0; walk < walks; walk++) {
      for (const surface of surfaces) {
        const random = randomFrom(seed * 1000 + walk);
        const plan = planFrom(random);
        let last: Page<Found> | undefined;
        for (let step = 0; step < STEPS; step++) {
          const anchor = step === 0 ? {} : anchorFrom(random, surface, last);
          const read = () => surface.page(plan.filter, optionsOf(plan, anchor));
          sent.length = 0;
          let outcome: { page: Page<Found> } | { error: string };
          try {
            const page = plan.inTransaction
              ? await withSession(read)
              : await read();
            outcome = { page };
            last = page;
          } catch (error) {
            outcome = { error: (error as Error).message };
          }
          const commands = [...sent];
          await check({ surface, plan, anchor, ...outcome, commands }, db);
        }
      }
    }
  } finally {
    setLogSink(undefined);
    await closeAllWatchers(db);
    await db.dropDatabase();
    await client.close();
  }
}
