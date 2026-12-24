/**
 * A flow with `source: "consume"` deletes a source document only once its
 * current content is in the target: random runs against a real MongoDB, where
 * the application writes in both collections between any two commands, and
 * where the migration dies anywhere, or freezes while another run replaces it.
 *
 * Every write of the application carries a token of its own. At the end, the
 * last token written to each document must still be somewhere.
 *
 * `SEEDS=2000` runs more of them, `SEED=<n>` replays one.
 */
import process from "node:process";
import * as m from "mongodb";
import { test } from "../+harness.ts";
import { withDatabase } from "../+shared.ts";
import type { Db } from "../../src/mongodb.ts";
import { createMongodbApplier } from "../../src/migration/appliers/mongodb.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import { createMultiCollectionInfo } from "../../src/migration/multicollection-registry.ts";
import type { MigrationRule } from "../../src/migration/types.ts";

type Doc = Record<string, unknown>;
type Random = () => number;

const TARGET = "archive";
const SOURCES = ["box:a", "box:b"] as const;
const RUNS_BEFORE_GIVING_UP = 12;

function mulberry32(seed: number): Random {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const pick = <T>(random: Random, values: readonly T[]): T =>
  values[Math.floor(random() * values.length)];

/** Ids of several types, two of which print the same. */
const IDS: readonly unknown[] = [
  "m:1",
  "m:2",
  "m:3",
  new m.ObjectId("66e0c8a80000000000000001"),
  "66e0c8a80000000000000001",
  4,
  "4",
  { day: 1 },
  { day: 2 },
];

class Killed extends Error {}

/** What the application wrote last, and has not deleted since. */
class Application {
  readonly #db: Db;
  readonly #random: Random;
  readonly #editsCopies: boolean;
  readonly #current = new Map<string, string>();
  readonly #past = new Map<string, Doc[]>();
  readonly #writtenIn = new Map<string, { source: string; id: unknown }>();
  /** Contents the application deleted from the target while the source had the
   *  document. Written there again, they look as if only the copy had been
   *  deleted: the run cannot tell, and takes the document as deleted. */
  readonly #disowned = new Set<unknown>();
  #tokens = 0;

  constructor(db: Db, random: Random, editsCopies: boolean) {
    this.#db = db;
    this.#random = random;
    this.#editsCopies = editsCopies;
  }

  async write(source: string, id: unknown): Promise<void> {
    const key = `${source} ${m.BSON.EJSON.stringify({ id })}`;
    const past = this.#past.get(key) ?? [];
    const known = past.filter((doc) => !this.#disowned.has(doc[source]));
    // Sometimes a content it already had: the document is as it was copied.
    const again = known.length > 0 && this.#random() < 0.3;
    const token = again
      ? String(pick(this.#random, known)[source])
      : `s${++this.#tokens}`;
    this.#writtenIn.set(token, { source, id });
    const document = { _type: "note", [source]: token };
    try {
      await this.#db
        .collection(source)
        .replaceOne({ _id: id } as Doc, document, { upsert: true });
    } catch (error) {
      if ((error as { code?: number }).code === 121) return;
      throw error;
    }
    this.#past.set(key, [...past, document]);
    this.#current.set(key, token);
  }

  async #act(): Promise<void> {
    const random = this.#random;
    const id = pick(random, IDS) as never;
    const source = pick(random, SOURCES);
    const chance = random();
    if (chance < 0.65) return await this.write(source, id);
    if (chance < 0.75) {
      const { deletedCount } = await this.#db
        .collection(source)
        .deleteOne({ _id: id });
      if (deletedCount > 0) {
        this.#current.delete(`${source} ${m.BSON.EJSON.stringify({ id })}`);
      }
      return;
    }
    if (!this.#editsCopies) return;
    const target = this.#db.collection(TARGET);
    const key = `target ${m.BSON.EJSON.stringify({ id })}`;
    if (chance < 0.95) {
      const token = `t${++this.#tokens}`;
      await target.updateOne(
        { _id: id },
        {
          $set: { edited: token },
          $setOnInsert: { _type: "note", _scope: "tenant:1" },
        },
        { upsert: true },
      );
      this.#current.set(key, token);
      return;
    }
    const deleted = (await target.findOneAndDelete({ _id: id })) as Doc | null;
    if (!deleted) return;
    // What it held is what the application deleted.
    const held = new Set(Object.values(deleted));
    for (const [written, token] of this.#current) {
      if (held.has(token)) this.#current.delete(written);
    }
    for (const token of held) {
      const from = this.#writtenIn.get(String(token));
      const there =
        from &&
        (await this.#db
          .collection(from.source)
          .findOne({ _id: from.id } as Doc));
      if (there) this.#disowned.add(token);
    }
  }

  async acts(): Promise<void> {
    while (this.#random() < 0.35) await this.#act();
  }

  async lost(): Promise<string[]> {
    const held = new Set<unknown>();
    for (const name of [...SOURCES, TARGET]) {
      for (const document of await this.#db
        .collection(name)
        .find({})
        .toArray()) {
        const origin = name === TARGET ? "" : name;
        for (const [field, value] of Object.entries(document)) {
          if (origin === "" || field === origin) held.add(value);
        }
      }
    }
    return [...this.#current]
      .filter(([, token]) => !held.has(token))
      .map(([key, token]) => `${key} ${token}`);
  }
}

interface Death {
  readonly step: number;
  readonly how: "before" | "after" | "partly" | "frozen";
}

const WRITES = new Set([
  "bulkWrite",
  "insertMany",
  "insertOne",
  "updateOne",
  "replaceOne",
  "deleteOne",
  "deleteMany",
  "drop",
]);

/** Whether the lease does not stop a command that left before it was lost:
 *  MongoDB takes no expiry in an insert, or in an upsert without a pipeline. */
const isUnfenced = (operations: unknown) =>
  Array.isArray(operations) &&
  operations.every(
    (operation: Record<string, { upsert?: boolean; update?: unknown }>) =>
      "insertOne" in operation ||
      Object.values(operation).some(
        (body) => body?.upsert === true && !Array.isArray(body.update),
      ),
  );

/** The database of one run: the application acts before and after each of its
 *  commands, and `death` ends it. */
function mortal(
  db: Db,
  application: Application,
  death: Death | undefined,
  replaceRun: () => Promise<void>,
): Db {
  let steps = 0;
  let dead = false;
  const command = async (
    send: (part?: number) => Promise<unknown>,
    unfenced = false,
  ) => {
    if (dead) throw new Killed();
    await application.acts();
    if (dead) throw new Killed();
    if (++steps === death?.step) {
      dead = true;
      if (death.how === "frozen") {
        await replaceRun();
        await application.acts();
        if (unfenced) await send().catch(() => {});
      }
      if (death.how === "partly") await send(0.5);
      if (death.how === "after") await send();
      throw new Killed();
    }
    const result = await send();
    await application.acts();
    return result;
  };
  const collectionOf = (collection: object): object =>
    new Proxy(collection, {
      get(target, property) {
        const value = Reflect.get(target, property, target);
        if (typeof value !== "function") return value;
        if (property === "find") {
          return (...args: unknown[]) => {
            const cursor = Reflect.apply(value, target, args) as m.FindCursor;
            const toArray = cursor.toArray.bind(cursor);
            cursor.toArray = () => command(toArray) as Promise<Doc[]>;
            return cursor;
          };
        }
        if (!WRITES.has(String(property))) return value.bind(target);
        return (...args: unknown[]) =>
          command(
            async (part) => {
              const [operations, ...rest] = args;
              const sent =
                part !== undefined && Array.isArray(operations)
                  ? operations.slice(0, Math.ceil(operations.length * part))
                  : operations;
              return await Reflect.apply(value, target, [sent, ...rest]);
            },
            property === "bulkWrite" && isUnfenced(args[0]),
          );
      },
    });
  return new Proxy(db, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if (typeof value !== "function") return value;
      if (property === "collection") {
        return (...args: unknown[]) =>
          collectionOf(Reflect.apply(value, target, args));
      }
      if (property === "command") {
        return (...args: unknown[]) =>
          command(() => Reflect.apply(value, target, args));
      }
      return value.bind(target);
    },
  });
}

const MIGRATION = migrationDefinition("001", "flows", {
  parent: null,
  schemas: { collections: {} },
  migrate: (b) => b.compile(),
});

type Shape = (from: "collection" | "instances") => MigrationRule[];

const flowToScope =
  (
    onConflict: "error" | "skip" | "merge",
    idOf: (id: unknown, content: Doc) => unknown,
  ): Shape =>
  (from) => {
    const rule = {
      type: "flow_to_scope",
      into: { collection: TARGET },
      scope: () => "tenant:1",
      map: ({ _id, ...rest }: Doc) => {
        const id = idOf(_id, rest);
        return id === undefined ? rest : { _id: id, ...rest };
      },
      onConflict,
      sourceDisposition: "consume",
    } as const;
    return from === "instances"
      ? [{ ...rule, from: { kind: "multiModelInstances", model: "box" } }]
      : SOURCES.map((name) => ({
          ...rule,
          from: { kind: "collection", name },
        }));
  };

const kept = (id: unknown) => id;
const made = () => undefined;
/** One of the application's ids, another one when the content changes. */
const following = (_id: unknown, content: Doc) => {
  const token = String(content["box:a"] ?? content["box:b"]);
  return IDS[Number(token.slice(1)) % IDS.length];
};

const SHAPES: Record<string, Shape> = {
  flow: () =>
    SOURCES.map((collection) => ({
      type: "flow",
      from: { collection },
      into: { collection: TARGET },
      map: ({ _id, ...rest }) => rest,
      sourceDisposition: "consume",
      irreversible: true,
    })),
  "flowToScope, error": flowToScope("error", kept),
  "flowToScope, skip": flowToScope("skip", kept),
  "flowToScope, merge": flowToScope("merge", kept),
  "flowToScope, error, new ids": flowToScope("error", made),
  "flowToScope, skip, new ids": flowToScope("skip", made),
  "flowToScope, error, ids that follow the content": flowToScope(
    "error",
    following,
  ),
  "flowToScope, skip, ids that follow the content": flowToScope(
    "skip",
    following,
  ),
};

async function lostIn(
  db: Db,
  shape: Shape,
  editsCopies: boolean,
  seed: number,
): Promise<string[]> {
  const random = mulberry32(seed);
  await db.dropDatabase();
  const from = random() < 0.5 ? "collection" : "instances";
  if (from === "instances") {
    for (const name of SOURCES)
      await createMultiCollectionInfo(db, name, "box");
  }
  const operations = shape(from);
  const application = new Application(db, random, editsCopies);
  for (let i = 0; i < 6; i++) {
    await application.write(pick(random, SOURCES), pick(random, IDS));
  }
  const run = async (death?: Death): Promise<void> => {
    const seen = mortal(db, application, death, () => run());
    const applier = createMongodbApplier(seen, MIGRATION, {
      batchSize: 1 + Math.floor(random() * 4),
    });
    for (const operation of operations) await applier.applyOperation(operation);
  };
  for (let runs = 1; runs <= RUNS_BEFORE_GIVING_UP; runs++) {
    const death: Death | undefined =
      runs > 1 && random() < 0.4
        ? undefined
        : {
            step: 1 + Math.floor(random() * 25),
            how: pick(random, ["before", "after", "partly", "frozen"]),
          };
    try {
      await run(death);
      break;
    } catch (error) {
      // A conflict, or an instance the application wrote in after its drop.
      const refused = /conflict on|no valid "_information"/.test(String(error));
      if (!(error instanceof Killed) && !refused) throw error;
    }
  }
  return await application.lost();
}

const ONE = process.env.SEED ? Number(process.env.SEED) : undefined;
const SEEDS =
  ONE === undefined
    ? Array.from({ length: Number(process.env.SEEDS || 12) }, (_, i) => i + 1)
    : [ONE];

for (const [name, shape] of Object.entries(SHAPES)) {
  test({
    name: `${name}: nothing is lost, whatever is written and wherever the run stops`,
    timeout: 60_000 + SEEDS.length * 1_000,
    fn: async () => {
      await withDatabase(`flow-loses-nothing ${name}`, async (db) => {
        const losses: string[] = [];
        for (const seed of SEEDS) {
          const lost = await lostIn(db, shape, name !== "flow", seed);
          if (lost.length > 0) losses.push(`seed ${seed}: ${lost.join(", ")}`);
        }
        if (losses.length > 0) {
          throw new Error(
            `${losses.length} of ${SEEDS.length} runs lost a document:\n${losses.slice(0, 8).join("\n")}`,
          );
        }
      });
    },
  });
}
