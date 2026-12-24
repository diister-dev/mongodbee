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
import { withMigrationLock } from "../../src/migration/migration-lock.ts";
import { createMultiCollectionInfo } from "../../src/migration/multicollection-registry.ts";
import type { MigrationRule } from "../../src/migration/types.ts";

type Doc = Record<string, unknown>;
type Random = () => number;

const TARGET = "archive";
const SOURCES = ["box:a", "box:b"] as const;
const RUNS_BEFORE_GIVING_UP = 12;
/** Writes of a document before each attempt at deleting it, for the run to end
 *  up locking it. */
const ENOUGH_TO_BE_LOCKED = 30;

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
  readonly #padding: Doc;
  /** It ends up quiet: a source written faster than it empties never does. */
  #actions = 300;
  #tokens = 0;
  #last: Promise<unknown> = Promise.resolve();

  constructor(db: Db, random: Random, { editsCopies, heavy }: Variant) {
    this.#db = db;
    this.#random = random;
    this.#editsCopies = editsCopies !== false;
    this.#padding = heavy ? { pad: "x".repeat(8_500_000) } : {};
  }

  /** One action at a time, though the run sends several commands at once: which
   *  of two writes of a document came last must be known. */
  #inTurn<T>(act: () => Promise<T>): Promise<T> {
    const turn = this.#last.then(act);
    this.#last = turn.catch(() => {});
    return turn;
  }

  /** Whether `write` went through, and not a document the run has locked: in a
   *  transaction of its own, it does not wait, and an error undoes it. */
  async #unlessLocked(
    write: (options: { session: m.ClientSession }) => Promise<unknown>,
  ): Promise<boolean> {
    const session = this.#db.client.startSession();
    try {
      session.startTransaction({ writeConcern: { w: 1 } });
      await write({ session });
      await session.commitTransaction();
      return true;
    } catch (error) {
      if (session.inTransaction()) await session.abortTransaction();
      if (
        error instanceof m.MongoError &&
        error.hasErrorLabel("TransientTransactionError")
      ) {
        return false;
      }
      throw error;
    } finally {
      await session.endSession();
    }
  }

  write(source: string, id: unknown): Promise<void> {
    return this.#inTurn(() => this.#write(source, id));
  }

  async #write(source: string, id: unknown): Promise<void> {
    const key = `${source} ${m.BSON.EJSON.stringify({ id })}`;
    const past = this.#past.get(key) ?? [];
    const known = past.filter((doc) => !this.#disowned.has(doc[source]));
    // Sometimes a content it already had: the document is as it was copied.
    const again = known.length > 0 && this.#random() < 0.3;
    const token = again
      ? String(pick(this.#random, known)[source])
      : `s${++this.#tokens}`;
    this.#writtenIn.set(token, { source, id });
    const document = { _type: "note", [source]: token, ...this.#padding };
    try {
      const written = await this.#unlessLocked((options) =>
        this.#db.collection(source).replaceOne({ _id: id } as Doc, document, {
          upsert: true,
          ...options,
        }),
      );
      if (!written) return;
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
    if (chance < 0.65) return await this.#write(source, id);
    if (chance < 0.75) {
      let deleted = 0;
      const done = await this.#unlessLocked(async (options) => {
        ({ deletedCount: deleted } = await this.#db
          .collection(source)
          .deleteOne({ _id: id }, options));
      });
      if (done && deleted > 0) {
        this.#current.delete(`${source} ${m.BSON.EJSON.stringify({ id })}`);
      }
      return;
    }
    if (!this.#editsCopies) return;
    const target = this.#db.collection(TARGET);
    const key = `target ${m.BSON.EJSON.stringify({ id })}`;
    if (chance < 0.95) {
      // Sometimes the last edit in capitals, which a collation finds equal.
      const last = this.#current.get(key);
      const token =
        last?.startsWith("t") && random() < 0.3
          ? last.toUpperCase()
          : `t${++this.#tokens}`;
      const written = await this.#unlessLocked((options) =>
        target.updateOne(
          { _id: id },
          {
            $set: { edited: token },
            $setOnInsert: { _type: "note", _scope: "tenant:1" },
          },
          { upsert: true, ...options },
        ),
      );
      if (written) this.#current.set(key, token);
      return;
    }
    let deleted: Doc | null = null;
    const done = await this.#unlessLocked(async (options) => {
      deleted = await target.findOneAndDelete({ _id: id }, options);
    });
    if (!done || !deleted) return;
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
    while (this.#random() < 0.35 && this.#actions-- > 0) {
      await this.#inTurn(() => this.#act());
    }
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

/** Whether a command that left before the lease was lost may still land, on a
 *  server without transactions: neither an insert nor an upsert without a
 *  pipeline takes an expiry. */
const isUnfenced = (operations: unknown) =>
  Array.isArray(operations) &&
  operations.every(
    (operation: Record<string, { upsert?: boolean; update?: unknown }>) =>
      "insertOne" in operation ||
      Object.values(operation).some(
        (body) => body?.upsert === true && !Array.isArray(body.update),
      ),
  );

const sessionOf = (args: readonly unknown[]) =>
  args
    .map((arg) => (arg as { session?: m.ClientSession } | null)?.session)
    .find((session) => session?.inTransaction());

function disconnected(label: string): m.MongoNetworkError {
  const error = new m.MongoNetworkError("connection closed");
  error.addErrorLabel(label);
  return error;
}

/** The document a run is about to delete from a source. */
const leaving = (args: readonly unknown[]): unknown =>
  Array.isArray(args[0]) ? args[0][0]?.deleteOne?.filter._id : undefined;

/** The database of one run: the application acts before and after each of its
 *  commands, connections drop during its transactions, and `death` ends it. */
function mortal(
  db: Db,
  application: Application,
  random: Random,
  busy: boolean,
  death: Death | undefined,
  replaceRun: () => Promise<void>,
): Db {
  let steps = 0;
  let dead = false;
  let busyWrites = busy ? ENOUGH_TO_BE_LOCKED : 0;
  const committing = new WeakSet<m.ClientSession>();
  const command = async (
    send: (part?: number) => Promise<unknown>,
    unfenced = false,
    session?: m.ClientSession,
  ) => {
    if (dead) throw new Killed();
    await application.acts();
    if (dead) throw new Killed();
    if (session && random() < 0.1) {
      throw disconnected("TransientTransactionError");
    }
    if (session && !committing.has(session)) {
      committing.add(session);
      const commit = session.commitTransaction.bind(session);
      session.commitTransaction = async () => {
        session.commitTransaction = commit;
        const chance = random();
        // The answer is lost, and the driver asks again.
        if (chance < 0.1) throw disconnected("UnknownTransactionCommitResult");
        if (chance < 0.2) {
          await commit();
          throw disconnected("UnknownTransactionCommitResult");
        }
        await command(() => commit(), false, session);
        if (chance < 0.3) throw disconnected("TransientTransactionError");
      };
    }
    if (++steps === death?.step) {
      dead = true;
      // Nobody waits for the locks of a frozen transaction: it has expired.
      if (death.how === "frozen" && !session) {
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
  const collectionOf = (name: string, collection: object): object =>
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
        return async (...args: unknown[]) => {
          const id = name === TARGET ? undefined : leaving(args);
          if (id !== undefined && !dead && busyWrites-- > 0) {
            await application.write(name, id);
          }
          return await command(
            async (part) => {
              const [operations, ...rest] = args;
              const sent =
                part !== undefined && Array.isArray(operations)
                  ? operations.slice(0, Math.ceil(operations.length * part))
                  : operations;
              return await Reflect.apply(value, target, [sent, ...rest]);
            },
            property === "bulkWrite" && isUnfenced(args[0]),
            sessionOf(args),
          );
        };
      },
    });
  return new Proxy(db, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if (typeof value !== "function") return value;
      if (property === "collection") {
        return (...args: unknown[]) =>
          collectionOf(String(args[0]), Reflect.apply(value, target, args));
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

interface Variant {
  readonly shape: Shape;
  readonly editsCopies?: false;
  /** The target compares text without its case. */
  readonly collated?: true;
  /** Documents over 8 MB, of which a guarded write cannot carry two. */
  readonly heavy?: true;
}

const VARIANTS: Record<string, Variant> = {
  ...Object.fromEntries(
    Object.entries(SHAPES).map(([name, shape]) => [name, { shape }]),
  ),
  flow: { shape: SHAPES.flow, editsCopies: false },
  "flow, collated": {
    shape: SHAPES.flow,
    editsCopies: false,
    collated: true,
  },
  "flowToScope, skip, collated": {
    shape: SHAPES["flowToScope, skip"],
    collated: true,
  },
  "flowToScope, merge, collated": {
    shape: SHAPES["flowToScope, merge"],
    collated: true,
  },
  "flowToScope, error, ids that follow the content, collated": {
    shape: SHAPES["flowToScope, error, ids that follow the content"],
    collated: true,
  },
  "flow, heavy": { shape: SHAPES.flow, editsCopies: false, heavy: true },
  "flowToScope, skip, heavy": {
    shape: SHAPES["flowToScope, skip"],
    heavy: true,
  },
};

async function lostIn(
  db: Db,
  variant: Variant,
  seed: number,
): Promise<string[]> {
  const random = mulberry32(seed);
  await db.dropDatabase();
  if (variant.collated) {
    await db.createCollection(TARGET, {
      collation: { locale: "en", strength: 2 },
    });
  }
  const busy = random() < 0.25;
  const from = random() < 0.5 ? "collection" : "instances";
  const locks = random() < 0.5;
  if (from === "instances") {
    for (const name of SOURCES)
      await createMultiCollectionInfo(db, name, "box");
  }
  const operations = variant.shape(from);
  const application = new Application(db, random, variant);
  for (let i = 0; i < (variant.heavy ? 2 : 6); i++) {
    await application.write(pick(random, SOURCES), pick(random, IDS));
  }
  const run = async (death?: Death): Promise<void> => {
    const apply = async (db: Db) => {
      const seen = mortal(db, application, random, busy, death, () => run());
      const applier = createMongodbApplier(seen, MIGRATION, {
        batchSize: 1 + Math.floor(random() * 4),
      });
      for (const operation of operations) {
        await applier.applyOperation(operation);
      }
    };
    await (locks ? withMigrationLock(db, "test", apply) : apply(db));
  };
  for (let runs = 1; runs <= RUNS_BEFORE_GIVING_UP; runs++) {
    const death: Death | undefined =
      runs > 1 && random() < 0.4
        ? undefined
        : {
            step: 1 + Math.floor(random() * (busy ? 150 : 25)),
            // Another run waits for the lock of a frozen one.
            how: pick(random, [
              "before",
              "after",
              "partly",
              locks ? "before" : "frozen",
            ]),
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
    ? Array.from({ length: Number(process.env.SEEDS || 6) }, (_, i) => i + 1)
    : [ONE];

for (const [i, [name, variant]] of Object.entries(VARIANTS).entries()) {
  const seeds = variant.heavy
    ? SEEDS.slice(0, Math.ceil(SEEDS.length / 10))
    : SEEDS;
  test({
    name: `${name}: nothing is lost, whatever is written and wherever the run stops`,
    timeout: 60_000 + SEEDS.length * 5_000,
    fn: async () => {
      await withDatabase(`nothing-lost ${i}`, async (db) => {
        const losses: string[] = [];
        for (const seed of seeds) {
          const lost = await lostIn(db, variant, seed).catch((cause) => {
            throw new Error(`seed ${seed}`, { cause });
          });
          if (lost.length > 0) losses.push(`seed ${seed}: ${lost.join(", ")}`);
        }
        if (losses.length > 0) {
          throw new Error(
            `${losses.length} of ${seeds.length} runs lost a document:\n${losses.slice(0, 8).join("\n")}`,
          );
        }
      });
    },
  });
}
