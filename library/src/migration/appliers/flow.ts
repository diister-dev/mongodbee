/**
 * Copying or moving documents from one collection into another, on MongoDB,
 * while an application may be writing in both.
 *
 * A source document is deleted only while it holds exactly what was copied
 * from it, and a target document is written only while it holds what was read
 * there, so nothing written meanwhile is overwritten: `flow-decision.ts` says
 * what to write, and is asked again about each document that changed. The same
 * guards hold back a run that lost the migration lock with a write on its way,
 * and let an interrupted run start over.
 *
 * @module
 */

import * as m from "mongodb";
import { idAfter } from "../../utils/id-cursor.ts";
import { createLogger } from "../../utils/logger.ts";
import { idText } from "../utils/seed-id.ts";
import { type Arrival, decide, type OnHeld } from "./flow-decision.ts";
import { MOVE_MAX_PASSES } from "./move-type.ts";
import {
  type Attempt,
  digestOf,
  type GuardedWrites,
  type Learned,
  type Snapshot,
  type UnchangedWrites,
} from "./unchanged-writes.ts";

type Doc = Record<string, unknown>;
type Raw = m.Collection<m.Document>;

const log = createLogger("migration-flow");

/** How many times a page is decided again because its target changed. */
const TARGET_MAX_ROUNDS = 100;

interface Content {
  readonly document: Doc;
  readonly bytes: Uint8Array;
}

/** What this run made of a source document. */
interface Landing {
  readonly id: unknown;
  /** Digest of what it wrote; none when the copy was there already. */
  readonly written: string | undefined;
}

/** Changes to what a run remembers, kept apart until what they describe is
 *  written for good: a transaction may still undo it. */
class Draft<V> {
  readonly #changes = new Map<string, V | undefined>();
  readonly #remembered: Map<string, V>;

  constructor(remembered: Map<string, V>) {
    this.#remembered = remembered;
  }

  get(key: string): V | undefined {
    return this.#changes.has(key)
      ? this.#changes.get(key)
      : this.#remembered.get(key);
  }

  set(key: string, value: V | undefined): void {
    this.#changes.set(key, value);
  }

  adopt(): void {
    for (const [key, value] of this.#changes) {
      if (value === undefined) this.#remembered.delete(key);
      else this.#remembered.set(key, value);
    }
  }

  forget(): void {
    for (const key of this.#changes.keys()) this.#remembered.delete(key);
  }
}

/** What a run knows of the documents of a source, by their key. */
interface Memory {
  /** What was last copied of each, as a digest of the source. */
  readonly copied: Draft<string>;
  readonly landings: Draft<Landing>;
  readonly owners: Draft<Landing>;
  /** Those that must stay in the source. */
  readonly kept: Draft<true>;
}

export interface FlowOptions {
  readonly writes: UnchangedWrites;
  readonly target: Raw;
  readonly onHeld: OnHeld;
  readonly merge?: (held: Doc, arriving: Doc) => Doc;
  readonly consumes: boolean;
  readonly batchSize: number;
  readonly progress: (documents: number) => void;
}

export interface FlowSource {
  readonly source: Raw;
  readonly filter: m.Document;
  /** The target document of a source document, `_id` included. */
  readonly shape: (document: Doc, id: unknown) => Doc;
}

export class FlowConflictError extends Error {
  constructor({ _scope, _type, _id }: Doc) {
    super(`flow_to_scope: conflict on (${_scope}, ${_type}, ${_id})`);
    this.name = "FlowConflictError";
  }
}

export interface Flow {
  /**
   * Copies every document of a source. Resolves to what empties the source of
   * them, which in turn resolves to whether nothing is left there.
   */
  copy(from: FlowSource): Promise<() => Promise<boolean>>;
}

export function createFlow({
  writes,
  target,
  onHeld,
  merge = (held, arriving) => ({ ...held, ...arriving }),
  consumes,
  batchSize,
  progress,
}: FlowOptions): Flow {
  const { ignoreUndefined } = target.bsonOptions;
  const contentOf = ({ _id, ...fields }: Doc): Content => {
    const document = { _id, ...fields };
    return { document, bytes: m.BSON.serialize(document, { ignoreUndefined }) };
  };
  const rule = {
    onHeld,
    merge: (held: Content, arriving: Content) => {
      const { _id, _type, _scope } = arriving.document;
      const merged = merge(held.document, arriving.document);
      return contentOf({ ...merged, _id, _type, _scope });
    },
    isCopy: (held: Content, arriving: Content) =>
      m.BSON.ByteUtils.compare(held.bytes, arriving.bytes) === 0,
  };
  /** Whose copy each target document is, by the text of its `_id`. */
  const owners = new Map<string, Landing>();
  const isMine = (
    { owners }: Memory,
    there: Snapshot | undefined,
    landing: Landing | undefined,
  ) =>
    there !== undefined &&
    landing?.written !== undefined &&
    owners.get(idText(landing.id)) === landing &&
    digestOf(there) === landing.written;

  async function held(writes: GuardedWrites, ids: readonly unknown[]) {
    const read = await writes.read(target, { _id: { $in: ids } }, ids.length);
    return new Map(read.map((there) => [idText(there.id), there]));
  }

  /** Writes `arrivals`, by the key of their source document. */
  async function land(
    arrivals: ReadonlyMap<string, Content>,
    writes: GuardedWrites,
    memory: Memory,
  ): Promise<void> {
    const { landings, owners, kept } = memory;
    const left: Landing[] = [];
    let pending = Map.groupBy(arrivals, ([, { document }]) =>
      idText(document._id),
    );
    for (let round = 1; pending.size > 0; round++) {
      if (round > TARGET_MAX_ROUNDS) {
        throw new Error(
          `Documents of ${target.collectionName} kept being written while a flow was writing them. ` +
            "Nothing was overwritten; stop what writes them, then migrate again.",
        );
      }
      const there = await held(
        writes,
        [...pending.values()].map(([[, { document }]]) => document._id),
      );
      const plans = [...pending].map(([id, group]) => {
        const now = there.get(id);
        const decision = decide<Content>(
          now,
          group.map(
            ([key, content]): Arrival<Content> => ({
              content,
              own: isMine(memory, now, landings.get(key)),
            }),
          ),
          // What this run wrote is no copy an earlier one left.
          consumes && !owners.get(id) ? rule : { ...rule, isCopy: () => false },
        );
        if ("conflict" in decision) {
          throw new FlowConflictError(group[decision.conflict][1].document);
        }
        return { id, group, now, ...decision };
      });

      const refused = new Set<string>();
      const replacements = plans.flatMap(({ now, write }) =>
        now && write
          ? [{ snapshot: now, document: write.content.document }]
          : [],
      );
      const insertions = plans.flatMap(({ now, write }) =>
        !now && write ? [write.content.document] : [],
      );
      if (replacements.length > 0) {
        for (const { id } of await writes.replace(target, replacements, {
          missing: "changed",
        })) {
          refused.add(idText(id));
        }
      }
      if (insertions.length > 0) {
        for (const id of await writes.insert(target, insertions)) {
          refused.add(idText(id));
        }
      }

      for (const { id, group, write, stay: staying } of plans) {
        if (refused.has(id)) continue;
        for (const [i, [key, { document }]] of group.entries()) {
          if (staying.includes(i)) kept.set(key, true);
          if (!consumes || onHeld === "merge") continue;
          const earlier = landings.get(key);
          if (earlier && idText(earlier.id) !== id) left.push(earlier);
          if (staying.includes(i)) continue;
          const landing: Landing = {
            id: document._id,
            written: write?.from === i ? digestOf(write.content) : undefined,
          };
          landings.set(key, landing);
          if (landing.written !== undefined) owners.set(id, landing);
        }
      }
      pending = new Map([...pending].filter(([id]) => refused.has(id)));
    }
    if (left.length > 0) await removeCopies(left, writes, memory);
  }

  /** A document changed while it was consumed may now have another target
   *  `_id`: its earlier copy must not stay beside the new one. */
  async function removeCopies(
    copies: readonly Landing[],
    writes: GuardedWrites,
    memory: Memory,
  ): Promise<void> {
    const there = await held(
      writes,
      copies.map(({ id }) => id),
    );
    await writes.remove(
      target,
      copies.flatMap((copy) => {
        const now = there.get(idText(copy.id));
        return now && isMine(memory, now, copy) ? [now] : [];
      }),
    );
  }

  async function copy({ source, filter, shape }: FlowSource) {
    const copied = new Map<string, string>();
    const landings = new Map<string, Landing>();
    const kept = new Map<string, true>();
    const recall = (): Memory => ({
      copied: new Draft(copied),
      landings: new Draft(landings),
      owners: new Draft(owners),
      kept: new Draft(kept),
    });
    const learning = (memory: Memory): Learned => ({
      adopt: () => {
        for (const draft of Object.values(memory)) draft.adopt();
      },
      forget: () => {
        for (const draft of Object.values(memory)) draft.forget();
      },
    });

    const pages = async (each: (page: Snapshot[]) => Promise<void>) => {
      let lastId: unknown;
      while (true) {
        const page = await writes.read(
          source,
          lastId === undefined ? filter : { $and: [filter, idAfter(lastId)] },
          batchSize,
        );
        if (page.length === 0) return;
        lastId = page[page.length - 1].id;
        await each(page);
      }
    };
    const take = async (
      snapshots: readonly Snapshot[],
      writes: GuardedWrites,
      memory: Memory,
    ) => {
      const arrivals = new Map(
        snapshots.map(({ key, id, document }) => [
          key,
          contentOf(shape(document, id)),
        ]),
      );
      await land(arrivals, writes, memory);
      if (!consumes) return;
      for (const read of snapshots) memory.copied.set(read.key, digestOf(read));
    };
    /** Deletes each document only while it holds what was copied from it. */
    const remove = async (
      snapshots: readonly Snapshot[],
      writes: GuardedWrites,
    ): Promise<Attempt> => {
      const memory = recall();
      const uncopied = snapshots.filter(
        (read) => memory.copied.get(read.key) !== digestOf(read),
      );
      if (uncopied.length > 0) await take(uncopied, writes, memory);
      const leaving = snapshots.filter(({ key }) => !memory.kept.get(key));
      const changed = await writes.remove(source, leaving);
      // Written again under the same `_id`, it is copied again: its first copy
      // may be gone from the target by then.
      for (const { key } of leaving) memory.copied.set(key, undefined);
      return { changed, learned: learning(memory) };
    };

    await pages(async (page) => {
      const memory = recall();
      await take(page, writes, memory);
      learning(memory).adopt();
      progress(page.length);
    });

    return async () => {
      for (let pass = 1; pass <= MOVE_MAX_PASSES; pass++) {
        let found = false;
        await pages(async (page) => {
          const candidates = page.filter(({ key }) => !kept.has(key));
          if (candidates.length === 0) return;
          found = true;
          const { changed, learned } = await remove(candidates, writes);
          learned?.adopt();
          await writes.settle(source, filter, changed, (fresh, within) =>
            remove([fresh], within),
          );
        });
        if (!found) return kept.size === 0;
      }
      log.warn(
        `${source.collectionName} kept receiving documents while it was being consumed: the last ones stay there.`,
      );
      return false;
    };
  }

  return { copy };
}
