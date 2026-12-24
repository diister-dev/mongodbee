/**
 * `decide` answers as its proved model does. In the model, a source document
 * that is not told to stay is in what the target ends up holding, whatever the
 * policy and whatever arrives with it. `flow-decision.vectors.jsonl` holds the
 * model's answers for every page of up to three documents with two contents.
 */
import { readFile } from "node:fs/promises";
import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import {
  decide,
  type OnHeld,
} from "../../src/migration/appliers/flow-decision.ts";

type Vector = [
  onHeld: OnHeld,
  copies: boolean,
  held: number | null,
  arrivals: [content: number, own: boolean][],
  answer:
    | number
    | [write: [content: number, from: number] | null, stay: number[]],
];

test("flow decision: every small page is decided as the proved model says", async () => {
  const table = await readFile(
    new URL("./flow-decision.vectors.jsonl", import.meta.url),
    "utf8",
  );
  const vectors: Vector[] = table
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line));
  assertEquals(vectors.length, 1360);
  for (const [onHeld, copies, held, arrivals, answer] of vectors) {
    const decision = decide<number>(
      held ?? undefined,
      arrivals.map(([content, own]) => ({ content, own })),
      {
        onHeld,
        merge: (there, arriving) => there * 10 + arriving,
        isCopy: (there, arriving) => copies && there === arriving,
      },
    );
    const { write } = "write" in decision ? decision : {};
    assertEquals(
      "conflict" in decision
        ? decision.conflict
        : [write ? [write.content, write.from] : null, [...decision.stay]],
      answer,
      JSON.stringify([onHeld, copies, held, arrivals]),
    );
  }
});
