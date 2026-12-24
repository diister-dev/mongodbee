/**
 * What a flow writes under one `_id` of its target, and which of the source
 * documents that arrive there must stay in the source. No database here: the
 * caller applies the answer only while the target still holds what was read,
 * and asks again otherwise.
 *
 * @module
 */

/** `replace`: the `_id` is made from the source document, nothing else has it. */
export type OnHeld = "replace" | "error" | "skip" | "merge";

export interface Arrival<T> {
  readonly content: T;
  /** The target still holds what this run last wrote from this document. */
  readonly own: boolean;
}

export interface FlowRule<T> {
  readonly onHeld: OnHeld;
  readonly merge: (held: T, arriving: T) => T;
  /** Whether what the target holds is the copy an interrupted run made. */
  readonly isCopy: (held: T, arriving: T) => boolean;
}

export type Decision<T> =
  | { readonly conflict: number }
  | {
      /** Undefined when the target already holds what it should. */
      readonly write:
        | { readonly content: T; readonly from: number }
        | undefined;
      /** The arrivals whose content is not in the target. */
      readonly stay: readonly number[];
    };

export function decide<T>(
  held: T | undefined,
  arrivals: readonly Arrival<T>[],
  { onHeld, merge, isCopy }: FlowRule<T>,
): Decision<T> {
  let write: { content: T; from: number } | undefined;
  const stay: number[] = [];
  for (const [from, { content, own }] of arrivals.entries()) {
    const there = write ? write.content : held;
    if (there === undefined || onHeld === "replace") {
      write = { content, from };
    } else if (onHeld === "merge") {
      write = { content: merge(there, content), from };
    } else if (!write && own) {
      write = { content, from };
    } else if (!write && isCopy(there, content)) {
      // Already there: an interrupted run copied it.
    } else if (onHeld === "skip") {
      stay.push(from);
    } else {
      return { conflict: from };
    }
  }
  return { write, stay };
}
