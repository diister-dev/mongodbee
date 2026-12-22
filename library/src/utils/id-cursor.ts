/**
 * The documents after `id` in `_id` order, whatever the type of their `_id`.
 * A plain `{ _id: { $gt: id } }` only matches ids of the same type as `id`, so
 * a page cursor built on it stops at the last number and never reads the
 * strings or ObjectIds that follow. The `_id` index serves both forms.
 */
export function idAfter(id: unknown): {
  $expr: { $gt: ["$_id", { $literal: unknown }] };
} {
  return { $expr: { $gt: ["$_id", { $literal: id }] } };
}
