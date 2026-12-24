/**
 * Which instances a migration reaches follows the parent chain, never the
 * order of the ids: they do not sort the same way when legacy padded IDs are
 * mixed with timestamp+ULID IDs, or when a user renamed one.
 */
import { test } from "../+harness.ts";
import { assertEquals } from "../+assert.ts";
import { shouldInstanceReceiveMigrationByChain } from "../../src/migration/multicollection-registry.ts";
import { migrationDefinition } from "../../src/migration/definition.ts";
import * as v from "../../src/schema.ts";

function makeMigration(
  id: string,
  parent: ReturnType<typeof migrationDefinition> | null,
) {
  return migrationDefinition(id, `m-${id}`, {
    parent,
    schemas: { collections: { foo: { _id: v.string() } } },
    migrate: (b) => b.compile(),
  });
}

test("chain-based: an instance of the latest migration skips the first, even when IDs sort the other way", () => {
  // Chain order : m1 -> m2 -> m3, but IDs sort weirdly:
  //   "001"  (m1)         lexically: 001 > 0001
  //   "002"  (m2)
  //   "0001" (m3, latest in chain but smallest lexically)
  const m1 = makeMigration("001", null);
  const m2 = makeMigration("002", m1);
  const m3 = makeMigration("0001", m2);

  // Instance was created at m3 (latest). Now we try to apply m1 (oldest).
  // The correct answer: instance is in the FUTURE relative to m1 — skip.

  // Chain-based: walk m1's parents (none) → m3 not found → instance not in
  // m1's ancestry → should NOT receive → correct.
  assertEquals(
    shouldInstanceReceiveMigrationByChain(m3, m1),
    false,
    "chain-based: instance@m3, current=m1 → false (skip)",
  );
});

test("chain-based: instance@m1 should receive m2 (older instance, newer migration)", () => {
  const m1 = makeMigration("001", null);
  const m2 = makeMigration("002", m1);
  assertEquals(shouldInstanceReceiveMigrationByChain(m1, m2), true);
});

test("chain-based: instance@m2 should NOT receive m1 (newer instance, older migration)", () => {
  const m1 = makeMigration("001", null);
  const m2 = makeMigration("002", m1);
  assertEquals(shouldInstanceReceiveMigrationByChain(m2, m1), false);
});

test("chain-based: instance receives the migration it was created at", () => {
  const m1 = makeMigration("001", null);
  assertEquals(shouldInstanceReceiveMigrationByChain(m1, m1), true);
});
