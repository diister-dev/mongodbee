/*
 * Tests migration definition, parent-child relationships, and chain validation
 */

import { test } from "../+harness.ts";
import * as v from "../../src/schema.ts";
import { assert, assertEquals, assertExists } from "../+assert.ts";
import {
  createMigrationSummary,
  findCommonAncestor,
  generateMigrationId,
  getMigrationAncestors,
  getMigrationPath,
  isMigrationAncestor,
  migrationDefinition,
  validateMigrationChain,
} from "../../src/migration/definition.ts";
import type { MigrationDefinition } from "../../src/migration/types.ts";

// ============================================================================
// Migration Definition Tests
// ============================================================================

test("migrationDefinition - creates valid migration", () => {
  const schemas = {
    collections: {
      users: {
        _id: v.string(),
        name: v.string(),
      },
    },
  };

  const migration = migrationDefinition("001", "Initial", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  assertEquals(migration.id, "001");
  assertEquals(migration.name, "Initial");
  assertEquals(migration.parent, null);
  assertExists(migration.schemas);
  assertEquals(typeof migration.migrate, "function");
});

test("migrationDefinition - throws on invalid ID", () => {
  const schemas = {
    collections: {},
  };

  try {
    migrationDefinition("", "Test", {
      parent: null,
      schemas,
      migrate: (builder) => builder.compile(),
    });
    throw new Error("Should have thrown");
  } catch (error) {
    assert(error instanceof Error);
    assert(error.message.includes("ID must be"));
  }
});

test("migrationDefinition - throws on missing schemas", () => {
  try {
    migrationDefinition("001", "Test", {
      parent: null,
      schemas: {} as never,
      migrate: (builder) => builder.compile(),
    });
    throw new Error("Should have thrown");
  } catch (error) {
    assert(error instanceof Error);
    assert(error.message.includes("collections schema"));
  }
});

// ============================================================================
// Parent-Child Relationship Tests
// ============================================================================

test("Migration chain - creates parent-child relationship", () => {
  const schemas1 = {
    collections: {
      users: {
        _id: v.string(),
        name: v.string(),
      },
    },
  };

  const migration1 = migrationDefinition("001", "Create users", {
    parent: null,
    schemas: schemas1,
    migrate: (builder) => builder.createCollection("users").end().compile(),
  });

  const schemas2 = {
    collections: {
      users: {
        _id: v.string(),
        name: v.string(),
        email: v.string(),
      },
    },
  };

  const migration2 = migrationDefinition("002", "Add email", {
    parent: migration1,
    schemas: schemas2,
    migrate: (builder) => builder.compile(),
  });

  assertEquals(migration2.parent, migration1);
  assertEquals(migration2.parent?.id, "001");
});

// ============================================================================
// Chain Validation Tests
// ============================================================================

test("validateMigrationChain - passes for valid chain", () => {
  const schemas = {
    collections: {
      users: {
        _id: v.string(),
        name: v.string(),
      },
    },
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: m1,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m3 = migrationDefinition("003", "Third", {
    parent: m2,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const result = validateMigrationChain([m1, m2, m3]);

  assert(result.valid);
  assertEquals(result.errors.length, 0);
});

test("validateMigrationChain - fails when first migration has parent", () => {
  const schemas = {
    collections: {},
  };

  const dummy = migrationDefinition("000", "Dummy", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m1 = migrationDefinition("001", "First", {
    parent: dummy,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const result = validateMigrationChain([m1]);

  assert(!result.valid);
  assert(result.errors.some((e) => e.includes("should have no parent")));
});

test("validateMigrationChain - fails on incorrect parent reference", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: null, // Wrong - should be m1
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const result = validateMigrationChain([m1, m2]);

  assert(!result.valid);
  // m2 should have m1 as parent but has null, so validation should fail
  assert(result.errors.some((e) => e.includes("parent")));
});

test("validateMigrationChain - reports a parent outside the chain, a cycle and a branch", () => {
  const link = (id: string, parent: MigrationDefinition | null) =>
    migrationDefinition(id, id, {
      parent,
      schemas: { collections: {} },
      migrate: (builder) => builder.compile(),
    });
  const refused = (chain: MigrationDefinition[]) =>
    validateMigrationChain(chain).errors.map((e) => e.split(" (")[0]);

  const root = link("root", null);
  assertEquals(refused([root, link("orphan", link("missing", null))]), [
    "Migration orphan",
  ]);
  assertEquals(refused([root, link("a", root), link("b", root)]), [
    "Migration b",
  ]);

  const first = link("first", null);
  const second = link("second", first);
  first.parent = second;
  assertEquals(refused([first, second]), ["First migration first"]);
});

test("validateMigrationChain - refuses an id a filename cannot carry", () => {
  const spaced = migrationDefinition("has spaces/and-slash", "spaced", {
    parent: null,
    schemas: { collections: {} },
    migrate: (builder) => builder.compile(),
  });
  const { valid, errors } = validateMigrationChain([spaced]);
  assert(!valid);
  assert(errors[0].includes("invalid characters"));
});

test("validateMigrationChain - fails on duplicate IDs", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("001", "Second", {
    parent: m1,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const result = validateMigrationChain([m1, m2]);

  assert(!result.valid);
  assert(result.errors.some((e) => e.includes("Duplicate")));
});

// ============================================================================
// Migration ID Generation Tests
// ============================================================================

test("generateMigrationId - creates unique IDs", () => {
  const id1 = generateMigrationId("test");
  const id2 = generateMigrationId("test");

  // IDs should be different
  assert(id1 !== id2);
});

test("generateMigrationId - includes name in ID", () => {
  const id = generateMigrationId("create_users");

  assert(id.includes("@create_users"));
});

test("generateMigrationId - has correct format", () => {
  const id = generateMigrationId("test");

  // Format: YYYY_MM_DD_HHMM_ULID@name
  assert(id.includes("@test"));

  const parts = id.split("@");
  assertEquals(parts.length, 2);

  // Date part should have underscores
  const datePart = parts[0];
  assert(datePart.includes("_"));
});

test("generateMigrationId - generates sortable IDs", () => {
  const ids: string[] = [];

  for (let i = 0; i < 5; i++) {
    ids.push(generateMigrationId("test"));
    // Small delay to ensure different timestamps
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 1);
  }

  const sorted = [...ids].sort();

  // IDs should sort in order of creation
  assertEquals(ids, sorted);
});

// ============================================================================
// Migration Ancestry Tests
// ============================================================================

test("getMigrationAncestors - returns empty for root migration", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const ancestors = getMigrationAncestors(m1);

  assertEquals(ancestors.length, 0);
});

test("getMigrationAncestors - returns all ancestors in order", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: m1,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m3 = migrationDefinition("003", "Third", {
    parent: m2,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const ancestors = getMigrationAncestors(m3);

  assertEquals(ancestors.length, 2);
  assertEquals(ancestors[0].id, "001");
  assertEquals(ancestors[1].id, "002");
});

test("getMigrationPath - includes migration itself", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: m1,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const path = getMigrationPath(m2);

  assertEquals(path.length, 2);
  assertEquals(path[0].id, "001");
  assertEquals(path[1].id, "002");
});

test("findCommonAncestor - finds common ancestor", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: m1,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m3 = migrationDefinition("003", "Third", {
    parent: m2,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m4 = migrationDefinition("004", "Fourth", {
    parent: m2,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const common = findCommonAncestor(m3, m4);

  assertExists(common);
  assertEquals(common?.id, "002");
});

test("findCommonAncestor - returns null for unrelated migrations", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const common = findCommonAncestor(m1, m2);

  assertEquals(common, null);
});

test("isMigrationAncestor - returns true for ancestor", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: m1,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m3 = migrationDefinition("003", "Third", {
    parent: m2,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  assert(isMigrationAncestor(m1, m3));
  assert(isMigrationAncestor(m2, m3));
  assert(!isMigrationAncestor(m3, m1));
});

// ============================================================================
// Migration Summary Tests
// ============================================================================

test("createMigrationSummary - returns correct metadata", () => {
  const schemas = {
    collections: {
      users: {
        _id: v.string(),
        name: v.string(),
      },
    },
    multiModels: {
      catalog: {
        product: {
          _id: v.string(),
          name: v.string(),
        },
      },
    },
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const m2 = migrationDefinition("002", "Second", {
    parent: m1,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const summary = createMigrationSummary(m2);

  assertEquals(summary.id, "002");
  assertEquals(summary.name, "Second");
  assertEquals(summary.depth, 1);
  assert(summary.hasParent);
  assertEquals(summary.parentId, "001");
  assertEquals(summary.ancestorCount, 1);
  assertEquals(summary.collectionCount, 1);
  assertEquals(summary.multiCollectionCount, 1);
});

test("createMigrationSummary - handles root migration", () => {
  const schemas = {
    collections: {},
  };

  const m1 = migrationDefinition("001", "First", {
    parent: null,
    schemas,
    migrate: (builder) => builder.compile(),
  });

  const summary = createMigrationSummary(m1);

  assertEquals(summary.depth, 0);
  assert(!summary.hasParent);
  assertEquals(summary.parentId, null);
  assertEquals(summary.ancestorCount, 0);
});
