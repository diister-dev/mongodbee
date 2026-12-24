/**
 * @fileoverview Migration file discovery and loading utilities
 *
 * This module provides functions to discover migration files from the filesystem,
 * load them dynamically, and validate their structure.
 *
 * @module
 */

import * as fs from "node:fs/promises";
import * as path from "node:path";
import { chainLinkErrors } from "./definition.ts";
import type { MigrationDefinition } from "./types.ts";
import { pathToFileUrl } from "./utils/platform.ts";

/**
 * Discovers all migration files in a directory
 *
 * @param migrationsDir - Directory containing migration files
 * @returns Array of migration file names sorted alphabetically
 */
export async function discoverMigrationFiles(
  migrationsDir: string,
): Promise<string[]> {
  try {
    const dirEntries = await fs.readdir(migrationsDir, { withFileTypes: true });
    const entries = [];
    for (const entry of dirEntries) {
      if (entry.isFile() && entry.name.endsWith(".ts")) {
        entries.push(entry.name);
      }
    }
    return entries.sort();
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      throw new Error(`Migrations directory not found: ${migrationsDir}`);
    }
    throw error;
  }
}

/**
 * Loads a migration definition from a file
 *
 * @param migrationsDir - Directory containing migration files
 * @param fileName - Name of the migration file
 * @returns The loaded migration definition
 */
export async function loadMigrationFile(
  migrationsDir: string,
  fileName: string,
): Promise<MigrationDefinition> {
  const fullPath = path.resolve(migrationsDir, fileName);

  // Convert to file:// URL for dynamic import
  const importPath = pathToFileUrl(fullPath);

  try {
    const module = await import(importPath);

    if (!module.default) {
      throw new Error(
        `Migration file ${fileName} does not have a default export`,
      );
    }

    const migration = module.default as MigrationDefinition;

    // Validate migration structure
    if (
      !migration.id ||
      !migration.name ||
      typeof migration.migrate !== "function"
    ) {
      throw new Error(
        `Migration file ${fileName} is missing required properties (id, name, migrate)`,
      );
    }

    return migration;
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`Failed to load migration ${fileName}: ${message}`);
  }
}

/**
 * Loads all migrations from a directory
 *
 * @param migrationsDir - Directory containing migration files
 * @returns Array of loaded migration definitions with their filenames
 */
export async function loadAllMigrations(
  migrationsDir: string,
): Promise<Array<{ fileName: string; migration: MigrationDefinition }>> {
  const fileNames = await discoverMigrationFiles(migrationsDir);

  const migrations = await Promise.all(
    fileNames.map(async (fileName) => {
      const migration = await loadMigrationFile(migrationsDir, fileName);
      return { fileName, migration };
    }),
  );

  return migrations;
}

/**
 * Builds a migration chain from individual migrations
 *
 * This reconstructs the parent-child relationships by sorting migrations
 * and validating the chain integrity.
 *
 * @param migrations - Array of migrations to chain
 * @returns Ordered array of migrations forming a valid chain
 */
export function buildMigrationChain(
  migrations: Array<{ fileName: string; migration: MigrationDefinition }>,
): MigrationDefinition[] {
  // Sort by filename (which should be timestamp-based)
  const sorted = migrations
    .slice()
    .sort((a, b) => a.fileName.localeCompare(b.fileName));

  const chain = sorted.map((m) => m.migration);

  // The links only: an id already applied somewhere cannot be renamed, so its
  // characters are validateMigrationChain's business, not a reason to refuse it.
  const errors = chainLinkErrors(chain);
  if (errors.length > 0) {
    throw new Error(`Migration chain validation failed:\n${errors.join("\n")}`);
  }

  return chain;
}

/**
 * Gets pending migrations that haven't been applied yet
 *
 * @param allMigrations - All available migrations
 * @param appliedMigrationIds - IDs of migrations that have been applied
 * @returns Array of migrations that need to be applied
 */
export function getPendingMigrations(
  allMigrations: MigrationDefinition[],
  appliedMigrationIds: string[],
): MigrationDefinition[] {
  const appliedSet = new Set(appliedMigrationIds);

  return allMigrations.filter((m) => !appliedSet.has(m.id));
}
