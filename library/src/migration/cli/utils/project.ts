import * as path from "node:path";
import process from "node:process";
import type { Db, MongoClient } from "../../../mongodb.ts";
import { dim } from "../../../utils/colors.ts";
import { loadConfig } from "../../config/loader.ts";
import type { MigrationSystemConfig } from "../../config/types.ts";
import { createMigrationClient } from "./client.ts";

export interface ProjectOptions {
  cwd?: string;
  configPath?: string;
}

export interface Project {
  cwd: string;
  config: Partial<MigrationSystemConfig>;
  migrationsDir: string;
  schemaPath: string;
}

export interface DatabaseTarget {
  uri: string;
  dbName: string;
}

/** The configuration of a project and where it keeps its files. */
export async function loadProject(
  options: ProjectOptions = {},
): Promise<Project> {
  const cwd = options.cwd || process.cwd();
  const config = await loadConfig({ configPath: options.configPath, cwd });
  return {
    cwd,
    config,
    migrationsDir: path.resolve(
      cwd,
      config.paths?.migrations || "./migrations",
    ),
    schemaPath: path.resolve(cwd, config.paths?.schemas || "./schemas.ts"),
  };
}

/**
 * The server and database a command acts on. Neither is ever guessed: a
 * configuration reading an unset environment variable would otherwise aim a
 * migration at whatever answers on localhost.
 */
export function databaseTarget(
  config: Partial<MigrationSystemConfig>,
  overrides: Partial<DatabaseTarget> = {},
): DatabaseTarget {
  const uri = overrides.uri || config.database?.connection?.uri;
  const dbName = overrides.dbName || config.database?.name;
  const missing = [
    ...(uri ? [] : ["database.connection.uri"]),
    ...(dbName ? [] : ["database.name"]),
  ];
  if (!uri || !dbName) {
    throw new Error(
      `No database to work on: ${missing.join(" and ")} not set in the configuration (an unset environment variable reads as undefined)`,
    );
  }
  return { uri, dbName };
}

/** Loads the project, says what it acts on, and connects to its database. */
export async function openProject(
  options: ProjectOptions = {},
  overrides: Partial<DatabaseTarget> = {},
): Promise<Project & { client: MongoClient; db: Db }> {
  const project = await loadProject(options);
  const { uri, dbName } = databaseTarget(project.config, overrides);

  console.log(dim(`Migrations directory: ${project.migrationsDir}`));
  console.log(dim(`Database: ${dbName}`));
  console.log();

  const client = createMigrationClient(uri, project.config);
  try {
    await client.connect();
  } catch (error) {
    await client.close(true);
    throw error;
  }
  return { ...project, client, db: client.db(dbName) };
}
