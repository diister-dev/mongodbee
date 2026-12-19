/**
 * @fileoverview Migration builder implementation providing a fluent API for defining migrations
 *
 * This module implements the core migration builder functionality using a functional approach,
 * allowing developers to define migrations using a clean, fluent API. The builder handles validation,
 * state management, and compilation of migration operations.
 *
 * @example
 * ```typescript
 * import { migrationBuilder } from "@diister/mongodbee/migration";
 *
 * const migration = migrationBuilder({ schemas: mySchemas })
 *   .createCollection("users")
 *     .seed([{ name: "John", email: "john@example.com" }])
 *     .end()
 *   .collection("posts")
 *     .transform({
 *       up: (doc) => ({ ...doc, slug: doc.title.toLowerCase() }),
 *       down: (doc) => { const { slug, ...rest } = doc; return rest; }
 *     })
 *     .end()
 *   .collection("users")
 *     .transform({
 *       up: (doc) => ({ ...doc, fullName: `${doc.firstName} ${doc.lastName}` }),
 *       down: (doc) => ({ ...doc, firstName: doc.fullName.split(' ')[0], lastName: doc.fullName.split(' ')[1] || '' }),
 *       lossy: true  // Rollback may not preserve exact original names
 *     })
 *     .end()
 *   .collection("passwords")
 *     .transform({
 *       up: (doc) => ({ ...doc, password: hash(doc.password) }),
 *       down: (doc) => doc,  // Cannot unhash passwords
 *       irreversible: true  // No valid rollback possible
 *     })
 *     .end()
 *   .compile();
 * ```
 *
 * @module
 */

import type {
  CollectionBuilder,
  CreateCollectionRule,
  MigrationBuilder,
  MigrationProperty,
  MigrationRule,
  MigrationState,
  MultiCollectionBuilder,
  MultiCollectionTypeBuilder,
  MultiModelInstanceBuilder,
  MultiModelInstancesBuilder,
  MultiModelInstancesTypeBuilder,
  MultiModelInstanceTypeBuilder,
  SchemasDefinition,
  ScopedMultiCollectionBuilder,
  ScopedMultiCollectionTypeBuilder,
  MigrationTransformContext,
  SeedCollectionRule,
  TimeSeriesCollectionBuilder,
  TransformCollectionRule,
  TransformLookup,
} from "./types.ts";
import {
  assertTimeSeriesOptions,
  isTimeSeriesDefinition,
  planTimeSeriesChange,
  type TimeSeriesDefinition,
} from "../time-series.ts";
import { fieldsOf, type TypeInput } from "../type-definition.ts";
import { computedTopology } from "../computed-topology.ts";
import { refuseServerJavaScriptIn } from "../server-javascript.ts";

/**
 * A transform's document type is the migration's to name; the engine runs the
 * erased form. The one place that erasure happens, so it never spreads to the
 * call sites.
 */
function erased<T, U>(
  fn: (doc: T, context: MigrationTransformContext) => U,
): ErasedTransform {
  return fn as ErasedTransform;
}

type ErasedTransform = (
  doc: Record<string, unknown>,
  context: MigrationTransformContext,
) => Record<string, unknown>;

function fieldsOrUndefined<I extends TypeInput>(
  source: I | undefined,
): ReturnType<typeof fieldsOf<I>> | undefined {
  return source === undefined ? undefined : fieldsOf(source);
}

const DEDUPE_RESERVED_KEYS: readonly string[] = ["_id", "_type", "_scope"];

function dedupeKeys(by: readonly string[], context: string): readonly string[] {
  if (by.length === 0) {
    throw new Error(`${context}: dedupe needs at least one key in "by"`);
  }
  for (const path of by) {
    const root = path.split(".")[0];
    if (DEDUPE_RESERVED_KEYS.includes(root)) {
      throw new Error(
        `${context}: "${path}" cannot be a dedupe key; the applier groups on it already`,
      );
    }
  }
  return [...by];
}

function transformLookups(
  lookups: readonly TransformLookup[] | undefined,
  transformed: string,
  context: string,
): readonly TransformLookup[] | undefined {
  if (!lookups || lookups.length === 0) return undefined;
  const names = new Set<string>();
  for (const lookup of lookups) {
    if (lookup.as.length === 0 || lookup.collection.length === 0) {
      throw new Error(
        `${context}: a lookup needs a name in "as" and a "collection"`,
      );
    }
    if (lookup.collection === transformed) {
      throw new Error(
        `${context}: lookup "${lookup.as}" reads "${transformed}", the collection this transform rewrites; a document would see its neighbours before or after their rewrite depending on the batch. Read it with "reads" instead`,
      );
    }
    if (names.has(lookup.as)) {
      throw new Error(
        `${context}: two lookups are named "${lookup.as}"; the second would hide the first in scope.found`,
      );
    }
    names.add(lookup.as);
  }
  return [...lookups];
}

/**
 * Options for creating a migration builder
 */
export type MigrationBuilderOptions = {
  schemas: SchemasDefinition;
  parentSchemas?: SchemasDefinition;
};

/**
 * Creates a new migration state instance with required methods
 */
function createMigrationState(
  operations: MigrationRule[] = [],
  properties: MigrationProperty[] = [],
): MigrationState {
  return {
    operations,
    properties,

    mark(props: MigrationProperty): void {
      // Avoid duplicate properties
      if (!this.hasProperty(props.type)) {
        this.properties.push(props);
      }
    },

    hasProperty(type: MigrationProperty["type"]): boolean {
      return this.properties.some((prop) => prop.type === type);
    },
  };
}

/**
 * Creates a collection builder with functional operations
 */
function assertWhereKeys(
  where: Record<string, unknown>,
  reserved: readonly string[],
  context: string,
): void {
  for (const key of reserved) {
    if (key in where) {
      throw new Error(
        `${context}: "${key}" is not allowed in a deleteWhere filter; ` +
          `the applier sets it from the builder (use scopeFilter to restrict scopes)`,
      );
    }
  }
}

function createCollectionBuilder(
  state: MigrationState,
  collectionName: string,
  options: MigrationBuilderOptions,
): CollectionBuilder {
  const builder: CollectionBuilder = {
    seed(documents) {
      const collectionSchema = fieldsOrUndefined(
        options.schemas?.collections?.[collectionName],
      );
      if (!collectionSchema) {
        throw new Error(
          `Cannot seed collection ${collectionName}: schema not found in migration.schemas.collections`,
        );
      }

      state.operations.push({
        type: "seed_collection",
        collectionName,
        documents,
        schema: collectionSchema,
      });

      return builder;
    },

    transform(rule) {
      const collectionSchema = fieldsOrUndefined(
        options.schemas?.collections?.[collectionName],
      );
      const parentCollectionSchema = fieldsOrUndefined(
        options.parentSchemas?.collections?.[collectionName],
      );

      if (!collectionSchema) {
        throw new Error(
          `Cannot transform collection ${collectionName}: schema not found in migration.schemas.collections`,
        );
      }

      state.operations.push({
        type: "transform_collection",
        collectionName,
        up: erased(rule.up),
        down: erased(rule.down),
        schema: collectionSchema,
        parentSchema: parentCollectionSchema,
        irreversible: rule.irreversible,
        lossy: rule.lossy,
      });

      // Mark migration as irreversible if the transform is marked as such
      if (rule.irreversible) {
        state.mark({ type: "irreversible" });
      }

      // Mark migration as lossy if the transform is marked as such
      if (rule.lossy) {
        state.mark({ type: "lossy" });
      }

      return builder;
    },

    deleteWhere(where) {
      refuseServerJavaScriptIn("deleteWhere", where, "where");
      state.operations.push({
        type: "delete_collection_documents",
        collectionName,
        where,
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    dedupe(options) {
      refuseServerJavaScriptIn("dedupe", options.where, "where");
      state.operations.push({
        type: "dedupe_collection_documents",
        collectionName,
        by: dedupeKeys(options.by, `collection "${collectionName}"`),
        keep: options.keep ?? "first",
        ...(options.where ? { where: options.where } : {}),
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    end() {
      return createMigrationBuilder(state, options);
    },
  };

  return builder;
}

/**
 * Creates a multi-collection type builder
 */
function createMultiCollectionTypeBuilder(
  state: MigrationState,
  collectionName: string,
  documentType: string,
  parentBuilder: MultiCollectionBuilder,
  options: MigrationBuilderOptions,
): MultiCollectionTypeBuilder {
  const builder: MultiCollectionTypeBuilder = {
    seed(documents) {
      const documentSchema = fieldsOrUndefined(
        options.schemas?.multiCollections?.[collectionName]?.[documentType],
      );
      if (!documentSchema) {
        throw new Error(
          `Cannot seed document type "${documentType}" in multi-collection "${collectionName}": schema not found in migration.schemas.multiCollections`,
        );
      }

      state.operations.push({
        type: "seed_multicollection_type",
        collectionName,
        documentType,
        documents,
        schema: documentSchema,
      });
      return builder;
    },

    transform(rule) {
      // Extract schema for this specific type from options
      const typeSchema = fieldsOrUndefined(
        options.schemas?.multiCollections?.[collectionName]?.[documentType],
      );

      // Extract parent schema if available
      const parentTypeSchema = fieldsOrUndefined(
        options.parentSchemas?.multiCollections?.[collectionName]?.[
          documentType
        ],
      );

      if (!typeSchema) {
        throw new Error(
          `Cannot transform type ${documentType} in multi-collection ${collectionName}: schema not found in migration.schemas.multiCollections`,
        );
      }

      state.operations.push({
        type: "transform_multicollection_type",
        collectionName,
        documentType,
        up: erased(rule.up),
        down: erased(rule.down),
        schema: typeSchema,
        parentSchema: parentTypeSchema,
        irreversible: rule.irreversible,
        lossy: rule.lossy,
      });

      // Mark migration as irreversible if the transform is marked as such
      if (rule.irreversible) {
        state.mark({ type: "irreversible" });
      }

      // Mark migration as lossy if the transform is marked as such
      if (rule.lossy) {
        state.mark({ type: "lossy" });
      }

      return builder;
    },

    deleteWhere(where) {
      refuseServerJavaScriptIn("deleteWhere", where, "where");
      assertWhereKeys(
        where,
        ["_type"],
        `multiCollection "${collectionName}" type "${documentType}"`,
      );
      state.operations.push({
        type: "delete_multicollection_documents",
        collectionName,
        documentType,
        where,
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    dedupe(options) {
      refuseServerJavaScriptIn("dedupe", options.where, "where");
      const context = `multiCollection "${collectionName}" type "${documentType}"`;
      if (options.where) assertWhereKeys(options.where, ["_type"], context);
      state.operations.push({
        type: "dedupe_multicollection_documents",
        collectionName,
        documentType,
        by: dedupeKeys(options.by, context),
        keep: options.keep ?? "first",
        ...(options.where ? { where: options.where } : {}),
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    end() {
      return parentBuilder;
    },
  };

  return builder;
}

/**
 * Creates a multi-collection builder
 */
function createMultiCollectionBuilder(
  state: MigrationState,
  collectionName: string,
  mainBuilder: MigrationBuilder,
  options: MigrationBuilderOptions,
): MultiCollectionBuilder {
  const builder: MultiCollectionBuilder = {
    type(typeName): MultiCollectionTypeBuilder {
      return createMultiCollectionTypeBuilder(
        state,
        collectionName,
        typeName,
        builder,
        options,
      );
    },

    end(): MigrationBuilder {
      return mainBuilder;
    },
  };

  return builder;
}

/**
 * Creates a multi-collection instance builder
 */
function createMultiModelInstanceBuilder(
  state: MigrationState,
  collectionName: string,
  modelType: string,
  mainBuilder: MigrationBuilder,
  options: MigrationBuilderOptions,
): MultiModelInstanceBuilder {
  const builder: MultiModelInstanceBuilder = {
    type(typeName) {
      return createMultiModelInstanceTypeBuilder(
        state,
        collectionName,
        modelType,
        typeName,
        builder,
        options,
      );
    },
    end() {
      return mainBuilder;
    },
  };

  return builder;
}

/**
 * Creates a builder for all instances of a multi-collection model
 * This allows applying operations to all instances of a model type
 */
function createMultiModelInstancesBuilder(
  state: MigrationState,
  modelType: string,
  mainBuilder: MigrationBuilder,
  options: MigrationBuilderOptions,
): MultiModelInstancesBuilder {
  const builder: MultiModelInstancesBuilder = {
    type(typeName) {
      return createMultiModelInstancesTypeBuilder(
        state,
        modelType,
        typeName,
        builder,
        options,
      );
    },

    deleteType(typeName) {
      // Get parent schema for this type (needed for down migration)
      const parentTypeSchema = fieldsOrUndefined(
        options.parentSchemas?.multiModels?.[modelType]?.[typeName],
      );

      state.operations.push({
        type: "delete_multimodel_instances_type",
        modelType,
        documentType: typeName,
        parentSchema: parentTypeSchema,
      });

      // Deleting a type is irreversible (we can't restore the data)
      state.mark({ type: "irreversible" });

      return builder;
    },

    renameType(oldTypeName, newTypeName) {
      // Get the new schema for the renamed type
      const typeSchema = fieldsOrUndefined(
        options.schemas?.multiModels?.[modelType]?.[newTypeName],
      );

      // Get parent schema (old type name)
      const parentTypeSchema = fieldsOrUndefined(
        options.parentSchemas?.multiModels?.[modelType]?.[oldTypeName],
      );

      if (!typeSchema) {
        throw new Error(
          `Cannot rename type ${oldTypeName} to ${newTypeName} in multi-model ${modelType}: new type schema not found in migration.schemas.multiModels`,
        );
      }

      state.operations.push({
        type: "rename_multimodel_instances_type",
        modelType,
        oldTypeName,
        newTypeName,
        schema: typeSchema,
        parentSchema: parentTypeSchema,
      });

      return builder;
    },

    end() {
      return mainBuilder;
    },
  };

  return builder;
}

function createMultiModelInstanceTypeBuilder(
  state: MigrationState,
  collectionName: string,
  modelType: string,
  documentType: string,
  parentBuilder: MultiModelInstanceBuilder,
  options: MigrationBuilderOptions,
): MultiModelInstanceTypeBuilder {
  const builder: MultiModelInstanceTypeBuilder = {
    seed(documents) {
      const documentSchema = fieldsOrUndefined(
        options.schemas?.multiModels?.[modelType]?.[documentType],
      );
      if (!documentSchema) {
        throw new Error(
          `Cannot seed document type "${documentType}" in multi-model instance "${collectionName}" (model: ${modelType}): schema not found in migration.schemas.multiModels`,
        );
      }

      state.operations.push({
        type: "seed_multimodel_instance_type",
        collectionName,
        modelType,
        documentType,
        documents,
        schema: documentSchema,
      });
      return builder;
    },

    transform(rule) {
      // Extract schema for this specific type from options
      const typeSchema = fieldsOrUndefined(
        options.schemas?.multiModels?.[modelType]?.[documentType],
      );

      // Extract parent schema if available
      const parentTypeSchema = fieldsOrUndefined(
        options.parentSchemas?.multiModels?.[modelType]?.[documentType],
      );

      if (!typeSchema) {
        throw new Error(
          `Cannot transform type ${documentType} in multi-model instance ${collectionName} of model ${modelType}: schema not found in migration.schemas.multiModels`,
        );
      }

      state.operations.push({
        type: "transform_multimodel_instance_type",
        collectionName,
        modelType,
        documentType,
        up: erased(rule.up),
        down: erased(rule.down),
        schema: typeSchema,
        parentSchema: parentTypeSchema,
        irreversible: rule.irreversible,
        lossy: rule.lossy,
      });

      // Mark migration as irreversible if the transform is marked as such
      if (rule.irreversible) {
        state.mark({ type: "irreversible" });
      }

      // Mark migration as lossy if the transform is marked as such
      if (rule.lossy) {
        state.mark({ type: "lossy" });
      }

      return builder;
    },

    deleteWhere(where) {
      refuseServerJavaScriptIn("deleteWhere", where, "where");
      assertWhereKeys(
        where,
        ["_type"],
        `multiModelInstance "${collectionName}" type "${documentType}"`,
      );
      state.operations.push({
        type: "delete_multimodel_instance_documents",
        collectionName,
        modelType,
        documentType,
        where,
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    end() {
      return parentBuilder;
    },
  };

  return builder;
}

function createMultiModelInstancesTypeBuilder(
  state: MigrationState,
  modelType: string,
  documentType: string,
  parentBuilder: MultiModelInstancesBuilder,
  options: MigrationBuilderOptions,
): MultiModelInstancesTypeBuilder {
  const builder: MultiModelInstancesTypeBuilder = {
    seed(documents) {
      const documentSchema = fieldsOrUndefined(
        options.schemas?.multiModels?.[modelType]?.[documentType],
      );
      if (!documentSchema) {
        throw new Error(
          `Cannot seed document type "${documentType}" in multi-model instances (model: ${modelType}): schema not found in migration.schemas.multiModels`,
        );
      }

      state.operations.push({
        type: "seed_multimodel_instances_type",
        modelType,
        documentType,
        documents,
        schema: documentSchema,
      });
      return builder;
    },

    transform(rule) {
      // Extract schema for this specific type from options
      const typeSchema = fieldsOrUndefined(
        options.schemas?.multiModels?.[modelType]?.[documentType],
      );

      // Extract parent schema if available
      const parentTypeSchema = fieldsOrUndefined(
        options.parentSchemas?.multiModels?.[modelType]?.[documentType],
      );

      if (!typeSchema) {
        throw new Error(
          `Cannot transform type ${documentType} in multi-model instances of model ${modelType}: schema not found in migration.schemas.multiModels`,
        );
      }

      state.operations.push({
        type: "transform_multimodel_instances_type",
        modelType,
        documentType,
        up: erased(rule.up),
        down: erased(rule.down),
        schema: typeSchema,
        parentSchema: parentTypeSchema,
        irreversible: rule.irreversible,
        lossy: rule.lossy,
      });

      // Mark migration as irreversible if the transform is marked as such
      if (rule.irreversible) {
        state.mark({ type: "irreversible" });
      }

      // Mark migration as lossy if the transform is marked as such
      if (rule.lossy) {
        state.mark({ type: "lossy" });
      }

      return builder;
    },
    deleteWhere(where) {
      refuseServerJavaScriptIn("deleteWhere", where, "where");
      assertWhereKeys(
        where,
        ["_type"],
        `multiModelInstances "${modelType}" type "${documentType}"`,
      );
      state.operations.push({
        type: "delete_multimodel_instances_documents",
        modelType,
        documentType,
        where,
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    end() {
      return parentBuilder;
    },
  };

  return builder;
}

/**
 * Creates a scoped-multi-collection type builder.
 */
function createScopedMultiCollectionTypeBuilder(
  state: MigrationState,
  collectionName: string,
  documentType: string,
  parentBuilder: ScopedMultiCollectionBuilder,
  options: MigrationBuilderOptions,
): ScopedMultiCollectionTypeBuilder {
  function typeSchema() {
    const schema =
      options.schemas?.scopedMultiCollections?.[collectionName]?.types?.[
        documentType
      ];
    if (!schema) {
      throw new Error(
        `Cannot configure type "${documentType}" in scoped multi-collection ` +
          `"${collectionName}": schema not found in ` +
          `migration.schemas.scopedMultiCollections`,
      );
    }
    return fieldsOf(schema);
  }

  const builder: ScopedMultiCollectionTypeBuilder = {
    seed(scope, documents) {
      state.operations.push({
        type: "seed_scoped_multicollection_type",
        collectionName,
        scope,
        documentType,
        documents,
        schema: typeSchema(),
      });
      return builder;
    },

    transform(rule) {
      const schema = typeSchema();
      const parentSchema = fieldsOrUndefined(
        options.parentSchemas?.scopedMultiCollections?.[collectionName]
          ?.types?.[documentType],
      );

      state.operations.push({
        type: "transform_scoped_multicollection_type",
        collectionName,
        documentType,
        up: erased(rule.up),
        down: erased(rule.down),
        schema,
        parentSchema,
        scopeFilter: rule.scopeFilter,
        reads: rule.reads,
        lookups: transformLookups(
          rule.lookups,
          collectionName,
          `transform ${collectionName}.${documentType}`,
        ),
        irreversible: rule.irreversible,
        lossy: rule.lossy,
      });

      if (rule.irreversible) state.mark({ type: "irreversible" });
      if (rule.lossy) state.mark({ type: "lossy" });

      return builder;
    },

    deleteWhere(where, options) {
      refuseServerJavaScriptIn("deleteWhere", where, "where");
      assertWhereKeys(
        where,
        ["_type", "_scope"],
        `scopedMultiCollection "${collectionName}" type "${documentType}"`,
      );
      state.operations.push({
        type: "delete_scoped_multicollection_documents",
        collectionName,
        documentType,
        where,
        scopeFilter: options?.scopeFilter,
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    dedupe(options) {
      refuseServerJavaScriptIn("dedupe", options.where, "where");
      const context = `scopedMultiCollection "${collectionName}" type "${documentType}"`;
      if (options.where) {
        assertWhereKeys(options.where, ["_type", "_scope"], context);
      }
      state.operations.push({
        type: "dedupe_scoped_multicollection_documents",
        collectionName,
        documentType,
        by: dedupeKeys(options.by, context),
        keep: options.keep ?? "first",
        ...(options.where ? { where: options.where } : {}),
        ...(options.scopeFilter ? { scopeFilter: options.scopeFilter } : {}),
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    applyComputed(field) {
      computedTopology(options.schemas ?? {}).field(documentType, field);
      state.operations.push({
        type: "apply_computed_scoped_multicollection_type",
        collectionName,
        documentType,
        field,
      });
      return builder;
    },

    end() {
      return parentBuilder;
    },
  };

  return builder;
}

/**
 * Creates a scoped-multi-collection builder.
 */
function createScopedMultiCollectionBuilder(
  state: MigrationState,
  collectionName: string,
  mainBuilder: MigrationBuilder,
  options: MigrationBuilderOptions,
): ScopedMultiCollectionBuilder {
  const builder: ScopedMultiCollectionBuilder = {
    type(typeName) {
      return createScopedMultiCollectionTypeBuilder(
        state,
        collectionName,
        typeName,
        builder,
        options,
      );
    },
    deleteType(typeName) {
      const parentTypeSchema = fieldsOrUndefined(
        options.parentSchemas?.scopedMultiCollections?.[collectionName]
          ?.types?.[typeName],
      );

      state.operations.push({
        type: "delete_scoped_multicollection_type",
        collectionName,
        documentType: typeName,
        parentSchema: parentTypeSchema,
      });

      // Deleting a type is irreversible (we can't restore the data)
      state.mark({ type: "irreversible" });

      return builder;
    },
    moveType(typeName, target) {
      if (target.into === collectionName) {
        throw new Error(
          `Cannot move ${collectionName}.${typeName} into the collection it is in`,
        );
      }
      const targetTypes =
        options.schemas?.scopedMultiCollections?.[target.into]?.types;
      if (targetTypes !== undefined && !(typeName in targetTypes)) {
        throw new Error(
          `Cannot move ${collectionName}.${typeName} into ${target.into}: the type is not declared in migration.schemas.scopedMultiCollections["${target.into}"]`,
        );
      }
      state.operations.push({
        type: "move_scoped_multicollection_type",
        collectionName,
        documentType: typeName,
        into: { collection: target.into },
      });
      return builder;
    },
    end() {
      return mainBuilder;
    },
  };
  return builder;
}

const TIME_SERIES_REFUSALS: Readonly<Record<string, string>> = {
  transform:
    "a migration transform rewrites each document with replaceOne, which MongoDB does not support on a time series collection. Measurements are immutable: create a new time series collection and copy them in the new shape, or keep the schema compatible with the stored ones",
  seed: "a seed upserts its documents by _id so a retried migration does not duplicate them, and MongoDB cannot upsert into a time series collection",
  dedupe: "nothing is unique in a time series collection; deduplicate on read",
  deleteWhere:
    "delete measurements at runtime with timeSeriesCollection().deleteMany, outside the migration",
};

function timeSeriesDefinitionOf(
  schemas: SchemasDefinition | undefined,
  name: string,
): TimeSeriesDefinition | undefined {
  return schemas?.timeSeriesCollections?.[name];
}

/**
 * Refuses a regular-collection operation aimed at a time series collection,
 * when the migration is defined rather than when the server rejects it.
 */
function refuseTimeSeriesTarget(
  options: MigrationBuilderOptions,
  name: string,
  operation: string,
  reason: string,
): void {
  if (
    timeSeriesDefinitionOf(options.schemas, name) === undefined &&
    timeSeriesDefinitionOf(options.parentSchemas, name) === undefined
  ) {
    return;
  }
  throw new Error(
    `${operation}: "${name}" is a time series collection (migration.schemas.timeSeriesCollections); ${reason}`,
  );
}

function createTimeSeriesCollectionBuilder(
  state: MigrationState,
  collectionName: string,
  mainBuilder: MigrationBuilder,
  options: MigrationBuilderOptions,
): TimeSeriesCollectionBuilder {
  const builder: TimeSeriesCollectionBuilder = {
    updateOptions() {
      const context = `timeSeriesCollection("${collectionName}").updateOptions()`;
      const current = timeSeriesDefinitionOf(options.schemas, collectionName);
      if (!current) {
        throw new Error(
          `${context}: schema not found in migration.schemas.timeSeriesCollections`,
        );
      }
      const parent = timeSeriesDefinitionOf(
        options.parentSchemas,
        collectionName,
      );
      if (!parent) {
        throw new Error(
          `${context}: "${collectionName}" is not in the parent migration, so there is nothing to update; createTimeSeriesCollection("${collectionName}") creates it with these options`,
        );
      }
      const plan = planTimeSeriesChange(parent.options, current.options);
      if (plan.blocked.length > 0) {
        throw new Error(
          `${context}: not applicable. ${plan.blocked.join("; ")}. MongoDB fixes these options when the collection is created; restore them in migration.schemas, or create a new time series collection`,
        );
      }
      state.operations.push({
        type: "update_timeseries_options",
        collectionName,
        schema: current,
        parentSchema: parent,
        ...(plan.irreversible && { irreversible: true }),
      });
      if (plan.irreversible) state.mark({ type: "irreversible" });
      return builder;
    },
    end() {
      return mainBuilder;
    },
  };

  // Not in the type, on purpose: these exist so that a migration ported
  // from a regular collection fails with the reason, not with "is not a
  // function" or, worse, a server error halfway through.
  for (const [operation, reason] of Object.entries(TIME_SERIES_REFUSALS)) {
    Object.defineProperty(builder, operation, {
      enumerable: false,
      value: () => {
        throw new Error(
          `timeSeriesCollection("${collectionName}").${operation}() is not available: ${reason}`,
        );
      },
    });
  }
  return builder;
}

/**
 * Creates the main migration builder with functional operations
 */
function createMigrationBuilder(
  state: MigrationState,
  options: MigrationBuilderOptions,
): MigrationBuilder {
  const builder: MigrationBuilder = {
    createCollection(name) {
      refuseTimeSeriesTarget(
        options,
        name,
        `createCollection("${name}")`,
        `create it with createTimeSeriesCollection("${name}")`,
      );
      // Extract schema for this collection from options
      const collectionSchema = options.schemas?.collections?.[name];

      if (!collectionSchema) {
        throw new Error(
          `Cannot create collection ${name}: schema not found in migration.schemas.collections`,
        );
      }

      state.operations.push({
        type: "create_collection",
        collectionName: name,
        schema: collectionSchema,
      });

      // Creating a collection makes the migration lossy (rollback drops the collection)
      state.mark({ type: "lossy" });

      return createCollectionBuilder(state, name, options);
    },

    collection(name) {
      refuseTimeSeriesTarget(
        options,
        name,
        `collection("${name}")`,
        `its documents cannot be transformed, seeded or deduplicated (MongoDB supports neither replaceOne nor upsert there). Use timeSeriesCollection("${name}")`,
      );
      return createCollectionBuilder(state, name, options);
    },

    createMultiCollection(name) {
      // Extract schema for this multi-collection from options
      const multiCollectionSchema = options.schemas?.multiCollections?.[name];
      if (!multiCollectionSchema) {
        throw new Error(
          `Cannot create multi-collection ${name}: schema not found in migration.schemas.multiCollections`,
        );
      }

      state.operations.push({
        type: "create_multicollection",
        collectionName: name,
        schema: multiCollectionSchema,
      });

      // Creating a multi-collection makes the migration lossy (rollback drops the collection)
      state.mark({ type: "lossy" });

      return createMultiCollectionBuilder(state, name, builder, options);
    },

    multiCollection(name) {
      return createMultiCollectionBuilder(state, name, builder, options);
    },

    createMultiModelInstance(collectionName, modelType) {
      const multiSchema = options.schemas?.multiModels?.[modelType];
      if (!multiSchema) {
        throw new Error(
          `Cannot create multi-collection instance ${collectionName} of type ${modelType}: schema not found in migration.schemas.multiModels`,
        );
      }

      state.operations.push({
        type: "create_multimodel_instance",
        collectionName,
        modelType,
        schema: multiSchema,
      });

      // Creating a multi-collection instance makes the migration lossy (rollback drops the collection)
      state.mark({ type: "lossy" });

      return createMultiModelInstanceBuilder(
        state,
        collectionName,
        modelType,
        builder,
        options,
      );
    },

    multiModelInstance(collectionName, modelType) {
      return createMultiModelInstanceBuilder(
        state,
        collectionName,
        modelType,
        builder,
        options,
      );
    },

    multiModelInstances(modelType) {
      return createMultiModelInstancesBuilder(
        state,
        modelType,
        builder,
        options,
      );
    },

    createScopedMultiCollection(name) {
      const schema = options.schemas?.scopedMultiCollections?.[name];
      if (!schema) {
        throw new Error(
          `Cannot create scoped multi-collection ${name}: schema not found ` +
            `in migration.schemas.scopedMultiCollections`,
        );
      }

      state.operations.push({
        type: "create_scoped_multicollection",
        collectionName: name,
        schema,
      });

      // Creating a collection makes rollback lossy (it drops the collection).
      state.mark({ type: "lossy" });

      return createScopedMultiCollectionBuilder(state, name, builder, options);
    },

    scopedMultiCollection(name) {
      return createScopedMultiCollectionBuilder(state, name, builder, options);
    },

    createTimeSeriesCollection(name) {
      const definition = timeSeriesDefinitionOf(options.schemas, name);
      if (!definition) {
        throw new Error(
          `Cannot create time series collection ${name}: schema not found in migration.schemas.timeSeriesCollections`,
        );
      }
      if (!isTimeSeriesDefinition(definition)) {
        throw new Error(
          `Cannot create time series collection ${name}: migration.schemas.timeSeriesCollections["${name}"] must come from defineTimeSeries({...})`,
        );
      }
      assertTimeSeriesOptions(
        definition.options,
        `createTimeSeriesCollection("${name}")`,
      );

      state.operations.push({
        type: "create_timeseries_collection",
        collectionName: name,
        schema: definition,
      });

      // Creating a collection makes rollback lossy (it drops the collection).
      state.mark({ type: "lossy" });

      return createTimeSeriesCollectionBuilder(state, name, builder, options);
    },

    timeSeriesCollection(name) {
      return createTimeSeriesCollectionBuilder(state, name, builder, options);
    },

    flow(config) {
      refuseServerJavaScriptIn("flow", config.from.where, "from.where");
      for (const name of [config.from.collection, config.into.collection]) {
        refuseTimeSeriesTarget(
          options,
          name,
          "flow",
          "a flow writes with upserts and consumes with deletes by _id, which a time series collection does not support",
        );
      }
      const sourceDisposition = config.source ?? "keep";
      const irreversible = sourceDisposition === "consume";
      // The target may be a plain collection, a multi-collection, or a scoped
      // multi-collection. Only a plain collection has ONE id prefix: a typed
      // collection mints `<_type>:<id>` per sub-type, and the sub-type is a
      // property of each mapped document. Reading the first sub-type's `_id`
      // here answered for the whole operation and was wrong twice over: sub-type
      // entries carry no `_id` (a multi-collection derives it from the type
      // name), so the lookup yielded `undefined` and every flowed document was
      // written with a bare, prefix-less id that the read validator then
      // rejects. The applier derives the prefix per document instead.
      const targetName = config.into.collection;
      const targetIsTyped =
        options.schemas?.multiCollections?.[targetName] !== undefined ||
        options.schemas?.scopedMultiCollections?.[targetName] !== undefined;
      const targetIdSchema = targetIsTyped
        ? undefined
        : fieldsOrUndefined(options.schemas?.collections?.[targetName])?._id;

      state.operations.push({
        type: "flow",
        from: config.from,
        into: config.into,
        map: config.map,
        sourceDisposition,
        targetIdSchema,
        targetIsTyped,
        irreversible,
      });

      // A move cannot be rolled back in régime A (no provenance log).
      if (irreversible) {
        state.mark({ type: "irreversible" });
      }

      return builder;
    },

    flowToScope(config) {
      if (config.from.kind === "collection") {
        refuseServerJavaScriptIn(
          "flowToScope",
          config.from.where,
          "from.where",
        );
        refuseTimeSeriesTarget(
          options,
          config.from.name,
          "flowToScope",
          "a time series collection cannot be the source of a flow",
        );
      }
      state.operations.push({
        type: "flow_to_scope",
        from: config.from,
        into: config.into,
        scope: config.scope,
        toType: config.toType,
        map: config.map,
        onConflict: config.onConflict,
        merge: config.merge,
        sourceDisposition: config.source ?? "keep",
        // Consolidations are forward-only — a merge has no general inverse.
        irreversible: true,
      });
      state.mark({ type: "irreversible" });
      return builder;
    },

    updateIndexes(collectionName) {
      refuseTimeSeriesTarget(
        options,
        collectionName,
        `updateIndexes("${collectionName}")`,
        "its indexes are synchronised with its declaration at the end of every migration, nothing to call",
      );
      // Extract schema for this collection from options
      const collectionSchema = fieldsOrUndefined(
        options.schemas?.collections?.[collectionName],
      );

      if (!collectionSchema) {
        throw new Error(
          `Cannot update indexes for ${collectionName}: schema not found in migration.schemas.collections`,
        );
      }

      state.operations.push({
        type: "update_indexes",
        collectionName,
        schema: collectionSchema,
      });

      // Updating indexes is lossy (rollback doesn't restore old indexes)
      state.mark({ type: "lossy" });

      return builder;
    },

    renameCollection(from, to, renameOptions) {
      for (const name of [from, to]) {
        refuseTimeSeriesTarget(
          options,
          name,
          `renameCollection("${from}", "${to}")`,
          "MongoDB cannot rename a time series collection",
        );
      }
      const dropTarget = renameOptions?.dropTarget ?? false;
      state.operations.push({
        type: "rename_collection",
        from,
        to,
        dropTarget,
        // Dropping an existing target can't be rolled back.
        lossy: dropTarget,
      });
      // A plain rename is reversible (down renames back); dropTarget loses the
      // overwritten target.
      if (dropTarget) state.mark({ type: "lossy" });
      return builder;
    },

    markMultiModelType(collectionName, modelType) {
      state.operations.push({
        type: "mark_as_multimodel",
        collectionName,
        modelType,
      });

      return createMultiModelInstanceBuilder(
        state,
        collectionName,
        modelType,
        builder,
        options,
      );
    },

    compile() {
      return state;
    },
  };

  return builder;
}

/**
 * Creates a new migration builder instance
 *
 * This factory function creates a new migration builder with the provided
 * options and an initial empty state. The builder uses a fluent API pattern
 * for defining migration operations.
 *
 * @param options - Configuration options including schema definitions
 * @param initState - Optional initial state to start from
 * @returns A new migration builder instance
 *
 * @example
 * ```typescript
 * import { migrationBuilder } from "@diister/mongodbee/migration";
 *
 * const schemas = {
 *   collections: {
 *     users: {
 *       _id: v.string(),
 *       name: v.string(),
 *       email: v.pipe(v.string(), v.email())
 *     }
 *   }
 * };
 *
 * const migration = migrationBuilder({ schemas })
 *   .createCollection("users")
 *     .seed([
 *       { name: "Alice", email: "alice@example.com" },
 *       { name: "Bob", email: "bob@example.com" }
 *     ])
 *     .end()
 *   .compile();
 * ```
 */
export function migrationBuilder(
  options: MigrationBuilderOptions,
  initState?: MigrationState,
): MigrationBuilder {
  const state = initState ?? createMigrationState();
  return createMigrationBuilder(state, options);
}

/**
 * Returns the operations that cannot be reversed.
 *
 * An operation is irreversible if it carries an explicit `irreversible: true`
 * flag, or if it is a destructive type-deletion (the deleted documents
 * cannot be reconstructed on rollback).
 *
 * @param operations - The migration operations to scan
 * @returns The subset that is irreversible
 */
export function getIrreversibleOperations(
  operations: MigrationRule[],
): MigrationRule[] {
  return operations.filter(
    (op) =>
      ("irreversible" in op && op.irreversible === true) ||
      op.type === "delete_multicollection_type" ||
      op.type === "delete_multimodel_instances_type" ||
      op.type === "delete_scoped_multicollection_type" ||
      op.type === "delete_multicollection_documents" ||
      op.type === "delete_collection_documents" ||
      op.type === "delete_multimodel_instance_documents" ||
      op.type === "delete_multimodel_instances_documents" ||
      op.type === "delete_scoped_multicollection_documents" ||
      op.type === "dedupe_collection_documents" ||
      op.type === "dedupe_multicollection_documents" ||
      op.type === "dedupe_scoped_multicollection_documents",
  );
}

/**
 * Returns the transform operations explicitly flagged `lossy` — they can be
 * rolled back but the original data cannot be fully restored.
 *
 * @param operations - The migration operations to scan
 * @returns The subset flagged lossy
 */
export function getLossyOperations(
  operations: MigrationRule[],
): MigrationRule[] {
  return operations.filter((op) => "lossy" in op && op.lossy === true);
}

/**
 * Type guard to check if an operation is a create collection rule
 *
 * @param operation - The migration operation to check
 * @returns True if the operation is a create collection rule
 */
export function isCreateCollectionRule(
  operation: MigrationRule,
): operation is CreateCollectionRule {
  return operation.type === "create_collection";
}

/**
 * Type guard to check if an operation is a seed collection rule
 *
 * @param operation - The migration operation to check
 * @returns True if the operation is a seed collection rule
 */
export function isSeedCollectionRule(
  operation: MigrationRule,
): operation is SeedCollectionRule {
  return operation.type === "seed_collection";
}

/**
 * Type guard to check if an operation is a transform collection rule
 *
 * @param operation - The migration operation to check
 * @returns True if the operation is a transform collection rule
 */
export function isTransformCollectionRule(
  operation: MigrationRule,
): operation is TransformCollectionRule {
  return operation.type === "transform_collection";
}

/**
 * Utility function to get a summary of migration operations
 *
 * @param state - The migration state to summarize
 * @returns A summary object with operation counts and properties
 *
 * @example
 * ```typescript
 * const summary = getMigrationSummary(migrationState);
 * console.log(`Creates ${summary.creates} collections`);
 * console.log(`Seeds ${summary.seeds} collections`);
 * console.log(`Transforms ${summary.transforms} collections`);
 * console.log(`Is reversible: ${!summary.isIrreversible}`);
 * ```
 */
export function getMigrationSummary(state: MigrationState): {
  creates: number;
  seeds: number;
  transforms: number;
  deletes: number;
  totalOperations: number;
  isIrreversible: boolean;
  properties: Array<MigrationProperty["type"]>;
} {
  const summary = {
    creates: 0,
    seeds: 0,
    transforms: 0,
    deletes: 0,
    totalOperations: state.operations.length,
    isIrreversible: state.hasProperty("irreversible"),
    properties: state.properties.map((p) => p.type),
  };

  for (const operation of state.operations) {
    switch (operation.type) {
      case "create_collection":
      case "create_timeseries_collection":
        summary.creates++;
        break;
      case "seed_collection":
        summary.seeds++;
        break;
      case "transform_collection":
        summary.transforms++;
        break;
      case "delete_collection_documents":
      case "delete_multicollection_documents":
      case "delete_multimodel_instance_documents":
      case "delete_multimodel_instances_documents":
      case "delete_scoped_multicollection_documents":
      case "dedupe_collection_documents":
      case "dedupe_multicollection_documents":
      case "dedupe_scoped_multicollection_documents":
      case "delete_multicollection_type":
      case "delete_multimodel_instances_type":
      case "delete_scoped_multicollection_type":
        summary.deletes++;
        break;
    }
  }

  return summary;
}
