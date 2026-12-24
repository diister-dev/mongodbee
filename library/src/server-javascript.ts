import * as m from "mongodb";

export type ServerJavaScriptOperator = "$where" | "$function" | "$accumulator";

const SERVER_JAVASCRIPT_OPERATORS: ReadonlySet<string> =
  new Set<ServerJavaScriptOperator>(["$where", "$function", "$accumulator"]);

/** A filter, update, pipeline or option held `$where`, `$function` or `$accumulator` as a key; nothing was sent. */
export class ServerJavaScriptError extends Error {
  override readonly name = "ServerJavaScriptError";
  readonly operator: ServerJavaScriptOperator;
  readonly path: string;
  readonly method: string;

  constructor(
    method: string,
    found: { operator: ServerJavaScriptOperator; path: string },
  ) {
    super(
      `${method}: server-side JavaScript is refused: ${found.operator} at ${found.path}; declare allowServerJavaScript: true on the collection to allow it`,
    );
    this.operator = found.operator;
    this.path = found.path;
    this.method = method;
  }
}

type Found = { operator: ServerJavaScriptOperator; path: string };

function isOperator(key: string): key is ServerJavaScriptOperator {
  return SERVER_JAVASCRIPT_OPERATORS.has(key);
}

function isOpaqueValue(value: object): boolean {
  return (
    "_bsontype" in value ||
    value instanceof Date ||
    value instanceof RegExp ||
    value instanceof ArrayBuffer ||
    ArrayBuffer.isView(value)
  );
}

function entriesOf(value: object): Iterable<readonly [unknown, unknown]> {
  return value instanceof Map ? value.entries() : Object.entries(value);
}

function at(path: string, key: string): string {
  return path === "" ? key : `${path}.${key}`;
}

function findServerJavaScript(value: unknown, path = ""): Found | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) {
      const found = findServerJavaScript(value[index], `${path}[${index}]`);
      if (found) return found;
    }
    return undefined;
  }
  if (isOpaqueValue(value)) return undefined;
  const serialized = (value as { toBSON?: unknown }).toBSON;
  if (typeof serialized === "function") {
    return findServerJavaScript(serialized.call(value), path);
  }
  for (const [key, child] of entriesOf(value)) {
    if (typeof key !== "string") continue;
    const keyPath = at(path, key);
    if (isOperator(key)) return { operator: key, path: keyPath };
    const found = findServerJavaScript(child, keyPath);
    if (found) return found;
  }
  return undefined;
}

export function refuseServerJavaScriptIn(
  method: string,
  value: unknown,
  path = "",
): void {
  const found = findServerJavaScript(value, path);
  if (found) throw new ServerJavaScriptError(method, found);
}

type ArgumentRole =
  | "filter"
  | "update"
  | "pipeline"
  | "options"
  | "operations"
  | "replacement"
  | "key";

const FILTER_READ: readonly ArgumentRole[] = ["filter", "options"];
const FILTER_UPDATE: readonly ArgumentRole[] = ["filter", "update", "options"];
const FILTER_REPLACE: readonly ArgumentRole[] = [
  "filter",
  "replacement",
  "options",
];
const PIPELINE: readonly ArgumentRole[] = ["pipeline", "options"];

const ARGUMENT_ROLES: ReadonlyMap<string, readonly ArgumentRole[]> = new Map(
  Object.entries({
    find: FILTER_READ,
    findOne: FILTER_READ,
    countDocuments: FILTER_READ,
    distinct: ["key", "filter", "options"],
    aggregate: PIPELINE,
    watch: PIPELINE,
    updateOne: FILTER_UPDATE,
    updateMany: FILTER_UPDATE,
    replaceOne: FILTER_REPLACE,
    deleteOne: FILTER_READ,
    deleteMany: FILTER_READ,
    findOneAndDelete: FILTER_READ,
    findOneAndReplace: FILTER_REPLACE,
    findOneAndUpdate: FILTER_UPDATE,
    bulkWrite: ["operations", "options"],
    initializeOrderedBulkOp: ["options"],
    initializeUnorderedBulkOp: ["options"],
  }),
);

const BULK_STORED_DOCUMENT: Readonly<Record<string, string>> = {
  insertOne: "document",
  replaceOne: "replacement",
};

function refuseBulkOperations(operations: unknown, method = "bulkWrite"): void {
  if (!Array.isArray(operations)) {
    refuseServerJavaScriptIn(method, operations, "operations");
    return;
  }
  for (const [index, operation] of operations.entries()) {
    if (typeof operation !== "object" || operation === null) continue;
    for (const [kind, spec] of Object.entries(operation)) {
      if (typeof spec !== "object" || spec === null) continue;
      const kindPath = `operations[${index}].${kind}`;
      for (const [field, value] of Object.entries(spec)) {
        if (field !== BULK_STORED_DOCUMENT[kind]) {
          refuseServerJavaScriptIn(method, value, at(kindPath, field));
        }
      }
    }
  }
}

function withoutSession(options: unknown): unknown {
  if (typeof options !== "object" || options === null) return options;
  const { session: _session, ...rest } = options as { session?: unknown };
  return rest;
}

function refuseArguments(
  method: string,
  roles: readonly ArgumentRole[],
  args: readonly unknown[],
): void {
  for (const [position, role] of roles.entries()) {
    const argument = args[position];
    if (role === "operations") refuseBulkOperations(argument);
    else if (role === "options")
      refuseServerJavaScriptIn(method, withoutSession(argument), role);
    else if (role !== "replacement" && role !== "key") {
      refuseServerJavaScriptIn(method, argument, role);
    }
  }
}

function withoutClientSession(value: unknown): unknown {
  if (value instanceof m.ClientSession) return undefined;
  if (typeof value !== "object" || value === null) return value;
  if (!((value as { session?: unknown }).session instanceof m.ClientSession)) {
    return value;
  }
  const { session: _session, ...rest } = value as { session?: unknown };
  return rest;
}

type ChainCheck = (method: string, args: readonly unknown[]) => void;

function refuseEveryArgument(owner: string): ChainCheck {
  return (method, args) => {
    for (const [position, argument] of args.entries()) {
      refuseServerJavaScriptIn(
        `${owner}.${method}`,
        withoutClientSession(argument),
        `args[${position}]`,
      );
    }
  };
}

const refuseCursorArguments = refuseEveryArgument("cursor");

const BULK_STORES_DOCUMENT: ReadonlySet<string> = new Set([
  "insert",
  "replaceOne",
]);

const refuseBulkArguments: ChainCheck = (method, args) => {
  if (BULK_STORES_DOCUMENT.has(method)) return;
  if (method === "raw") refuseBulkOperations([args[0]], "bulk.raw");
  else refuseEveryArgument("bulk")(method, args);
};

const guardedChains = new WeakMap<object, object>();

function isThenable(value: object): boolean {
  return typeof (value as { then?: unknown }).then === "function";
}

function isBulkOperation(value: object): boolean {
  return (
    value instanceof m.OrderedBulkOperation ||
    value instanceof m.UnorderedBulkOperation
  );
}

function guardResult(result: unknown): unknown {
  if (typeof result !== "object" || result === null) return result;
  const known = guardedChains.get(result);
  if (known !== undefined) return known;
  if (result instanceof m.AbstractCursor) {
    return guardChain(result, refuseCursorArguments, false);
  }
  if (isBulkOperation(result)) {
    return guardChain(result, refuseBulkArguments, true);
  }
  return result;
}

function guardChain<T extends object>(
  target: T,
  check: ChainCheck,
  guardsEveryObject: boolean,
): T {
  const proxy: T = new Proxy(target, {
    get(object, property) {
      const value = Reflect.get(object, property, object);
      if (typeof value !== "function") return value;
      const method = String(property);
      return (...args: unknown[]) => {
        check(method, args);
        const result: unknown = value.apply(object, args);
        if (result === object) return proxy;
        const guarded = guardResult(result);
        if (
          guarded === result &&
          guardsEveryObject &&
          typeof result === "object" &&
          result !== null &&
          !isThenable(result)
        ) {
          return guardChain(result, check, true);
        }
        return guarded;
      };
    },
  });
  guardedChains.set(target, proxy);
  return proxy;
}

export function refuseServerJavaScript<T extends m.Document>(
  target: m.Collection<T>,
  allowServerJavaScript: boolean | undefined,
): m.Collection<T> {
  if (allowServerJavaScript === true) return target;
  return new Proxy(target, {
    get(object, property, receiver) {
      const value = Reflect.get(object, property, receiver);
      if (typeof property !== "string" || typeof value !== "function") {
        return value;
      }
      const roles = ARGUMENT_ROLES.get(property);
      if (roles === undefined) {
        return function (this: unknown, ...args: unknown[]) {
          return guardResult(Reflect.apply(value, this, args));
        };
      }
      return (...args: unknown[]) => {
        refuseArguments(property, roles, args);
        return guardResult(value.apply(object, args));
      };
    },
  });
}
