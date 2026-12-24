import { contextVariable } from "./context-variable.ts";

export type AfterCommit = () => unknown;

interface TransactionScope {
  readonly afterCommit: AfterCommit[];
  readonly atCommit: (() => void)[];
  readonly runAfterCommit: (callback: AfterCommit) => Promise<void>;
  outcome: "running" | "committed" | "aborted";
}

const transactionScope = contextVariable<TransactionScope>(
  "mongodbee.transaction",
);

export interface TransactionRun<T> {
  readonly result: T;
  readonly afterCommit: readonly AfterCommit[];
}

export async function runInTransactionScope<T>(
  fn: () => Promise<T>,
  commit: () => Promise<void>,
  runAfterCommit: (callback: AfterCommit) => Promise<void>,
): Promise<TransactionRun<T>> {
  const scope: TransactionScope = {
    afterCommit: [],
    atCommit: [],
    runAfterCommit,
    outcome: "running",
  };
  try {
    const result = await transactionScope.run(scope, fn);
    try {
      await commit();
    } finally {
      for (const invalidate of scope.atCommit) invalidate();
    }
    scope.outcome = "committed";
    return { result, afterCommit: scope.afterCommit };
  } catch (error) {
    scope.outcome = "aborted";
    throw error;
  }
}

export function runOutsideTransactionScope<T>(fn: () => T): T {
  return transactionScope.run(undefined as unknown as TransactionScope, fn);
}

export function insideTransaction(): boolean {
  return transactionScope.get() !== undefined;
}

export function deferToCommit(action: () => void): void {
  transactionScope.get()?.atCommit.push(action);
}

export async function afterCommit(callback: AfterCommit): Promise<void> {
  const scope = transactionScope.get();
  if (scope?.outcome === "running") {
    scope.afterCommit.push(callback);
    return;
  }
  if (scope?.outcome === "aborted") return;
  await (scope ? scope.runAfterCommit(callback) : callback());
}
