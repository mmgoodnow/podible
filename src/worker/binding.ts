import type { Transition } from "@podible/operations/store";
import type { JobRow } from "../app-types";
import type { SyncTransactionCallback } from "../db-transaction";
import type { JobName, MachineJob, jobPolicy } from "../job-types";
import type { FeedDecisions } from "../media/feed-decisions";
import type { AcquisitionProgress, Intent } from "./acquisition-types";
import type { maintenanceReceipts } from "./maintenance-operation";
import type { Admission } from "./operation-admission";
import { consumeSelection } from "./job-operation";

export type AcquisitionKind = Exclude<MachineJob, "chapter_analysis" | "torrent_reuse_backfill">;
export type MaintenanceKind = { [K in JobName]: typeof jobPolicy[K]["mode"] extends "maintenance" ? K : never }[JobName];
export type HandlerKind = Exclude<JobName, MachineJob | MaintenanceKind>;
type FeedResult = "committed" | { status: number | null; retryAt: number | null; previous: string | null };
type State = Parameters<import("@podible/operations/store").Operations["checkpoint"]>[1];
export type Receipts = {
  feed(key: string): FeedResult | undefined;
  recordFeed(key: string, result: FeedResult): void;
  research(key: string): unknown;
  recordResearch(key: string, value: State): void;
};

export type BaseTurn = {
  job: JobRow;
  stage: string;
  state_json: string | null;
  generation: number;
  active(): void;
  check(): void;
  checkpoint(state: State, stage?: string): void;
  transaction<T>(action: SyncTransactionCallback<T>): T;
};

// Only a selector sees the turn. The operation specifies its own two arguments.
export type Turn<K extends JobName = JobName> = BaseTurn & (
  K extends HandlerKind ? { feedDecisions: FeedDecisions; syncReceipts: Receipts; deferProvider(ms: number): never }
  : K extends MaintenanceKind ? { maintenance: ReturnType<typeof maintenanceReceipts> }
  : K extends AcquisitionKind ? AcquisitionProgress & { copyReady(id: string): void } : {}
);

export type JobResult = "done" | Transition | (() => Transition);
type Result<K extends JobName> = K extends AcquisitionKind ? Intent | null : JobResult;
type Task<D, I, R> = (dependencies: D, input: I) => R | Promise<R>;

// Erase the heterogeneous argument pair only after checking the selector
// against its task. Neither the selector nor the registry reaches the task.
export type Binding<K extends JobName> = {
  readonly kind: K;
  readonly select: (admission: Admission, turn: Turn<K>) => {
    operation: Task<any, any, Result<K>>; dependencies: object; input: unknown;
  };
};

export function bind<K extends JobName, D extends object, I>(
  kind: K, operation: Task<D, I, Result<K>>,
  select: (turn: Turn<K>) => { dependencies: NoInfer<D>; input: NoInfer<I> },
): Binding<K> {
  return Object.freeze({
    kind,
    select(admission: Admission, turn: Turn<K>) {
      consumeSelection(admission, kind, turn.job);
      turn.check();
      const { dependencies, input } = select(turn);
      return { operation, dependencies, input };
    },
  });
}

type MethodKey<T, Async = unknown> = {
  [K in keyof T]-?: T[K] extends (...args: never[]) => infer R
    ? R extends PromiseLike<unknown> ? Async extends false ? never : K : K
    : never
}[keyof T] & string;

// Bind by explicit names once. Never expose the receiver, a method lookup,
// custom function properties, or a caller-controllable 'this'.
function project<T extends object, K extends keyof T & string>(receiver: T, keys: K[], fence?: Pick<BaseTurn, "transaction">) {
  const result = Object.create(null);
  for (const key of keys) {
    const fn = receiver[key];
    if (typeof fn !== "function" || key === "constructor") throw new Error("Invalid worker method: " + key);
    result[key] = fence
      ? (...args: unknown[]) => fence.transaction(() => Reflect.apply(fn, receiver, args))
      : (...args: unknown[]) => Reflect.apply(fn, receiver, args);
  }
  return Object.freeze(result) as Pick<T, K>;
}

export function methods<T extends object, K extends MethodKey<T>>(receiver: T, ...keys: K[]) {
  return project(receiver, keys);
}

export function writes<T extends object, K extends MethodKey<T, false>>(
  turn: Pick<BaseTurn, "transaction">, receiver: T, ...keys: K[]
) {
  return project(receiver, keys, turn);
}

// Combine a provider's real receiver with this invocation's deadline. An
// adapter must still project any credential-bearing arguments and results.
export function provider<A extends unknown[], R>(
  turn: Pick<BaseTurn, "active">, call: (...args: A) => Promise<R>
): (...args: A) => Promise<R> {
  return async (...args) => {
    turn.active();
    try { return await call(...args); }
    finally { turn.active(); }
  };
}
