import type { JobStore } from "../db/job-store";
import type { JobName } from "../job-types";
import type { Intent } from "./acquisition-types";
import type { Admission } from "./operation-admission";
import { consumeSelection } from "./job-operation";
import type { AcquisitionKind, BaseTurn, JobResult, Turn } from "./turn";

export { methods } from "@podible/application/capabilities";

type Result<K extends JobName> = K extends AcquisitionKind ? Intent | null : JobResult;
type Task<D, I, R> = (dependencies: D, input: I) => R | Promise<R>;

// Keep the evidence reader paired with its exact argument types, even when
// multiple registrations share a persisted job name.
export type Evidence<R> = <T>(
  use: <D extends object, I>(operation: Task<D, I, R>, dependencies: D, input: I) => T
) => T;

export function evidence<D extends object, I, R>(
  operation: Task<D, I, R>, { dependencies, input }: { dependencies: NoInfer<D>; input: NoInfer<I> },
): Evidence<R> {
  return use => use(operation, dependencies, input);
}

export type Binding<K extends JobName> = {
  readonly kind: K;
  readonly select: (admission: Admission, turn: Turn<K>, scoped: JobStore) => Evidence<Result<K>>;
};

export function bind<K extends JobName, D extends object, I>(
  kind: K, operation: Task<D, I, Result<K>>,
  select: (turn: Turn<K>, scoped: JobStore) => { dependencies: NoInfer<D>; input: NoInfer<I> },
): Binding<K> {
  return bindSelected(kind, (turn, scoped) => evidence(operation, select(turn, scoped)));
}

export function bindSelected<K extends JobName>(
  kind: K, select: (turn: Turn<K>, scoped: JobStore) => Evidence<Result<K>>,
): Binding<K> {
  return Object.freeze({
    kind,
    select(admission: Admission, turn: Turn<K>, scoped: JobStore) {
      consumeSelection(admission, kind, turn.job);
      turn.check();
      return select(turn, scoped);
    },
  });
}

// Use a pre-bound synchronous command; the fence runs after BEGIN IMMEDIATE.
type Command = (...args: never[]) => unknown;
export function write<F extends Command>(
  turn: Pick<BaseTurn, "transaction">, command: F & (Extract<ReturnType<F>, PromiseLike<unknown>> extends never ? unknown : never),
): F;
export function write(turn: Pick<BaseTurn, "transaction">, command: Command): Command {
  return (...args) => turn.transaction(() => command(...args));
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

type SyncMethod<T> = {
  [K in keyof T]-?: T[K] extends Command
    ? Extract<ReturnType<T[K]>, PromiseLike<unknown>> extends never ? K : never
    : never
}[keyof T];

export function writes<T, K extends SyncMethod<T>>(
  turn: Pick<BaseTurn, "transaction">, receiver: T & Record<K, Command>, ...names: K[]
): Pick<T, K> {
  return Object.fromEntries(names.map(name => [name, write<Command>(turn, receiver[name].bind(receiver))])) as Pick<T, K>;
}
