import type { JobStore } from "../db/job-store";
import type { JobName } from "../job-types";
import type { Intent } from "./acquisition-types";
import type { Admission } from "./operation-admission";
import { consumeSelection } from "./job-operation";
import type { AcquisitionKind, BaseTurn, JobResult, Turn } from "./turn";

type Result<K extends JobName> = K extends AcquisitionKind ? Intent | null : JobResult;
type Task<D, I, R> = (dependencies: D, input: I) => R | Promise<R>;

// Erase the heterogeneous argument pair only after checking the selector
// against its task. Neither the selector nor the registry reaches the task.
export type Binding<K extends JobName> = {
  readonly kind: K;
  readonly select: (admission: Admission, turn: Turn<K>, scoped: JobStore) => {
    operation: Task<any, any, Result<K>>; dependencies: object; input: unknown;
  };
};

export function bind<K extends JobName, D extends object, I>(
  kind: K, operation: Task<D, I, Result<K>>,
  select: (turn: Turn<K>, scoped: JobStore) => { dependencies: NoInfer<D>; input: NoInfer<I> },
): Binding<K> {
  return Object.freeze({
    kind,
    select(admission: Admission, turn: Turn<K>, scoped: JobStore) {
      consumeSelection(admission, kind, turn.job);
      turn.check();
      const { dependencies, input } = select(turn, scoped);
      return { operation, dependencies, input };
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
