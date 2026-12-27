import type { LibraryStore } from "../db/library-store";
import type { ServiceKind } from "../service-operations";
import type { Admission } from "./operation-admission";
import { consumeSelection } from "./operation-admission";
import type { BaseTurn, ServiceResult, Turn } from "./turn";

export { methods } from "@podible/application/capabilities";

type Task<D, I, R> = (dependencies: D, input: I) => R | Promise<R>;

// An operation and its exact input travel together, even after looking
// the binding up in the heterogeneous registry.
type Selected = <T>(
  use: <D extends object, I>(operation: Task<D, I, ServiceResult>, dependencies: D, input: I) => T
) => T;

export type Binding<K extends ServiceKind> = {
  readonly kind: K;
  readonly select: (admission: Admission, turn: Turn<K>, scoped: LibraryStore) => Selected;
};

export function bind<K extends ServiceKind, D extends object, I>(
  kind: K, operation: Task<D, I, ServiceResult>,
  select: (turn: Turn<K>, scoped: LibraryStore) => { dependencies: NoInfer<D>; input: NoInfer<I> },
): Binding<K> {
  return Object.freeze({
    kind,
    select(admission: Admission, turn: Turn<K>, scoped: LibraryStore): Selected {
      consumeSelection(admission, kind, turn.receipt);
      turn.check();
      const { dependencies, input } = select(turn, scoped);
      return use => use(operation, dependencies, input);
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
