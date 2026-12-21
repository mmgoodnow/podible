export type Lease = { assertOperationActive?: () => void };
export type LogSink = { onLog?: (message: string) => void };

// A Pick annotation alone would leave the store and its prototype reachable.
type Method = (...args: never[]) => unknown;
export function methods<T, K extends keyof T>(receiver: T & Record<K, Method>, ...names: K[]): Pick<T, K> {
  return Object.fromEntries(names.map(name => [name, receiver[name].bind(receiver)])) as Pick<T, K>;
}

export function assertActive(ctx?: Lease) {
  ctx?.assertOperationActive?.();
}

export function log(ctx: LogSink, message: string) {
  if (ctx.onLog) ctx.onLog(message);
  else console.log(message);
}
