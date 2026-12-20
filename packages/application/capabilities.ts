export type Lease = { assertOperationActive?: () => void };
export type LogSink = { onLog?: (message: string) => void };

export function assertActive(ctx?: Lease) {
  ctx?.assertOperationActive?.();
}

export function log(ctx: LogSink, message: string) {
  if (ctx.onLog) ctx.onLog(message);
  else console.log(message);
}
