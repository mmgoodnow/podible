import { operations } from "../runtime/persistence/jobs";
import { bindCopyDispatch } from "./copy-clock";
import { observeTransfers } from "./metrics-operation";
import { exclusivePending } from "./operation-admission";

// Drain independent work without occupying a media acquisition slot.
export function startOperationWorker(ctx: Parameters<typeof observeTransfers>[0] & {
    itemServices?: Parameters<typeof bindCopyDispatch>[1];
  },
    log: (message: string) => void, draining?: () => boolean) {
  const locks = ctx.activeLocks ??= new Set();
  const dispatchCopy = bindCopyDispatch(ctx.db, ctx.itemServices);
  const history = operations(ctx.db);
  let observation: Promise<void> | undefined;
  let pruneAt = 0;
  function tick() {
    if (ctx.shouldStop?.()) return;
    try {
      for (let i = 0; i < 8 && !ctx.shouldStop?.(); i++) {
        if (!dispatchCopy()) break;
      }
    } catch {
      log("[operations] Could not dispatch copy checks; uncommitted leases will expire");
    }
    if (draining?.()) return;
    if (!exclusivePending(locks)) {
      observation ??= observeTransfers({
        db: ctx.db, activeLocks: locks, shouldStop: ctx.shouldStop, transferMetricsAdapters: ctx.transferMetricsAdapters,
      }).then(() => {}, () => {
        log("[operations] Transfer observation failed; the next observation will retry");
      }).finally(() => { observation = undefined; });
    }
    const now = Date.now();
    if (now < pruneAt || ctx.shouldStop?.()) return;
    try {
      const before = now - 30 * 86_400_000;
      const count = history.prune(before);
      const syncs = history.pruneSyncHistory(before);
      // Drain large backlogs one page per tick without blocking the worker.
      pruneAt = count === 100 || syncs === 20 ? now : now + 3_600_000;
    } catch {
      pruneAt = now + 60_000;
      log("[operations] Could not prune completed history");
    }
  }
  tick();
  const timer = setInterval(tick, 5000);
  return async () => { clearInterval(timer); await observation; };
}
