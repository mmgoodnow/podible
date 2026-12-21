import type { OperationStore } from "../db/operations";
import { runCopyDispatch } from "../media/reuse-dispatch";
import { observeTransfers } from "./metrics-operation";
import { exclusivePending } from "./operation-admission";

// Drain independent work without occupying a media acquisition slot.
export function startOperationWorker(ctx: Parameters<typeof observeTransfers>[0] & {
    itemServices?: Parameters<typeof runCopyDispatch>[2];
    repo: Parameters<typeof runCopyDispatch>[0] & { operations: Pick<OperationStore, "prune" | "pruneSyncHistory"> };
  },
    log: (message: string) => void, draining?: () => boolean) {
  const locks = ctx.activeLocks ??= new Set();
  let observation: Promise<void> | undefined;
  let pruneAt = 0;
  function tick() {
    if (ctx.shouldStop?.()) return;
    try {
      for (let i = 0; i < 8 && !ctx.shouldStop?.(); i++) {
        if (!runCopyDispatch(ctx.repo,undefined,ctx.itemServices)) break;
      }
    } catch {
      log("[operations] Could not dispatch copy checks; uncommitted leases will expire");
    }
    if (draining?.()) return;
    if (!exclusivePending(locks)) {
      observation ??= observeTransfers({
        repo: ctx.repo, activeLocks: locks, shouldStop: ctx.shouldStop, transferMetricsAdapters: ctx.transferMetricsAdapters,
      }).then(() => {}, () => {
        log("[operations] Transfer observation failed; the next observation will retry");
      }).finally(() => { observation = undefined; });
    }
    const now = Date.now();
    if (now < pruneAt || ctx.shouldStop?.()) return;
    try {
      const before = now - 30 * 86_400_000;
      const count = ctx.repo.operations.prune(before);
      const syncs = ctx.repo.operations.pruneSyncHistory(before);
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
