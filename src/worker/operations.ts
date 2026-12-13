import { runCopyDispatch } from "../media/reuse-dispatch";
import type { WorkerContext } from "./context";

// These handlers perform only synchronous, fenced SQLite transitions. They must
// keep draining even while the old journal's async reconciliation is blocked.
export function startOperationWorker(ctx: Pick<WorkerContext, "repo" | "shouldStop">, log: (message: string) => void) {
  let pruneAt = 0;
  function tick() {
    if (ctx.shouldStop?.()) return;
    try {
      for (let i = 0; i < 8 && !ctx.shouldStop?.(); i++) {
        if (!runCopyDispatch(ctx.repo)) break;
      }
    } catch {
      log("[operations] Could not dispatch copy checks; uncommitted leases will expire");
    }
    const now = Date.now();
    if (now < pruneAt || ctx.shouldStop?.()) return;
    try {
      const count = ctx.repo.operations.prune(now - 30 * 86_400_000);
      // Drain large backlogs one page per tick without blocking the worker.
      pruneAt = count === 100 ? now : now + 3_600_000;
    } catch {
      pruneAt = now + 60_000;
      log("[operations] Could not prune completed history");
    }
  }
  tick();
  const timer = setInterval(tick, 5000);
  return () => clearInterval(timer);
}
