import { watchPlexCompletions } from "../runtime/plex-completion";
import { executionDiagnostics } from "../runtime/execution-effects";
import { reportStalledOperations } from "../runtime/operation-metrics";
import { watchTorrentCompletions } from "../runtime/completion-signals";
import { log as workerLog } from "@podible/application/capabilities";
import { type WorkerContext } from "./context";
import { operationDispatcher } from "./operation-dispatcher";
import { observeRetentionDisk } from "../media/retention-filesystem";

// runWorker owns periodic enqueue, notification delivery and transfer samples.
// This runtime owns only application jobs. It never opens a replay journal.
export function createOperationRuntime(ctx: WorkerContext, directory?: string, plexEventFetcher?: typeof fetch,
  options: Pick<NonNullable<Parameters<typeof operationDispatcher>[1]>, "leaseMs" | "stallMs" | "processJob" | "chapterDeps" | "backfill" | "observeDisk"> = {}) {
  let stopping = false;
  const plex = watchPlexCompletions(async (source, prefix) => {
    if (!stopping) ctx.repo.operations.signalPublications(source, prefix);
  }, () => workerLog(ctx, "[operations] Plex notifications disconnected; verification continues"), plexEventFetcher);
  function connectPublisher() {
    const { plexUrl, plexToken } = ctx.getSettings().movies;
    plex.configure({url:plexUrl, token:plexToken});
  }
  // Reconnect parked readers even if no new publication starts this run.
  if (ctx.repo.operations.hasPendingPublications("plex:")) connectPublisher();
  ctx.activeLocks ??= new Set();
  const tick = operationDispatcher({ ...ctx, connectPublisher }, { observeDisk: observeRetentionDisk, ...options });
  const inFlight = new Set<Promise<void>>();
  const stopSignals = directory ? watchTorrentCompletions(directory, async (source, prefix) => {
    if (!stopping) ctx.repo.operations.signalTransfers(prefix ? undefined : source);
  }, () => workerLog(ctx, "[operations] Completion inbox unavailable; reopening")) : undefined;
  return {
    diagnostics() {
      const effects = executionDiagnostics();
      reportStalledOperations(effects);
      return { effects, reservations: inFlight.size };
    },
    async reconcile() {
      if (stopping || ctx.shouldStop?.() || inFlight.size >= 8) return;
      // One admission per worker tick bounds writer contention and leaves room
      // for the main thread, timers and completion callbacks between claims.
      const running = tick().then(() => {}, () => {
        workerLog(ctx, "[operations] Job interrupted; retry or recovery follows its stored state");
      }).finally(() => inFlight.delete(running));
      inFlight.add(running);
    },
    async stop() {
      stopping = true;
      await stopSignals?.();
      await Promise.all(inFlight);
      await plex.stop();
    },
  };
}
