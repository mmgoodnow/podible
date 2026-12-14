import { RecentWorkMatches } from "../media/feed-identity";
import { dirname } from "node:path";
import { handoffFence } from "./handoff";
import { createOperationRuntime } from "../worker/operation-runtime";
import { isMainThread, parentPort, threadId, workerData } from "node:worker_threads";
import { openDatabase } from "../db";
import { BooksRepo } from "../repo";
import { runWorker } from "../worker";
import { createJobExecutionRuntime } from "../worker/execution";
import { downloadNetworkProbe } from "../worker/download-network";
import { queueStaleMetadataHydration } from "../worker/metadata-hydration";
import { watermarkLegacyGeneratedCovers } from "../library/cover-generation";
import { queuePendingCurationJobs } from "../library/chapter-analysis";
import type { BackgroundWorkerInput, BackgroundWorkerMessage } from "./background-protocol";
import { transmissionCompletionDirectory } from "../media/managed-transmission";

async function startupMaintenance(repo: BooksRepo, stopping: () => boolean) {
  const watermarks = await watermarkLegacyGeneratedCovers(repo);
  if (watermarks.updated || watermarks.failed)
    console.log(`[cover-generation] legacy watermarks updated=${watermarks.updated} failed=${watermarks.failed}`);
  if (stopping()) return;
  const hydration = queueStaleMetadataHydration(repo);
  if (hydration) console.log(`[metadata-hydration] job=${hydration.id} status=${hydration.status}`);
  if (stopping()) return;
  const count = await queuePendingCurationJobs(repo);
  if (count) console.log(`[chapter-analysis] queued curation for ${count} already-transcribed book(s)`);
}

/** Local fixture hooks are functions loaded inside the worker, not serialized job executors. */
export async function bootBackgroundWorker(options: {
  startupMaintenance?: boolean;
  execution?: Parameters<typeof createJobExecutionRuntime>[2];
} = {}): Promise<void> {
  if (isMainThread || !parentPort) throw new Error("Background bootstrap must run in a Bun Worker thread");
  const data = workerData as BackgroundWorkerInput;
  if (!data || typeof data.databasePath !== "string" || Object.keys(data).some(key => key !== "databasePath"))
    throw new Error("Invalid background worker input");
  const port = parentPort;
  let stopping = false;
  port.on("message", message => { if (message?.type === "stop") stopping = true; });
  const post = (message: BackgroundWorkerMessage) => port.postMessage(message);
  let db: ReturnType<typeof openDatabase> | undefined;
  let runtime: ReturnType<typeof createOperationRuntime> | Awaited<ReturnType<typeof createJobExecutionRuntime>> | undefined;
  let loopOwnsRuntime = false;
  let maintenance: Promise<void> | undefined;
  let heartbeat: ReturnType<typeof setInterval> | undefined;
  let acquisitionUpdate: ReturnType<typeof setTimeout> | undefined;
  try {
    db = openDatabase(data.databasePath);
    const repo = new BooksRepo(db);
    repo.ensureSettings();
    const context = { repo, recentWorkMatches: new RecentWorkMatches(), getSettings: () => repo.getSettings(), shouldStop: () => stopping,
      downloadNetworkAvailable: downloadNetworkProbe(),
      onAcquisitionChange: () => {
        acquisitionUpdate ??= setTimeout(() => {
          acquisitionUpdate = undefined;
          if (!stopping) post({ type: "acquisition-change" });
        }, 150);
      },
      onLog: (message: string) => console.log(message), activeLocks: new Set<string>() };
    const optionsForRuntime = {
      ...(options.startupMaintenance !== false ? { torrentCompletionDirectory: transmissionCompletionDirectory() } : {}),
      ...options.execution,
    };
    runtime = repo.usesOperationJobs() ? createOperationRuntime(context, optionsForRuntime.torrentCompletionDirectory, optionsForRuntime.plexEventFetcher)
      : await createJobExecutionRuntime(context, repo.executionDatabasePath(), optionsForRuntime);
    if (stopping) return;
    post({ type: "ready", pid: process.pid, threadId,
      busyTimeoutMs: (db.query("PRAGMA busy_timeout").get() as { timeout: number }).timeout });
    const fence = handoffFence(dirname(data.databasePath));
    let draining = false;
    let startupFinished = false;
    heartbeat = setInterval(() => {
      draining = fence.requested();
      const diagnostics = runtime!.diagnostics();
      post({ type: "heartbeat", draining: draining && startupFinished, stalledEffects: diagnostics.effects.filter(effect => effect.stalled).length,
        activeEffects: diagnostics.effects.length, reservations: diagnostics.reservations });
    }, 1000);
    loopOwnsRuntime = true;
    const loop = runWorker(context, { runtime, draining: () => draining });
    maintenance = options.startupMaintenance === false ? Promise.resolve()
      : startupMaintenance(repo, () => stopping).catch(error => { console.error("[background] startup maintenance failed", error); });
    void maintenance.then(() => { startupFinished = true; });
    await loop;
  } catch (error) {
    post({ type: "failed" });
    throw error;
  } finally {
    stopping = true;
    clearInterval(heartbeat);
    clearTimeout(acquisitionUpdate);
    if (runtime && !loopOwnsRuntime) await runtime.stop();
    await maintenance;
    db?.close();
    post({ type: "stopped" });
    port.close();
  }
}
