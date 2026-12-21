import { RecentWorkMatches } from "../media/feed-identity";
import { bindProbeCache } from "../media/probe-cache";
import { dirname } from "node:path";
import { handoffFence } from "./handoff";
import { createOperationRuntime } from "../worker/operation-runtime";
import { isMainThread, parentPort, threadId, workerData } from "node:worker_threads";
import { openDatabase } from "../db";
import type { Database } from "bun:sqlite";
import { workerJobs } from "../worker/job-connection";
import { settings } from "./persistence/accounts";
import { assets, catalog, chapters } from "./persistence/books";
import { runWorker } from "../worker";
import { downloadNetworkProbe } from "../worker/download-network";
import { queueStaleMetadataHydration } from "../worker/metadata-hydration";
import { watermarkLegacyGeneratedCovers } from "../library/cover-generation";
import { queuePendingCurationJobs } from "../library/chapter-analysis";
import type { BackgroundWorkerInput, BackgroundWorkerMessage } from "./background-protocol";
import { transmissionCompletionDirectory } from "../media/managed-transmission";
import { linkedFamilies } from "../media/formats";
import { bindWorkerFamilies } from "./family-host";

async function startupMaintenance(db: Database, stopping: () => boolean) {
  const jobs = workerJobs(db);
  const books = catalog(db, jobs);
  const watermarks = await watermarkLegacyGeneratedCovers({ catalog: {
    listAllBooks: books.listAllBooks.bind(books),
    getBookRow: books.getBookRow.bind(books),
    updateBookMetadata: books.updateBookMetadata.bind(books),
  } });
  if (watermarks.updated || watermarks.failed)
    console.log(`[cover-generation] legacy watermarks updated=${watermarks.updated} failed=${watermarks.failed}`);
  if (stopping()) return;
  const hydration = queueStaleMetadataHydration({
    catalog: { listBooksWithStaleOpenLibraryMetadata: books.listBooksWithStaleOpenLibraryMetadata.bind(books) },
    listJobsByType: jobs.listJobsByType.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
  });
  if (hydration) console.log(`[metadata-hydration] job=${hydration.id} status=${hydration.status}`);
  if (stopping()) return;
  const files = assets(db, jobs), analysis = chapters(db);
  const count = await queuePendingCurationJobs({
    assets: { editions: files.editions.bind(files) },
    chapters: { booksNeedingCuration: analysis.booksNeedingCuration.bind(analysis) },
    findQueuedOrRunningJobByManifestation: jobs.findQueuedOrRunningJobByManifestation.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
  });
  if (count) console.log(`[chapter-analysis] queued curation for ${count} already-transcribed book(s)`);
}

/** Local fixture hooks are functions loaded inside the worker, not serialized job executors. */
export async function bootBackgroundWorker(options: {
  families?: typeof linkedFamilies;
  startupMaintenance?: boolean;
  execution?: Parameters<typeof createOperationRuntime>[3];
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
  let runtime: ReturnType<typeof createOperationRuntime> | undefined;
  let loopOwnsRuntime = false;
  let maintenance: Promise<void> | undefined;
  let heartbeat: ReturnType<typeof setInterval> | undefined;
  let acquisitionUpdate: ReturnType<typeof setTimeout> | undefined;
  try {
    const { families = linkedFamilies } = options;
    const host = bindWorkerFamilies(families);
    db = openDatabase(data.databasePath);
    workerJobs(db);
    const config = settings(db);
    bindProbeCache({ getJsonState: config.getJsonState.bind(config), setJsonState: config.setJsonState.bind(config) });
    config.ensureSettings();
    const context = {
      db,
      ...host,
      recentWorkMatches: new RecentWorkMatches(),
      getSettings() {
        const settings = config.readSettings();
        if (!settings) throw Error("Worker settings are unavailable");
        return settings;
      },
      shouldStop: () => stopping,
      downloadNetworkAvailable: downloadNetworkProbe(),
      onAcquisitionChange: () => {
        acquisitionUpdate ??= setTimeout(() => {
          acquisitionUpdate = undefined;
          if (!stopping) post({ type: "acquisition-change" });
        }, 150);
      },
      onLog: (message: string) => console.log(message),
      activeLocks: new Set<string>(),
    };
    const directory = options.startupMaintenance === false ? undefined : transmissionCompletionDirectory();
    runtime = createOperationRuntime(context, directory, undefined, options.execution);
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
      : startupMaintenance(db, () => stopping).catch(error => { console.error("[background] startup maintenance failed", error); });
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
    bindProbeCache();
    db?.close();
    post({ type: "stopped" });
    port.close();
  }
}
