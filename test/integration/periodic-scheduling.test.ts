import { forQueuePeriodicJob } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { testWorker } from "../fixtures/native-worker";
import { queuePeriodicJob } from "../../src/worker/periodic";
import { currentEffects } from "../../src/runtime/execution-effects";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { observeJobs } from "../fixtures/worker-observer";

async function fixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), "periodic-work-"));
  const db = new Database(path.join(root, "app.sqlite")); initializeApplication(db);
  const repo = testStores(db); repo.settings.ensureSettings();
  return { root, db, repo, ctx: { db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {} } };
}
async function until(check: () => boolean) {
  const deadline = Date.now() + 6000;
  while (!check()) { if (Date.now() > deadline) throw new Error("Periodic work did not settle"); await Bun.sleep(20); }
}

test("periodic admission reuses outstanding observation across slots and boots without merging explicit commands", async () => {
  const f = await fixture();
  try {
    const first = queuePeriodicJob(forQueuePeriodicJob(f.repo), { type: "reconcile", idempotencyKey: "book-maintenance:boot-a:1" });
    const second = queuePeriodicJob(forQueuePeriodicJob(f.repo), { type: "reconcile", idempotencyKey: "book-maintenance:boot-b:2" });
    expect(second.id).toBe(first.id);
    const manual = queuePeriodicJob(forQueuePeriodicJob(f.repo), { type: "reconcile", idempotencyKey: "manual:1" });
    expect(manual.id).not.toBe(first.id);
    const backfill = queuePeriodicJob(forQueuePeriodicJob(f.repo), { type: "tv_sync", idempotencyKey: "tv-seerr:1", payload: { backfillRequestIds: [42] } });
    const observation = queuePeriodicJob(forQueuePeriodicJob(f.repo), { type: "tv_sync", idempotencyKey: "tv-seerr:2" });
    expect(observation.id).not.toBe(backfill.id);
    const manualTv = queuePeriodicJob(forQueuePeriodicJob(f.repo), { type: "tv_sync", idempotencyKey: "tv-sync:operator", payload: {} });
    expect(manualTv.id).not.toBe(observation.id);
  } finally { f.db.close(); await rm(f.root, { recursive: true, force: true }); }
});

test("existing unstarted periodic backlog completes as coalesced receipts while explicit commands still run", async () => {
  const f = await fixture();
  const jobs = Array.from({ length: 45 }, (_, i) => f.repo.jobs.createJob({ type: "retention_cleanup", idempotencyKey: `retention-pressure:${i}` }));
  const manual = f.repo.jobs.createJob({ type: "retention_cleanup", idempotencyKey: "operator-cleanup" });
  using ran = observeJobs();
  const runtime = await testWorker(f.ctx);
  try {
    await runtime.reconcile(); await until(() => [...jobs, manual].every(j => f.repo.jobs.getJob(j.id)?.status === "succeeded"));
    expect(ran.ids()).toEqual([jobs.at(-1)!.id, manual.id]);
  } finally { await runtime.stop(); f.db.close(); await rm(f.root, { recursive: true, force: true }); }
});

test("a periodic execution with existing effects resumes its original receipts instead of being coalesced away", async () => {
  const f = await fixture();
  const first = f.repo.jobs.createJob({ type: "torrent_metrics_collect", idempotencyKey: "torrent-metrics:1" });
  const effects: number[] = [], finished: number[] = [];
  const clientId = "transmission:" + crypto.randomUUID(), nativeId = "a".repeat(40);
  new TorrentRecordsRepo(f.db).reserve({ clientId, nativeId }, { rootId: "movies", relativePath: "sample" },
    "sample", { ownership_tag: "Podible Movies" });
  const release = Promise.withResolvers<void>();
  const runtime = await testWorker({ ...f.ctx, transferMetricsAdapters: {
    connection: { clientId, async get(ids) {
      if (ids.length !== 1 || ids[0] !== nativeId) throw Error("Unexpected transfer");
      const id = currentEffects()!.jobId;
      effects.push(id);
      await release.promise;
      finished.push(id);
      return { torrents: [] };
    } },
  } });
  try {
    await runtime.reconcile(); await until(() => effects.includes(first.id) && f.repo.jobs.getJob(first.id)?.status === "running");
    const newer = f.repo.jobs.createJob({ type: "torrent_metrics_collect", idempotencyKey: "torrent-metrics:2" });
    await runtime.reconcile();
    expect(effects).toEqual([first.id]);
    expect(f.repo.jobs.getJobStatus(newer.id)).toBe("queued");
    release.resolve();
    await until(() => [first, newer].every(j => f.repo.jobs.getJob(j.id)?.status === "succeeded"));
    expect(effects).toEqual([first.id, newer.id]);
    expect(finished).toEqual([first.id, newer.id]);
  } finally { release.resolve(); await runtime.stop(); f.db.close(); await rm(f.root, { recursive: true, force: true }); }
});
