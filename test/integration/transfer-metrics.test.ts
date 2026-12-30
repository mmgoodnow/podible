import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication, openDatabase } from "../../src/db";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { randomUUID } from "node:crypto";
import { transferPorts } from "../fixtures/transfer-ports";
import { manualSnatch } from "../fixtures/snatch";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import { testStores } from "../fixtures/stores";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import type { TransferMetricsAdapters } from "../../src/media/transfer-metrics-collect";
import { crossSeedCommandHash, crossSeedCommandSchema } from "../../src/media/cross-seed-state";
import { prepareReuseLayoutRoot } from "../../src/media/reuse-layout";
import { metricsId, observeTransfers } from "../../src/worker/metrics-operation";
import { startOperationWorker } from "../../src/worker/operations";
import { createAdmission } from "../fixtures/job-admission";
import { TRANSFER_METRICS_INTERVAL_MS } from "../../src/media/transfer-metrics-types";

async function sample(f: Awaited<ReturnType<typeof fixture>>, transferMetricsAdapters: TransferMetricsAdapters = f.adapters) {
  f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='waiting'", [metricsId]);
  expect(await observeTransfers({ db: f.repo.db, transferMetricsAdapters })).toBe(true);
}

async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "transfer-metrics-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings(); settings.movies.managedRoot = root; settings.libraryRoot = path.join(root, "library"); repo.settings.updateSettings(settings);
  const clientId = `transmission:${randomUUID()}`;
  let now = Date.parse("2026-11-05T12:00:00Z"), calls = 0;
  const rows: Record<string, unknown>[] = [];
  const tracker = (host: string) => ({ announce: `https://user:secret@${host}/PRIVATE-PASSKEY/announce?auth=SECRET`,
    hasAnnounced: true, lastAnnounceTime: Math.floor(now / 1000), lastAnnounceSucceeded: true, lastAnnounceTimedOut: false,
    lastAnnounceResult: "PRIVATE ERROR WITH SECRET" });
  async function add(n: number, hosts = ["tracker.example"], crossSeed = false, book = false) {
    const hash = n.toString(16).padStart(40, "0"), relativePath = book ? "reuse/layout/data" : `fixture-${n}`;
    const downloads = book ? path.join(settings.libraryRoot, ".podible/downloads") : path.join(root, "downloads");
    await fs.mkdir(path.join(downloads, relativePath), { recursive: true });
    if (book) await prepareReuseLayoutRoot({ rootPath: path.join(downloads, "reuse"), ownerId: clientId }).catch(async () => {
      await fs.writeFile(path.join(downloads, "reuse", ".podible-reuse-root.json"), JSON.stringify({ version: 1, id: clientId }));
    });
    const bookRow = book ? repo.catalog.createBook({ title: "Owned audiobook", author: "Writer" }) : null;
    const scope = { media: book ? "audio" as const : "movie" as const, targetId: bookRow?.id ?? n };
    const ref = { clientId, nativeId: hash }, location = { rootId: book ? "books" : "movies", relativePath };
    let record;
    if (crossSeed) {
      const operationId = randomUUID();
      const command = crossSeedCommandSchema.parse({ operationId, scope, releaseId: 1 });
      const receipt = { command, commandHash: crossSeedCommandHash(command), createdAt: new Date(now).toISOString() };
      repo.crossSeed.saveReceipt(receipt);
      record = repo.reuse.reserveReuseTorrent(ref, location, `offer-${n}`, scope, operationId);
      repo.crossSeed.saveReceipt({ ...receipt,
        outcome: { kind: "seeding", reason: "registered", at: new Date(now).toISOString(), torrentId: record.id, infoHash: hash,
          reusedBytes: 96, downloadedBytes: 4, totalBytes: 100, accountingVersion: 1, sidecarDownloadBytes: 2, contentRepairBytes: 2, contentFileCount: 1 } });
    } else {
      record = new TorrentRecordsRepo(db).reserve(ref, location, `offer-${n}`,
        { ownership_tag: book ? "Podible Books" : "Podible Movies" });
    }
    const row = { hashString: hash, downloadDir: path.join(downloads, relativePath), labels: [book ? "Podible Books" : "Podible Movies"],
      status: 6, totalSize: 100, haveValid: 100, haveUnchecked: 0, uploadedEver: 1000, downloadedEver: 100,
      rateUpload: 20, rateDownload: 0, secondsSeeding: 200, error: 0, trackerStats: hosts.map(tracker) };
    rows.push(row); return { row, record, ref, scope };
  }
  const adapters = { now: () => now, connection: { clientId, get: async (ids: string[], fields: readonly string[]) => {
    calls++; expect(fields).not.toContain("peers"); return { torrents: rows.filter(row => ids.includes(String(row.hashString))) };
  } } };
  return { db, repo, root, rows, add, adapters, advance: (seconds = 60) => { now += seconds * 1000; },
    now: () => now, calls: () => calls, close: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test("an unregistered format or mismatched storage root cannot acquire a reuse registration", async () => {
  const f = await fixture();
  try {
    const ref = { clientId: f.adapters.connection.clientId, nativeId: "a".repeat(40) }, operationId = randomUUID();
    expect(crossSeedCommandSchema.safeParse({ operationId, scope: { media: "music", targetId: 1 }, releaseId: 1 }).success).toBe(false);
    const command = crossSeedCommandSchema.parse({ operationId, scope: { media: "movie", targetId: 1 }, releaseId: 1 });
    f.repo.crossSeed.saveReceipt({ command, commandHash: crossSeedCommandHash(command), createdAt: new Date(f.now()).toISOString() });
    expect(() => f.repo.reuse.reserveReuseTorrent(ref, { rootId: "tv", relativePath: "reuse/data" }, "fixture",
      { media: "movie", targetId: 1 }, operationId)).toThrow("another media root");
    expect(f.repo.reuse.reuseTorrent(ref)).toBeFalsy();
    expect(f.repo.crossSeed.registrationOwner(ref)).toBeFalsy();
  } finally { await f.close(); }
});

test("collector persists all registered movie/book reuse telemetry, sanitizes trackers, and attributes multi-tracker traffic once", async () => {
  const f = await fixture();
  try {
    // An external transfer has no local registration for the collector to sample.
    f.db.run("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('external','other','external')");
    const first = await f.add(1), second = await f.add(2, ["tracker.example", "other.example"], true), book = await f.add(3, ["book.example"], true, true);
    expect(f.repo.transferMetrics.inventoryCount()).toBe(3);
    expect(f.repo.transferMetrics.status().summary).toBeNull();
    await sample(f);
    const status = f.repo.transferMetrics.status({}, f.now());
    expect(status.stale).toBe(false);
    expect(status.summary).toMatchObject({ seedBytes: 300, seedingTorrents: 3, uploadedBytes: 3000,
      downloadedBytes: 300, uploadBytesPerSecond: 60, crossSeedUploadedBytes: 2000, seedSeconds: 600, contentUnits: 1, averageCopies: 1 });
    expect(status.reuse).toMatchObject({ attempts: 2, successful: 2, matchRate: 1, verifiedReusedBytes: 192, sidecarDownloadBytes: 4, contentRepairBytes: 4 });
    expect(status.trackers.find(t => t.host === "tracker.example")!.uploadedBytes).toBeNull();
    expect(status.trackers.find(t => t.host === "tracker.example")!.uploadBytesPerSecond).toBeNull();
    expect(status.trackers.find(t => t.host === "book.example")!.uploadedBytes).toBe(1000);
    expect(status.trackers.find(t => t.host === "book.example")!.uploadBytesPerSecond).toBe(20);
    expect(f.repo.transferMetrics.record(book.record.id)?.verified).toBe(true);
    const persisted = JSON.stringify(f.db.query("SELECT * FROM transfer_metric_records").all()) + JSON.stringify(status);
    for (const secret of ["PRIVATE-PASSKEY", "SECRET", "user:secret", "announce?", "PRIVATE ERROR"]) expect(persisted).not.toContain(secret);
    f.repo.transferMetrics.inferTracker("tracker.example", "Friendly tracker", new Date(f.now()).toISOString());
    expect(f.repo.transferMetrics.status({}, f.now()).trackers.some(t => t.name === "Friendly tracker")).toBe(true);
    f.advance(); first.row.uploadedEver = 1200; second.row.uploadedEver = 50; book.row.uploadedEver = 1100;
    await sample(f);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.uploadedBytes).toBe(3350);
    const count = f.calls(); f.repo.transferMetrics.status(); expect(f.calls()).toBe(count);
    f.advance(); f.rows.splice(0, 1);
    await sample(f);
    const partial = f.repo.transferMetrics.status({}, f.now());
    expect(partial.stale).toBe(true); expect(partial.summary!.seedingTorrents).toBeNull();
    expect(partial.summary!.uploadBytesPerSecond).toBeNull(); expect(partial.summary!.uploadedBytes).toBe(3350);
    expect(partial.history).toHaveLength(3);
    expect(partial.trackers.find(tracker => tracker.host === "tracker.example")!.uploadBytesPerSecond).toBeNull();
    expect(partial.trackers.find(tracker => tracker.host === "book.example")!.uploadBytesPerSecond).toBe(20);
  } finally { await f.close(); }
});

test("only confirmed retirement of the exact daemon record stops live sampling without losing history", async () => {
  const f = await fixture();
  try {
    const old = await f.add(1), pack = await f.add(2);
    const metrics = f.repo.transferMetrics;
    await sample(f);
    f.rows.shift();
    f.advance();
    const operationId = randomUUID();
    const intent = { operationId, clientId: old.ref.clientId, infoHash: old.ref.nativeId, phase: "retired" };
    f.db.run("INSERT INTO lifecycle_removals(key,value_json) VALUES(?,?)",
      [operationId, JSON.stringify({ ...intent, phase: "dispatched" })]);
    await sample(f);
    expect(metrics.status({}, f.now()).stale).toBe(true);
    const update = f.db.query("UPDATE lifecycle_removals SET value_json=? WHERE key=?");
    expect(update.run(JSON.stringify({ ...intent, clientId: "other" }), operationId).changes).toBe(1);
    expect(metrics.inventoryCount()).toBe(2);
    expect(update.run(JSON.stringify(intent), operationId).changes).toBe(1);
    expect(metrics.inventory().map(row => row.id)).toEqual([pack.record.id]);
    f.advance();
    await sample(f);
    const status = metrics.status({}, f.now());
    expect(status.stale).toBe(false);
    expect(status.summary).toMatchObject({ seedingTorrents: 1, seedBytes: 100, uploadedBytes: 2000 });
    expect(status.trackers[0]).toMatchObject({ seedingTorrents: 1, uploadBytesPerSecond: 20 });
  } finally { await f.close(); }
});

test("ownership mismatches and selected-zero byte telemetry never produce seeding metrics; snapshots age without zeroing", async () => {
  const f = await fixture();
  try {
    const good = await f.add(1), bad = await f.add(2);
    bad.row.labels = ["Unmanaged"]; good.row.haveValid = 50;
    await sample(f);
    expect(f.repo.transferMetrics.record(bad.record.id)?.verified).toBe(false);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.seedBytes).toBeNull();
    bad.row.labels = ["Podible Movies"]; good.row.haveValid = 100; f.advance();
    await sample(f);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.seedBytes).toBe(200);
    f.advance(181);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.seedBytes).toBeNull();
    expect(f.repo.transferMetrics.status({}, f.now()).trackers[0]).toMatchObject({ seedBytes: null, seedingTorrents: null, uploadBytesPerSecond: null });
    await sample(f, { ...f.adapters, connection: null });
    expect(f.repo.transferMetrics.status({}, f.now()).unavailableReason).toContain("unavailable");
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.uploadedBytes).toBe(2000);
  } finally { await f.close(); }
});

test("equal display names never make multi-announce transfer attribution unambiguous", async () => {
  const f = await fixture();
  try {
    await f.add(1, ["alpha.example", "beta.example"]);
    f.repo.transferMetrics.inferTracker("alpha.example", "Shared name", new Date(f.now()).toISOString());
    f.repo.transferMetrics.inferTracker("beta.example", "Shared name", new Date(f.now()).toISOString());
    await sample(f);
    const status = f.repo.transferMetrics.status({}, f.now());
    expect(status.trackers).toHaveLength(1);
    expect(status.trackers[0]).toMatchObject({ seedBytes: 100, seedingTorrents: 1, uploadedBytes: null, downloadedBytes: null, uploadBytesPerSecond: null });
    expect(status.summary!.uploadedBytes).toBe(1000);
  } finally { await f.close(); }
});

test("one durable clock honors shutdown and exclusive maintenance and coalesces missed observations", async () => {
  const f = await fixture();
  try {
    await f.add(1);
    const ctx = { db: f.repo.db, transferMetricsAdapters: f.adapters, activeLocks: new Set(["*"]) };
    expect(await observeTransfers(ctx)).toBe(false);
    ctx.activeLocks.clear();
    expect(await observeTransfers({ ...ctx, shouldStop: () => true })).toBe(false);
    expect(f.repo.operations.get(metricsId)).toBeNull();
    const started = Date.now();
    expect(await observeTransfers(ctx)).toBe(true);
    expect(await observeTransfers(ctx)).toBe(false);
    expect(f.calls()).toBe(1);
    expect(f.repo.operations.get(metricsId)).toMatchObject({ status: "waiting", lease: null });
    expect(f.repo.operations.get(metricsId)!.due_ms).toBeGreaterThanOrEqual(started + TRANSFER_METRICS_INTERVAL_MS);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.seedingTorrents).toBe(1);
    f.db.query("UPDATE operations SET status='running', lease='dead', due_ms=0 WHERE id=?").run(metricsId);
    expect(await observeTransfers({ ...ctx, db: f.db })).toBe(true);
    expect(f.calls()).toBe(2);
    expect(f.repo.jobs.listJobsByType("torrent_metrics_collect")).toHaveLength(0);
  } finally { await f.close(); }
});

test("a cancelled historical job stays readable and cannot restart or block the clock", async () => {
  const f = await fixture();
  try {
    const ctx = { db: f.repo.db, transferMetricsAdapters: f.adapters };
    f.db.exec(`INSERT INTO operations(receipt,id,kind,stage,input_json,status,due_ms,updated_ms,created_at)
      VALUES(1,'job:torrent_metrics_collect:1:0','torrent_metrics_collect','sample','null','cancelled',0,0,'now')`);
    const { jobs } = testStores(f.db);
    expect(jobs.getJobStatus(1)).toBe("cancelled");
    expect(() => jobs.retry(1)).toThrow("Historical job cannot be retried");
    expect(await observeTransfers(ctx)).toBe(true);
    expect(f.repo.operations.get(metricsId)?.status).toBe("waiting");
    expect(jobs.getJobStatus(1)).toBe("cancelled");
  } finally { await f.close(); }
});

test.each(["id", "kind", "stage", "input"])("startup rejects a transfer clock with the wrong %s", fault => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const { operations } = testStores(db);
  const id = fault === "id" ? "periodic:other" : metricsId;
  operations.enqueue(id, fault === "kind" ? "other" : "torrent_metrics_collect",
    fault === "stage" ? "sample" : "observe", fault === "input" ? { v: 1, jobId: 2 } : { v: 1 });
  expect(() => testStores(db)).toThrow("Unconverted");
  expect(operations.get(id)).toMatchObject({ status: "ready", lease: null });
});

test("an active clock fences duplicate sampling and exclusive jobs across SQLite connections", async () => {
  const f = await fixture();
  const release = Promise.withResolvers<void>();
  try {
    await f.add(1);
    using other = openDatabase(f.db.filename);
    const locks = new Set<string>();
    const admit = createAdmission(other, new Set());
    const { connection } = f.adapters;
    const pending = observeTransfers({ db: f.db, activeLocks: locks, transferMetricsAdapters: {
      ...f.adapters, connection: { ...connection, async get(...args) {
        await release.promise;
        return connection.get(...args);
      } },
    } });
    const exclusive = f.repo.jobs.schedule({ type: "retention_cleanup" });
    try {
      expect(f.repo.operations.get(metricsId)).toMatchObject({ status: "running", lease: expect.any(String) });
      expect(locks.size).toBe(1);
      expect(await observeTransfers({ db: other, transferMetricsAdapters: f.adapters })).toBe(false);
      expect(admit()).toBeNull();
    } finally {
      release.resolve();
      await pending;
    }
    expect(f.calls()).toBe(1);
    expect(locks.size).toBe(0);
    const admission = admit()!;
    expect(admission.receipt).toBe(exclusive.id);
    admission.release();
  } finally { await f.close(); }
});

test.each(["revoked lease", "changed stage"])("%s during clock I/O prevents stale counter and summary writes", async fault => {
  const f = await fixture();
  try {
    const { record } = await f.add(1);
    const { connection } = f.adapters;
    const ctx = { db: f.repo.db, transferMetricsAdapters: { ...f.adapters, connection: {
      ...connection, get: async (...args: Parameters<typeof connection.get>) => {
        if (fault === "revoked lease") f.repo.operations.cancel(metricsId);
        else f.db.run("UPDATE operations SET stage='sample' WHERE id=?", [metricsId]);
        return connection.get(...args);
      },
    } } };
    await expect(observeTransfers(ctx)).rejects.toThrow("expired");
    expect(f.repo.transferMetrics.record(record.id)).toBeNull();
    expect(f.repo.transferMetrics.status({}, f.now()).summary).toBeNull();
    expect(f.repo.operations.get(metricsId)).toMatchObject(fault === "revoked lease"
      ? { status: "cancelled", lease: null }
      : { status: "running", stage: "sample", failures: 0 });
  } finally { await f.close(); }
});

test("sample and deadline commit together, with retry after a failed commit", async () => {
  const f = await fixture();
  try {
    await f.add(1);
    const ctx = { db: f.repo.db, transferMetricsAdapters: f.adapters };
    f.db.exec(`CREATE TRIGGER block_finish BEFORE UPDATE ON operations WHEN NEW.status='waiting'
      BEGIN SELECT RAISE(ABORT,'interrupted'); END`);
    await expect(observeTransfers(ctx)).rejects.toThrow("interrupted");
    expect(f.repo.operations.get(metricsId)).toMatchObject({ status: "ready", failures: 1 });
    expect(f.db.query("SELECT 1 FROM transfer_metric_samples").get()).toBeNull();
    f.db.exec("DROP TRIGGER block_finish; UPDATE operations SET due_ms=0");
    expect(await observeTransfers(ctx)).toBe(true);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.uploadedBytes).toBe(1000);
  } finally { await f.close(); }
});

test("historical transfer samples and collection time survive application restart", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const at = "2026-11-05T12:00:00.000Z";
  const sample = { summary: { seedingTorrents: 1, uploadedBytes: 1000 }, reuse: { verifiedReusedBytes: 96 }, trackers: [] };
  db.run("INSERT INTO transfer_metric_samples(resolution,bucket,observed_at,snapshot_json) VALUES('raw',?,?,?)",
    [at.slice(0, 16), at, JSON.stringify(sample)]);
  db.run("INSERT INTO app_state(key,value_json,updated_at) VALUES('transfer-metrics:collection',?,?)",
    [JSON.stringify({ at, since: at, unavailableReason: null }), at]);
  initializeApplication(db);
  const status = testStores(db).transferMetrics.status({ hours: 24 }, Date.parse(at));
  expect(status.trackingSince).toBe(at);
  expect(status.history).toMatchObject([{ at, seedingTorrents: 1, uploadedBytes: 1000, reusedBytes: 96 }]);
});

test("the independent worker persists samples and reuses the waiting clock across restart without jobs", async () => {
  const f = await fixture();
  try {
    await f.add(1);
    const logs: string[] = [];
    const tick = (db: Database) => startOperationWorker({ db, transferMetricsAdapters: f.adapters }, line => logs.push(line))();
    await tick(f.db);
    const clock = f.repo.operations.get(metricsId);
    expect(clock).toMatchObject({ status: "waiting", stage: "observe", failures: 0, lease: null });
    using reopened = openDatabase(f.db.filename);
    await tick(reopened);
    const repo = testStores(reopened);
    expect(repo.operations.get(metricsId)).toEqual(clock);
    expect(repo.transferMetrics.status({}, f.now()).summary!.seedingTorrents).toBe(1);
    expect(f.calls()).toBe(1);
    expect(logs).toEqual([]);
    expect(reopened.query("SELECT id FROM operation_receipts").all()).toEqual([]);
  } finally { await f.close(); }
});

test("tracker changes lose traffic attribution, retirement preserves totals, and raw/hourly history is bounded", async () => {
  const f = await fixture();
  try {
    const torrent = await f.add(1);
    await sample(f);
    f.repo.transferMetrics.inferTracker("tracker.example", "Configured provider", new Date(f.now()).toISOString());
    expect(f.repo.transferMetrics.status({}, f.now()).mappings[0]).toMatchObject({ name: "Configured provider", source: "inferred" });
    // Legacy overrides cannot affect automatic tracker identity.
    f.db.query("UPDATE transfer_tracker_mappings SET manual_name='Manual name' WHERE hostname='tracker.example'").run();
    expect(f.repo.transferMetrics.status({}, f.now()).mappings[0]).toMatchObject({ name: "Configured provider", source: "inferred" });
    f.repo.transferMetrics.inferTracker("tracker.example", "Changed source", new Date(f.now()).toISOString());
    expect(f.repo.transferMetrics.status({}, f.now()).mappings[0]?.source).toBe("unknown");
    torrent.row.trackerStats = [{ ...torrent.row.trackerStats[0]!, announce: "https://different.example/private" }];
    torrent.row.uploadedEver = 1100; f.advance(); await sample(f);
    expect(f.repo.transferMetrics.status({}, f.now()).trackers.find(t => t.host === "different.example")!.uploadedBytes).toBeNull();
    f.db.query("DELETE FROM lifecycle_transfers WHERE registration_id=?").run(torrent.record.id);
    f.advance(); await sample(f);
    const retired = f.repo.transferMetrics.status({}, f.now());
    expect(retired.summary!.seedingTorrents).toBe(0); expect(retired.summary!.uploadedBytes).toBe(1100);
    expect(retired.trackers.find(t => t.host === "different.example")!.seedingTorrents).toBe(0);
    const since = retired.trackingSince;
    f.advance(91 * 24 * 3600); await sample(f);
    expect(f.repo.transferMetrics.status({}, f.now()).trackingSince).toBe(since);
    expect(f.db.query("SELECT resolution,COUNT(*) AS n FROM transfer_metric_samples GROUP BY resolution ORDER BY resolution").all())
      .toEqual([{ resolution: "hourly", n: 1 }, { resolution: "raw", n: 1 }]);
  } finally { await f.close(); }
});

test("paused copies do not inflate seeding coverage; seed time survives resets, outages and retirement", async () => {
  const f = await fixture();
  try {
    const book = await f.add(1, ["book.example"], true, true);
    await sample(f);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.averageCopies).toBe(1);
    book.row.status = 0; book.row.secondsSeeding = 250; f.advance();
    await sample(f);
    const paused = f.repo.transferMetrics.status({}, f.now());
    expect(paused.summary!.averageCopies).toBe(0); expect(paused.summary!.seedSeconds).toBe(250);
    expect(paused.history.at(-1)!.trackers[0]!.seedingTorrents).toBe(0);
    book.row.status = 6; book.row.secondsSeeding = 20; f.advance();
    await sample(f);
    expect(f.repo.transferMetrics.status({}, f.now()).summary!.seedSeconds).toBe(270);
    f.advance(); await sample(f, { ...f.adapters, connection: null });
    const missing = f.repo.transferMetrics.status({}, f.now());
    expect(missing.summary!.seedSeconds).toBe(270);
    expect(missing.history.at(-1)!.trackers).toEqual([]);
    f.db.query("DELETE FROM lifecycle_transfers WHERE registration_id=?").run(book.record.id);
    f.advance(); await sample(f);
    const retired = f.repo.transferMetrics.status({}, f.now());
    expect(retired.summary!.seedSeconds).toBe(270); expect(retired.summary!.seedingTorrents).toBe(0);
  } finally { await f.close(); }
});

test("old reuse receipts retain verified payload but cannot claim unknown sidecar or repair accounting", async () => {
  const f = await fixture();
  try {
    await f.add(1, ["tracker.example"], true);
    const receipt = f.repo.transferMetrics.receipts()[0]!;
    delete receipt.outcome!.accountingVersion; delete receipt.outcome!.sidecarDownloadBytes;
    f.repo.crossSeed.saveReceipt(receipt);
    await sample(f);
    const status = f.repo.transferMetrics.status({}, f.now());
    expect(status.reuse.verifiedReusedBytes).toBe(96);
    expect(status.reuse.sidecarDownloadBytes).toBeNull(); expect(status.reuse.contentRepairBytes).toBeNull();
  } finally { await f.close(); }
});

test("metrics verify an engine registration against its release directory and daemon label",async()=>{
  const f=await fixture();
  try {
    const settings=f.repo.settings.ensureSettings();
    await fs.mkdir(settings.libraryRoot);
    settings.retention.minimumFreeBytes=1;
    f.repo.settings.updateSettings(settings);
    const client=new MockBookTorrentClient(path.join(settings.libraryRoot,".podible","downloads"),f.adapters.connection.clientId);
    using ports=transferPorts(client,async()=>bookTorrentMetainfo("Piranesi.mp3"));
    const book=f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke"});
    const {release}=await manualSnatch(f.repo,settings,{bookId:book.id,title:"Piranesi MP3",mediaType:"audio",
      provider:"Fixture",url:"https://fixture.invalid/torrent"});
    const {location}=client.records.get(release.info_hash)!;
    const downloadDir=path.join(client.root,location.relativePath);
    const row={hashString:release.info_hash,downloadDir,labels:["Podible Books"],status:4,
      error:0,totalSize:11,haveValid:3,haveUnchecked:0};
    f.rows.push(row);
    const [record]=f.repo.transferMetrics.inventory();
    const read=async()=>{
      f.advance();
      await sample(f);
      return f.repo.transferMetrics.record(record!.id);
    };
    expect(await read()).toMatchObject({verified:true,state:"downloading",bytesDone:3});
    row.labels=["Podible TV"];
    expect((await read())?.verified).toBe(false);
    row.labels=["Podible Books"];
    row.downloadDir=path.join(client.root,"foreign");
    await fs.mkdir(row.downloadDir);
    expect((await read())?.verified).toBe(false);
    row.downloadDir=downloadDir;
    expect((await read())?.verified).toBe(true);
    // Even if the observed directory and saved location agree, the directory
    // must still belong to the registration's exact release.
    f.db.run("UPDATE lifecycle_transfers SET offer_key='other' WHERE registration_id=?",[record!.id]);
    expect((await read())?.verified).toBe(false);
  } finally {await f.close();}
});
