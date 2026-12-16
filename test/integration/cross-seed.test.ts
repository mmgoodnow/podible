import { MetainfoHold } from "../../src/media/metainfo-client";
import { Database } from "bun:sqlite";
import { test, expect, spyOn } from "bun:test";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import bencode from "bencode";
import { createHash, randomUUID } from "node:crypto";
import { finalizeJobJournalMigration } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { torrentReads } from "../../src/db/lifecycle/transfers";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { BooksRepo } from "../../src/repo";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { MetainfoHttpError } from "../../src/media/offers";
import { createFixtureMovieServices, fixtureMovie, fixtureFacts } from "../fixtures/movie-services";
import { testWorker } from "../fixtures/native-worker";
import { crossSeedCommandSchema, crossSeedCommandHash } from "../../src/media/cross-seed-state";
import { crossSeedStateKey } from "../../src/media/cross-seed-state";
import { queueCrossSeed, processCrossSeed, crossSeedPlan, crossSeedOffer, queueSelectedCrossSeeds, reuseCandidate, type CrossSeedAdapters } from "../../src/media/cross-seed";
import { indexerTrafficPrometheus } from "../../src/media/indexer-traffic";
import { rememberSelectedCopies, selectedCopyOffer } from "../../src/media/selected-copies";
import { discoverCrossSeeds } from "../../src/media/cross-seed-feed";
import { canReuse } from "../../src/media/reuse-policy";
import { assertCrossSeedDemand } from "../../src/media/cross-seed";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { jobLockKeys, lockSetsConflict } from "../../src/worker/locks";
import { inspectMetainfo } from "../../src/media/metainfo";
import { TorrentNotFoundError, type TorrentClient, type TorrentRef, type DownloadLocation } from "../../src/media/torrent-client";
import type { WorkerContext } from "../../src/worker/context";
import { materializeReuseLayout } from "../../src/media/reuse-layout";
import { publishTvVersion, tvRoots, tvViewEntries } from "../../src/tv/publication";

async function fixture(original = "abcdefgh", desired = "abcdefgh", sidecar = "", native = false, descriptor?: Uint8Array) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "podible-cross-seed-")));
  const db = new Database(path.join(root, "app.sqlite")); runMigrations(db);
  if (native) finalizeJobJournalMigration(db);
  const repo = new BooksRepo(db), settings = repo.ensureSettings();
  settings.movies.managedRoot = root; repo.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reuse", username: "reuse", isAdmin: true });
  const request = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
  const acquisition = repo.movies.startAcquisition(request.targetId, "initial", () => repo.createJob({ type: "movie_acquire" }).id).acquisition;
  await prepareVideoStorage(repo, path.join(root, "objects"));
  const fileId = randomUUID(), relativePath = `files/${fileId.slice(0, 2)}/${fileId}.mkv`;
  const canonical = path.join(root, "objects", relativePath);
  await fs.mkdir(path.dirname(canonical), { recursive: true }); await fs.writeFile(canonical, original, { mode: 0o444 });
  const version = repo.movies.recordVersion(acquisition.id, fixtureFacts(), [{ id: fileId, relativePath, sizeBytes: original.length, probe: {} }]);
  repo.movies.selectVersion(request.targetId, version, repo.movies.target(request.targetId)!.revision);
  repo.movies.finishAcquisition(acquisition.id);
  if (native) repo.markJobCancelled(acquisition.job_id!);
  const files = [{ path: "Pack/renamed.mkv", bytes: Buffer.from(desired) }, ...(sidecar ? [{ path: "Pack/tracker.nfo", bytes: Buffer.from(sidecar) }] : [])];
  const data = Buffer.concat(files.map(file => file.bytes)), pieces: Buffer[] = [];
  for (let i = 0; i < data.length; i += 4) pieces.push(createHash("sha1").update(data.subarray(i, i + 4)).digest());
  const metainfo = descriptor ?? new Uint8Array(bencode.encode({ info: { name: "Pack", "piece length": 4, pieces: Buffer.concat(pieces),
    files: files.map(file => ({ path: [path.basename(file.path)], length: file.bytes.length })) } }));
  const metadata = inspectMetainfo(metainfo);
  const feed = repo.releaseInbox.ensureFeed("reuse-fixture", "Other tracker", "movie", new Date().toISOString());
  const [releaseId] = repo.releaseInbox.ingest(feed.id, [{ mediaType: "movie", title: "A Fixture Film other tracker", provider: "Other tracker",
    url: "https://fixture.invalid/metainfo", guid: "candidate", infoHash: metadata.infoHash, sizeBytes: data.length, seeders: 1, leechers: 0, raw: {} }], new Date().toISOString());
  const scope = { media: "movie" as const, targetId: request.targetId };
  let location: DownloadLocation, checking = 0, running = false, downloaded = false, bytesDone = 0, adds = 0, resumes = 0, stops = 0, seedOnly = false, removed = false;
  const client: TorrentClient = {
    id: `transmission:${randomUUID()}`, capabilities: { pausedAdd: true, recheck: true, derivedLayouts: true, metainfoVersions: [1], readOnlySeeding: true, optimisticSeeding: true },
    async ensureAdded(input) { adds++; location = input.location; seedOnly = Boolean(input.seedOnly); bytesDone = data.length; downloaded = true; return { clientId: this.id, nativeId: metadata.infoHash }; },
    async inspect(ref) { if (removed) throw new TorrentNotFoundError(); return { ref, location, state: checking-- > 0 ? "checking" : !running ? "inactive" : downloaded ? "seeding" : "downloading",
      complete: bytesDone === data.length, sizeBytes: data.length, bytesDone, message: null, observedAt: new Date().toISOString(), downloadBytesPerSecond: 0,
      ...(seedOnly ? { seedOnly: true } : {}) }; },
    async files() { return files.map((file, index) => ({ index, path: path.join(root, "downloads", location.relativePath, file.path) })); },
    async recheck() { throw new Error("Optimistic reuse must not request a bulk hash scan"); },
    async resume() { expect(seedOnly).toBe(true); resumes++; running = true; },
    async resumeSeedOnly(ref) { if (!seedOnly) throw new Error("Not seed-only"); return this.resume(ref); },
    async quiesce() { stops++; running = false; }, async removeRecord(ref) { expect(ref.nativeId).toBe(metadata.infoHash); running = false; removed = true; },
  };
  // Explicit test adapter supplies independent writable storage on Linux too.
  // Native clone correctness/unsupported behavior is covered by reuse-layout tests.
  const materialize = materializeReuseLayout;
  const adapters: CrossSeedAdapters = { client: () => client, fetchMetainfo: async () => metainfo, materialize, pollMs: 1, maxPolls: 20 };
  const ctx: WorkerContext = { repo, getSettings: () => repo.getSettings(), crossSeedAdapters: adapters };
  const command = crossSeedCommandSchema.parse({ operationId: randomUUID(), scope, releaseId,
    policy: { minimumReuseRatio: 0.4, maximumExtraBytes: 8 } });
  return { root, db, repo, ctx, command, canonical, metadata, version, adapters, metainfo,
    counts: () => ({ adds, resumes, stops }), cleanup: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

async function execute(f: Awaited<ReturnType<typeof fixture>>, receipt = queueCrossSeed(f.repo, f.command), wrap?: (ctx: WorkerContext) => WorkerContext, allowFailure = false) {
  if (allowFailure) f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(receipt.jobId);
  const runtime = await testWorker(f.ctx, {

    processJob: wrap && ((ctx, job) => job.type === "torrent_reuse" ? processCrossSeed(wrap(ctx), job) : Promise.resolve("done" as const)) });
  try {
    await runtime.reconcile();
    const end = Date.now() + 10_000;
    while (!["succeeded", "failed"].includes(f.repo.getJob(receipt.jobId)?.status ?? "")) {
      if (Date.now() > end) throw new Error("Reuse runtime timed out"); await Bun.sleep(10);
    }
    if (!allowFailure) {
      expect(f.repo.getJob(receipt.jobId)?.error).toBeNull();
      expect(f.repo.getJob(receipt.jobId)?.status).toBe("succeeded");
    }
    return f.repo.crossSeed.receipt(f.command.operationId)!;
  } finally { await runtime.stop(); }
}

test.each(["http", "network", "inventory"])("detached Activity explains a failed reuse step and clears it on retry: %s", async scenario => {
  const f = await fixture(undefined, undefined, "", true);
  try {
    if (scenario === "inventory") {
      await fs.rename(f.canonical, f.canonical + ".old");
      await fs.symlink(f.canonical + ".old", f.canonical);
    } else f.adapters.fetchMetainfo = async () => {
      throw scenario === "http" ? new MetainfoHttpError(429, 5000) : new Error("private podible:metainfo-http:429");
    };
    const { jobId } = queueCrossSeed(f.repo, f.command);
    f.db.query("UPDATE jobs SET max_attempts=1 WHERE id=?").run(jobId);
    const tick = operationDispatcher(f.ctx);
    if (scenario === "http") {
      await tick();
      expect(f.repo.activityReuseFailure(jobId)).toBeNull();
      f.db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(f.repo.getJobExecution(jobId)!.run_id);
    }
    await expect(tick()).rejects.toThrow();
    const reopened = new BooksRepo(f.db);
    expect(reopened.getJob(jobId)?.error).not.toContain("private");
    expect(reopened.activityReuseFailure(jobId)).toEqual(scenario === "inventory" ? { stage: "inventory" }
      : { stage: "metainfo", httpStatus: scenario === "http" ? 429 : null });
    reopened.retryJob(jobId);
    expect(reopened.activityReuseFailure(jobId)).toBeNull();
    expect(f.counts().adds).toBe(0);
  } finally { await f.cleanup(); }
});

test("a defect confirmed during seed admission prevents resume of the registered layout", async () => {
  const f = await fixture(undefined, undefined, "", true);
  try {
    await fs.utimes(f.canonical, 1, 1);
    const admin = f.repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
    const client = f.adapters.client!(f.command.scope);
    const inspect = client.inspect.bind(client);
    client.inspect = async ref => {
      const seen = await inspect(ref);
      const source = f.repo.reuseTorrent(ref)!;
      if (!f.repo.releaseHealth.evidence(source.id))
        f.repo.releaseHealth.recordConfirmedNuke({ reportId: randomUUID(), sourceTorrentId: source.id, reason: "Bad copy" }, admin.id);
      return seen;
    };
    queueCrossSeed(f.repo, f.command);
    const tick = operationDispatcher(f.ctx);
    expect(await tick()).toBe(true);
    await expect(tick()).rejects.toThrow("no longer eligible");
    expect(f.counts()).toEqual({ adds: 1, resumes: 0, stops: 1 });
  } finally { await f.cleanup(); }
});

test.each(["lost acknowledgement", "changed client", "cooldown", "hold then cooldown", "revoked"])("isolated reuse: %s", async scenario => {
  const f = await fixture(undefined, undefined, "", true);
  try {
    await fs.utimes(f.canonical, 1, 1);
    const client = f.adapters.client!(f.command.scope);
    let accepted: TorrentRef | undefined;
    let calls = 0;
    const add = client.ensureAdded.bind(client);
    client.ensureAdded = async input => {
      expect(input.seedOnly).toBe(true);
      if (!accepted) {
        accepted = await add(input);
        if (scenario === "lost acknowledgement") throw new Error("Lost acknowledgement");
      }
      return accepted;
    };
    f.adapters.fetchMetainfo = async () => {
      calls++;
      if (scenario === "hold then cooldown" && calls === 1) throw new MetainfoHold(60_000);
      if (scenario === "hold then cooldown" && calls === 2 || calls === 1 && scenario === "cooldown") throw new MetainfoHttpError(429, 60_000);
      return f.metainfo;
    };
    const { jobId } = queueCrossSeed(f.repo, f.command);
    const id = f.repo.getJobExecution(jobId)!.run_id;
    const tick = () => operationDispatcher({ ...f.ctx, repo: new BooksRepo(f.db) })();
    const expire = () => f.db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(id);
    expect(await tick()).toBe(true);
    if (scenario === "hold then cooldown") {
      expect(f.repo.operations.get(id)).toMatchObject({ stage: "cooldown", failures: 0, lease: null });
      expire();
      await tick();
    }
    if (scenario.endsWith("cooldown")) {
      expect(f.repo.operations.get(id)?.stage).toBe("cooldown");
      expect(await tick()).toBe(false);
      expire();
      expect(await tick()).toBe(true);
    }
    expect(f.repo.operations.get(id)?.stage).toBe("register");
    expect(f.counts().adds).toBe(0);
    if (scenario === "revoked") {
      f.repo.markJobCancelled(jobId);
      expect(await tick()).toBe(false);
      expect(f.counts().adds).toBe(0);
      return;
    }
    if (scenario === "changed client") {
      f.adapters.client = () => ({ ...client, id: "different" });
      await expect(tick()).rejects.toThrow("changed");
      expect(f.counts().adds).toBe(0);
      return;
    }
    if (scenario === "lost acknowledgement") {
      await expect(tick()).rejects.toThrow("Lost acknowledgement");
      expect(f.repo.operations.get(id)?.stage).toBe("register");
      expire();
    }
    expect(await tick()).toBe(true);
    expect(f.repo.operations.get(id)?.stage).toBe("observe-seed");
    f.adapters.fetchMetainfo = async () => { throw new Error("Must reuse the registered layout"); };
    expire();
    expect(await tick()).toBe(true);
    expect(f.repo.getJobStatus(jobId)).toBe("succeeded");
    expect(f.counts()).toMatchObject({ adds: 1, resumes: 1 });
    expect(f.repo.crossSeed.receipt(f.command.operationId)?.outcome).toMatchObject({ kind: "seeding", downloadedBytes: 0 });
  } finally { await f.cleanup(); }
});

test.each([false, true])("a proxy 429 parks reuse before one new attempt; recovered=%s", async recovered => {
  const f = await fixture("abcdefgh", "different");
  try {
    const calls: number[] = [];
    delete f.adapters.fetchMetainfo;
    f.ctx.movieServices = createFixtureMovieServices(f.root).services;
    const urls: string[] = [];
    const rotated = "https://fixture.invalid/refreshed";
    f.ctx.movieServices.fetchMetainfo = async (offer, purpose) => {
      expect(purpose).toBe("reuse");
      urls.push(offer.url);
      calls.push(Date.now());
      if (calls.length === 1) {
        const original = f.repo.releaseInbox.entries([f.command.releaseId!])[0]!;
        f.repo.releaseInbox.ingest("reuse-fixture", [{ ...original.result, url: rotated }], new Date().toISOString());
      }
      if (calls.length === 1 || (!recovered && calls.length === 2)) throw new MetainfoHttpError(429, 150);
      return f.metainfo;
    };
    const result = await execute(f, undefined, undefined, !recovered);
    expect(calls).toHaveLength(2);
    expect(urls).toEqual(["https://fixture.invalid/metainfo", rotated]);
    expect(calls[1]! - calls[0]!).toBeGreaterThanOrEqual(140);
    if (recovered) expect(result.outcome?.kind).toBe("skipped");
    else {
      expect(f.repo.activityReuseFailure(result.jobId)).toEqual({ stage: "metainfo", httpStatus: 429 });
      f.repo.retryJob(result.jobId);
      expect((await execute(f, result)).outcome?.kind).toBe("skipped");
      expect(calls).toHaveLength(3);
    }
    expect(f.counts().adds).toBe(0);
  } finally { await f.cleanup(); }
});

test("optimistic seed-only symlinks avoid CoW and recover a lost layout checkpoint without hashing", async () => {
  const f = await fixture("abcdefgh", "abcdefgh", "");
  try {
    Object.assign(f.adapters.client!(f.command.scope).capabilities, { readOnlySeeding: true });
    let cows = 0, links = 0, crashed = false;
    f.adapters.materialize = async input => {
      if (input.capabilities.cow === "clone-force") { cows++; return { status: "unsupported", reason: "Fixture filesystem has no CoW" }; }
      links++; return materializeReuseLayout(input);
    };
    const result = await execute(f, undefined, ctx => ({ ...ctx, execution: { ...ctx.execution!,
      run: (name, handler) => ctx.execution!.run(name, async () => {
        const value = await handler();
        if (name === "reuse:optimistic:layout" && !crashed) { crashed = true; throw new Error("Lost layout checkpoint"); }
        return value;
      }),
    } }));
    expect(result.outcome?.kind).toBe("seeding");
    expect(result.outcome?.downloadedBytes).toBe(0);
    const [pick] = f.repo.releaseInbox.releaseFeedPage({ pickedOnly: true, limit: 20 }).items;
    expect(pick?.id).toBe(f.command.releaseId!);
    expect(pick?.actions[0]).toMatchObject({ purpose: "cross-seed", status: "cross-seeded", seedOrdinal: { min: 1, max: 1 } });
    expect(cows).toBe(0);
    expect(links).toBeGreaterThan(1);
    const ref = { clientId: f.adapters.client!(f.command.scope).id, nativeId: f.metadata.infoHash };
    const linked = (await f.adapters.client!(f.command.scope).files(ref))[0]!.path;
    expect((await fs.lstat(linked)).isSymbolicLink()).toBe(true);
    expect(await fs.readlink(linked)).toBe(f.canonical);
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
  } finally { await f.cleanup(); }
});

test("lost seed-only flags after resume still quiesce the exact owned symlink torrent", async () => {
  const f = await fixture("abcdefgh", "abcdefgh", "");
  try {
    const client = f.adapters.client!(f.command.scope);
    Object.assign(client.capabilities, { readOnlySeeding: true });
    f.adapters.materialize = async input => input.capabilities.cow === "clone-force"
      ? { status: "unsupported", reason: "Fixture filesystem has no CoW" } : materializeReuseLayout(input);
    const inspect = client.inspect.bind(client), quiesce = client.quiesce.bind(client);
    const stopped: TorrentRef[] = [];
    let lostFlags = false;
    client.inspect = async ref => {
      const snapshot = await inspect(ref);
      if (f.counts().resumes) {
        lostFlags = true;
        return { ...snapshot, seedOnly: false };
      }
      return snapshot;
    };
    client.quiesce = async ref => { stopped.push(ref); await quiesce(ref); };
    const receipt = queueCrossSeed(f.repo, f.command);
    await execute(f, receipt, undefined, true);
    const ref = { clientId: client.id, nativeId: f.metadata.infoHash };
    expect(lostFlags).toBe(true);
    expect(f.repo.getJob(receipt.jobId)).toMatchObject({ status: "failed", error: "seed-failed" });
    expect(f.repo.crossSeed.receipt(f.command.operationId)?.outcome).toBeUndefined();
    expect(stopped).toEqual([ref]);
    expect(f.counts()).toEqual({ adds: 1, resumes: 1, stops: 1 });
    expect((await inspect(ref)).state).toBe("inactive");
    const linked = (await client.files(ref))[0]!.path;
    expect((await fs.lstat(linked)).isSymbolicLink()).toBe(true);
    expect(await fs.readlink(linked)).toBe(f.canonical);
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
    expect(f.repo.movies.target(f.command.scope.targetId)!.active_version_id).toBe(f.version);
  } finally { await f.cleanup(); }
});

test("tail differences do not trigger an up-front hash or repair of shared files", async () => {
  const f = await fixture("abcdefgX", "abcdefgh", "");
  try {
    Object.assign(f.adapters.client!(f.command.scope).capabilities, { readOnlySeeding: true });
    f.adapters.materialize = async input => {
      expect(input.verification).toBe("optimistic");
      return materializeReuseLayout(input);
    };
    expect((await execute(f)).outcome).toMatchObject({ kind: "seeding", verification: "assumed" });
    expect(f.counts().adds).toBe(1);
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgX");
  } finally { await f.cleanup(); }
});

test("selection-discovered copies use the same verified executor without an RSS entry or duplicate jobs", async () => {
  const f = await fixture();
  try {
    const selected = { key: "primary", title: "A Fixture Film", provider: "Primary", sizeBytes: 10, seeders: 1,
      url: "https://primary.invalid/private", infoHash: null, attributes: {} };
    const copy = { ...selected, key: "selected-copy", provider: "Other", infoHash: f.metadata.infoHash };
    const group = rememberSelectedCopies(f.repo, f.command.scope, 1, selected, [selected, copy, copy]);
    expect(group.copies).toHaveLength(1);
    expect(rememberSelectedCopies(f.repo, f.command.scope, 1, selected, []).copies).toEqual(group.copies);
    const [receipt] = queueSelectedCrossSeeds(f.repo, f.command.scope, 1, selected.key);
    expect(receipt?.origin).toBe("acquisition-search");
    expect(queueSelectedCrossSeeds(f.repo, f.command.scope, 1, selected.key)[0]?.jobId).toBe(receipt!.jobId);
    expect(f.repo.crossSeed.receipts()).toHaveLength(1);
    f.command = receipt!.command;
    expect(f.command.releaseId).toBeUndefined();
    expect(crossSeedOffer(new BooksRepo(f.db), f.command)).toEqual(copy);
    expect(() => selectedCopyOffer(f.repo, { media: "tv", targetId: 1 }, group.copies[0]!.id)).toThrow("another target");
    expect(() => queueCrossSeed(f.repo, { ...f.command, selectionCopyId: randomUUID() })).toThrow();
    expect(() => crossSeedCommandSchema.parse({ ...f.command, releaseId: 1 })).toThrow("exactly one");
    const result = await execute(f, receipt!);
    expect(result.outcome?.kind).toBe("seeding");
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
    expect(f.repo.movies.target(f.command.scope.targetId)!.active_version_id).toBe(f.version);
  } finally { await f.cleanup(); }
});

test("later imports inherit source copies and reconsider a skipped reuse plan once registered coverage grows", async () => {
  const f = await fixture("abcdefgh", "abcdefghijklmnop", "");
  try {
    const primary = { key: "pack", title: "A Fixture Film pack", provider: "Primary", sizeBytes: 16, seeders: 1,
      url: "https://primary.invalid/private", infoHash: null, attributes: {} };
    const copy = { ...primary, key: "other-pack", provider: "Other", infoHash: f.metadata.infoHash };
    rememberSelectedCopies(f.repo, f.command.scope, 1, primary, [copy]);
    const [first] = queueSelectedCrossSeeds(f.repo, f.command.scope, 1, primary.key);
    f.command = first!.command;
    expect((await execute(f, first!)).outcome?.kind).toBe("skipped");
    // Another acquisition adopts more of the same retained source (e.g. the next TV import batch).
    const acquisition = f.repo.movies.startAcquisition(f.command.scope.targetId, "upgrade", () => f.repo.createJob({ type: "movie_acquire" }).id).acquisition;
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
    await fs.mkdir(path.dirname(path.join(f.root, "objects", relativePath)), { recursive: true });
    await fs.writeFile(path.join(f.root, "objects", relativePath), "abcdefghijklmnop");
    f.repo.movies.recordVersion(acquisition.id, fixtureFacts(), [{ id, relativePath, sizeBytes: 16, probe: {} }]);
    const [second] = queueSelectedCrossSeeds(f.repo, f.command.scope, acquisition.id, primary.key);
    expect(second!.jobId).not.toBe(first!.jobId);
    expect(queueSelectedCrossSeeds(f.repo, f.command.scope, acquisition.id, primary.key)[0]?.jobId).toBe(second!.jobId);
    f.command = second!.command;
    expect((await execute(f, second!)).outcome?.kind).toBe("seeding");
    expect(f.repo.crossSeed.receipts()).toHaveLength(2);
    f.repo.movies.finishAcquisition(acquisition.id);
    const previousRevision = f.repo.crossSeed.contentRevision(f.command.scope);
    const thirdAcquisition = f.repo.movies.startAcquisition(f.command.scope.targetId, "upgrade", () => f.repo.createJob({ type: "movie_acquire" }).id).acquisition;
    // Model a post-registration failure; the registered layout must keep its original owner.
    const registered = f.repo.crossSeed.receipt(second!.command.operationId)!;
    f.repo.setJsonState(crossSeedStateKey(registered.command.operationId), { ...registered,
      outcome: { ...registered.outcome, kind: "stalled", reason: "Registered transfer timed out" } });
    const more = randomUUID();
    f.repo.movies.recordVersion(thirdAcquisition.id, fixtureFacts(), [{ id: more, relativePath: `files/${more.slice(0, 2)}/${more}.mkv`, sizeBytes: 20, probe: {} }]);
    expect(f.repo.crossSeed.contentRevision(f.command.scope)).not.toBe(previousRevision);
    expect(queueSelectedCrossSeeds(f.repo, f.command.scope, thirdAcquisition.id, primary.key)[0]?.jobId).toBe(second!.jobId);
    expect(f.repo.crossSeed.receipts()).toHaveLength(2);
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
  } finally { await f.cleanup(); }
});

for (const storage of ["original","converted"]) test(`cross-seed durable pipeline reuses renamed media without a full scan or changing library selection (${storage})`, async () => {
  const f = await fixture();
  try {
    if (storage === "converted") convertApplication(f.db);
    const first = queueCrossSeed(f.repo, f.command);
    expect(queueCrossSeed(f.repo, f.command).jobId).toBe(first.jobId);
    expect(() => queueCrossSeed(f.repo, { ...f.command, policy: { ...f.command.policy, maximumExtraBytes: 2 } })).toThrow("another command");
    const result = await execute(f, first);
    expect(result.outcome).toMatchObject({ kind: "seeding", reusedBytes: 8, downloadedBytes: 0, totalBytes: 8, verification: "assumed" });
    expect(result.outcome?.accountingVersion).toBeUndefined();
    if (storage === "converted") {
      expect(f.db.query(`SELECT t.native_id,f.path FROM lifecycle_transfer_files x
        JOIN lifecycle_transfers t ON x.transfer_id=t.id JOIN lifecycle_files f ON x.file_id=f.id`).values())
        .toEqual([[f.metadata.infoHash,path.relative(path.join(f.root,"objects"), f.canonical)]]);
      expect(f.db.query("SELECT * FROM lifecycle_acquisition_transfers").all()).toEqual([]);
      expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    }
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
    expect(f.repo.movies.target(f.command.scope.targetId)!.active_version_id).toBe(f.version);
    expect(f.counts()).toEqual({ adds: 1, resumes: 1, stops: 0 });
    expect(f.repo.reuseTorrent({ clientId: f.adapters.client!(f.command.scope).id, nativeId: f.metadata.infoHash })?.ownership_tag).toBe("Podible Movies");
    expect(f.repo.crossSeed.registrationOwner({ nativeId: f.metadata.infoHash, clientId: f.adapters.client!(f.command.scope).id })).toBe(f.command.operationId);
  } finally { await f.cleanup(); }
});

test.each(["legacy", "converted"])("a missing transfer identity cannot authorize seed removal (%s)", async storage => {
  const f = await fixture();
  try {
    if (storage === "converted") convertApplication(f.db);
    const receipt = await execute(f);
    const { operationId } = f.command;
    const seed = f.repo.crossSeed.optimisticRegistration(operationId)!;
    expect(f.repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(true);
    f.repo.crossSeed.markIncompatible(seed.ref.nativeId, seed.planId, "mismatch", operationId);
    f.db.exec("PRAGMA foreign_keys=OFF");
    const deletion = storage === "converted"
      ? f.db.run("DELETE FROM lifecycle_transfers WHERE id=?", ["torrent:" + seed.torrentId])
      : f.db.run("DELETE FROM media_torrents WHERE id=?", [seed.torrentId]);
    expect(deletion.changes).toBe(1);
    expect(f.repo.crossSeed.hasRegistration(receipt)).toBe(false);
    expect(f.repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(false);
    expect(() => f.repo.crossSeed.completeOptimisticRemoval(operationId)).toThrow("registry changed");
    expect(f.repo.crossSeed.registrationOwner(seed.ref)).toBe(operationId);
  } finally { await f.cleanup(); }
});

test("a 400 GiB reusable source is admitted without reading its payload; extra downloads remain bounded", async () => {
  const f = await fixture(), size = 400 * 1024 ** 3, pieceLength = 16 * 1024 ** 2;
  const open = fs.open.bind(fs);
  let guard: ReturnType<typeof spyOn> | undefined;
  try {
    await fs.chmod(f.canonical, 0o600); await fs.truncate(f.canonical, size);
    const file = f.repo.movies.version(f.version)!.files[0]!;
    f.db.query("UPDATE managed_content_files SET size_bytes=? WHERE id=?").run(size, file.id);
    guard = spyOn(fs, "open").mockImplementation((async (...args: Parameters<typeof fs.open>) => {
      const handle = await open(...args);
      if (String(args[0]) === f.canonical) {
        handle.read = (() => { throw new Error("Planner read sparse payload"); }) as typeof handle.read;
        handle.readFile = (() => { throw new Error("Planner read sparse payload"); }) as typeof handle.readFile;
      }
      return handle;
    }) as typeof fs.open);
    const candidate = (missing = 0) => new Uint8Array(bencode.encode({ info: { name: "LargePack", "piece length": pieceLength,
      pieces: Buffer.alloc(Math.ceil((size + missing) / pieceLength) * 20),
      files: [{ path: ["movie.mkv"], length: size }, ...(missing ? [{ path: ["missing.mkv"], length: missing }] : [])] } }));
    const command = crossSeedCommandSchema.parse({ ...f.command, policy: { maximumExtraBytes: 512 * 1024 ** 2 } });
    expect(command.policy).toEqual({ version: 2, minimumReuseRatio: 0.8, maximumExtraBytes: 512 * 1024 ** 2 });
    const plan = await crossSeedPlan(f.repo, f.repo.getSettings(), command, candidate());
    expect(plan.status).toBe("verification-required");
    expect(plan.summary).toMatchObject({ totalBytes: size, likelyReuseBytes: size, missingFileBytes: 0, verifiedReuseBytes: 0 });
    const overBudget = await crossSeedPlan(f.repo, f.repo.getSettings(), command, candidate(1024 ** 3));
    expect(overBudget.status).toBe("rejected");
    expect(overBudget.reasons).toContain("Extra download exceeds policy budget");
    expect(f.counts().adds).toBe(0);
    expect((await fs.stat(f.canonical)).blocks * 512).toBeLessThan(1024 ** 2);
  } finally { guard?.mockRestore(); await f.cleanup(); }
});

test("retrying a size-rejected historical command preserves identity and refetches metainfo", async () => {
  const f = await fixture();
  try {
    const legacy = { ...f.command, policy: { version: 1 as const, minimumReuseRatio: 0.4, maximumExtraBytes: 8, maximumCandidateBytes: 1 } };
    f.command.policy = legacy.policy;
    const oldHash = createHash("sha256").update(JSON.stringify(legacy)).digest("hex");
    expect(crossSeedCommandHash(f.command)).toBe(oldHash);
    let fetches = 0;
    f.adapters.fetchMetainfo = async () => { fetches++; return f.metainfo; };
    const receipt = queueCrossSeed(f.repo, f.command);
    await execute(f, receipt, ctx => ({ ...ctx, execution: { ...ctx.execution!,
      run: (name, handler) => ctx.execution!.run(name, name === "reuse:plan"
        ? () => { throw new Error("Reuse candidate exceeds policy bounds"); } : handler),
    } }), true);
    expect(f.repo.getJob(receipt.jobId)?.status).toBe("failed");
    const runId = f.repo.getJobExecution(receipt.jobId)!.run_id;
    f.repo.retryJob(receipt.jobId);
    expect((await execute(f, receipt)).outcome?.kind).toBe("seeding");
    expect(fetches).toBe(3); // initial rejection, plan and register each read current evidence
    expect(f.repo.getJobExecution(receipt.jobId)!.run_id).toBe(runId);
    expect(queueCrossSeed(f.repo, legacy).jobId).toBe(receipt.jobId);
    expect(queueCrossSeed(f.repo, { ...legacy, policy: { version: 2, minimumReuseRatio: 0.4, maximumExtraBytes: 8 } }).jobId).toBe(receipt.jobId);
    expect(f.repo.crossSeed.receipt(f.command.operationId)?.commandHash).toBe(oldHash);
    expect(f.repo.crossSeed.receipt(f.command.operationId)?.command).toEqual(legacy);
  } finally { await f.cleanup(); }
});

test("a lost default-policy enqueue acknowledgement replays across versions without changing the stored command", async () => {
  const f = await fixture();
  try {
    const legacy = { ...f.command, policy: { version: 1 as const, minimumReuseRatio: 0.8,
      maximumExtraBytes: 512 * 1024 ** 2, maximumCandidateBytes: 100 * 1024 ** 3 } };
    const before = queueCrossSeed(f.repo, legacy), { policy, ...implicit } = legacy;
    expect(queueCrossSeed(f.repo, implicit)).toEqual(before);
    expect(() => queueCrossSeed(f.repo, { ...implicit, scope: { ...implicit.scope, targetId: 999 } })).toThrow("another command");
    expect(() => queueCrossSeed(f.repo, { ...implicit, policy: { maximumExtraBytes: 1 } })).toThrow("another command");
    expect(f.repo.crossSeed.receipt(legacy.operationId)?.command.policy).toEqual(policy);
    expect(f.repo.crossSeed.receipts()).toHaveLength(1);
  } finally { await f.cleanup(); }
});

test("reuse does not snatch a release with an already-registered advertised identity", async () => {
  const f = await fixture();
  try {
    const ref = { clientId: f.adapters.client!(f.command.scope).id, nativeId: f.metadata.infoHash };
    f.repo.reserveReuseTorrent(ref, { rootId: "movies", relativePath: "existing" }, "existing", f.command.scope, randomUUID());
    f.adapters.fetchMetainfo = async () => { throw new Error("Unexpected upstream fetch"); };
    expect((await execute(f)).outcome).toMatchObject({ kind: "skipped", infoHash: ref.nativeId });
    expect(indexerTrafficPrometheus(f.repo)).toContain('purpose="reuse",event="metainfo_prefiltered"} 1');
  } finally { await f.cleanup(); }
});

test("reuse recognizes the same book and audio formats as canonical downloads", () => {
  for (const ext of ["FLAC", "opus", "mobi", "azw3", "nfo"]) {
    const candidate = reuseCandidate(bencode.encode({ info: { name: `example.${ext}`, length: 8,
      "piece length": 16384, pieces: Buffer.alloc(20) } }));
    expect(candidate.files[0]?.role).toBe(ext === "nfo" ? "sidecar" : "content");
  }
});

test("a manifest over 2000 files is evaluated and skipped when no members match", async () => {
  const metainfo = new Uint8Array(bencode.encode({ info: { name: "LargeList", "piece length": 16384,
      pieces: Buffer.alloc(20), files: Array.from({ length: 2001 }, (_, i) => ({ path: [`file-${i}.mkv`], length: 1 })) } }));
  const f = await fixture("abcdefgh", "abcdefgh", "", false, metainfo);
  try {
    const result = await execute(f);
    expect(result.outcome?.kind).toBe("skipped");
    expect(result.outcome?.reason).not.toContain("limit");
    expect(f.repo.getJobStatus(result.jobId)).toBe("succeeded");
    expect(f.counts()).toEqual({ adds: 0, resumes: 0, stops: 0 });
  } finally { await f.cleanup(); }
});

test("missing sidecars do not silently cause a full client scan", async () => {
  const f = await fixture("abcdefgh", "abcdefgh", "!!");
  try {
    expect((await execute(f)).outcome).toMatchObject({ kind: "unsupported", reason: expect.stringContaining("incomplete layout") });
    expect(f.counts().adds).toBe(0);
  } finally { await f.cleanup(); }
});

for (const storage of ["original","converted"]) test(`same-length tail mismatch removes only its incompatible registration when the client detects it (${storage})`, async () => {
  const f = await fixture("abcdefgX", "abcdefgh", "");
  try {
    if (storage === "converted") convertApplication(f.db);
    const client = f.adapters.client!(f.command.scope), inspect = client.inspect.bind(client);
    client.inspect = async ref => ({ ...await inspect(ref), ...(f.counts().resumes ? { integrityError: "piece-mismatch" as const } : {}) });
    const result = await execute(f);
    expect(result.outcome).toMatchObject({ kind: "incompatible" });
    expect(f.repo.crossSeed.isIncompatible(f.metadata.infoHash, result.outcome!.planId!)).toBe(true);
    if (storage === "converted") {
      expect(f.db.query("SELECT * FROM lifecycle_transfer_files").all()).toEqual([]);
      expect(f.db.query("SELECT * FROM lifecycle_transfers").all()).toEqual([]);
      expect(f.db.query("SELECT count(*) FROM lifecycle_files").values()).toEqual([[1]]);
    }
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgX");
    expect(f.repo.movies.target(f.command.scope.targetId)!.active_version_id).toBe(f.version);
  } finally { await f.cleanup(); }
});

test("a lost add checkpoint reconciles the same owned record and never repeats publication", async () => {
  const f = await fixture(); let lost = false;
  try {
    const result = await execute(f, queueCrossSeed(f.repo, f.command), ctx => {
      const execution = ctx.execution!;
      return { ...ctx, execution: { ...execution, run: <T>(name: string, action: () => T | Promise<T>): Promise<T> =>
        execution.run(name, async () => {
          const value = await action();
          if (name === "reuse:optimistic:add" && !lost) { lost = true; throw new Error("lost add checkpoint"); }
          return value;
        }) } };
    });
    expect(lost).toBe(true); expect(result.outcome?.kind).toBe("seeding");
    expect(f.counts()).toEqual({ adds: 2, resumes: 1, stops: 0 });
    expect(f.db.query(`SELECT COUNT(*) FROM ${torrentReads(f.db).keys}`).values()).toEqual([[1]]);
    expect(f.repo.movies.target(f.command.scope.targetId)!.active_version_id).toBe(f.version);
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
  } finally { await f.cleanup(); }
});

test("a client-initiated bulk check is paused rather than allowed to scan the shared source", async () => {
  const f = await fixture();
  try {
    const client = f.adapters.client!(f.command.scope), inspect = client.inspect.bind(client);
    client.inspect = async ref => ({ ...await inspect(ref), state: "checking" });
    expect((await execute(f)).outcome).toMatchObject({ kind: "stalled", reason: expect.stringContaining("bulk check") });
    expect(f.counts().stops).toBe(1);
    expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
  } finally { await f.cleanup(); }
});

test("a warning from one tracker does not stop an otherwise active candidate", async () => {
  const f = await fixture();
  try {
    const client = f.adapters.client!(f.command.scope), inspect = client.inspect.bind(client);
    let warned = false;
    client.inspect = async ref => {
      const snapshot = await inspect(ref);
      if (f.counts().resumes && !warned) {
        warned = true;
        return { ...snapshot, complete: false, state: "downloading", message: "One tracker unavailable" };
      }
      return snapshot;
    };
    expect((await execute(f)).outcome?.kind).toBe("seeding");
    expect(warned).toBe(true); expect(f.counts().stops).toBe(0);
  } finally { await f.cleanup(); }
});

test("a movie cannot authorize TV reuse for the same numeric ID, even with inventory", async () => {
  const f = await fixture();
  try {
    const movie = f.command.scope;
    const tv = { media: "tv" as const, targetId: movie.targetId };
    const inventory = spyOn(f.repo.crossSeed, "hasFiles").mockReturnValue(true);
    try {
      expect(canReuse(f.repo, movie)).toBe(true);
      expect(canReuse(f.repo, tv)).toBe(false);
      expect(() => assertCrossSeedDemand(f.repo, tv)).toThrow("missing");
    } finally { inventory.mockRestore(); }
  } finally { await f.cleanup(); }
});

test("reuse holds its target lane, not a global lock that blocks unrelated acquisitions", async () => {
  const f = await fixture();
  try {
    const queued = queueCrossSeed(f.repo, f.command);
    const keys = jobLockKeys(f.repo, f.repo.getJob(queued.jobId)!);
    expect(keys).toEqual([`movie-target:${f.command.scope.targetId}`]);
    expect(lockSetsConflict(new Set(keys), ["tv-target:99"])).toBe(false);
    expect(lockSetsConflict(new Set(keys), [`movie-target:${f.command.scope.targetId}`])).toBe(true);
    expect(lockSetsConflict(new Set(keys), ["*"])).toBe(true);
  } finally { await f.cleanup(); }
});

test("TV reuse has an independent per-target lane while retention and unknown scopes remain exclusive", async () => {
  const f = await fixture();
  try {
    const command = crossSeedCommandSchema.parse({ ...f.command, scope: { media: "tv", targetId: 123 } });
    const job = f.repo.createJob({ type: "torrent_reuse", payload: { operationId: command.operationId } });
    f.repo.setJsonState(crossSeedStateKey(command.operationId), { command, jobId: job.id });
    const keys = jobLockKeys(f.repo, f.repo.getJob(job.id)!);
    expect(keys).toEqual(["reuse:tv:123"]);
    expect(lockSetsConflict(new Set(keys), ["tv-target:123"])).toBe(false);
    expect(lockSetsConflict(new Set(keys), ["reuse:tv:123"])).toBe(true);
    expect(lockSetsConflict(new Set(keys), ["reuse:tv:124"])).toBe(false);
    expect(lockSetsConflict(new Set(keys), ["*"])).toBe(true);
    expect(lockSetsConflict(new Set(["*"]), keys)).toBe(true);
    const unknown = f.repo.createJob({ type: "torrent_reuse", payload: { operationId: randomUUID() } });
    expect(jobLockKeys(f.repo, f.repo.getJob(unknown.id)!)).toEqual(["*"]);
  } finally { await f.cleanup(); }
});

test("TV publication advances selection while same-target reuse proofs remain serialized and preserve their source", async () => {
  const f = await fixture("abcdefgh", "abcdefgh", "");
  let release!: () => void;
  const hold = new Promise<void>(resolve => { release = resolve; });
  let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  try {
    const settings = f.repo.getSettings(); settings.tv.managedRoot = f.root; settings.tv.plexViewPath = "/server/tv";
    f.repo.updateSettings(settings);
    const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reuse", username: "reuse", isAdmin: true });
    const request = f.repo.tv.request(user.id, { key: "tvdb:701", tvdbId: 701, tmdbId: null, title: "Concurrent publication",
      aliases: [], year: 2020, anime: false, relations: [], episodes: [{ key: "tvdb:70101", title: "Episode one",
        airDate: "2020-01-01", runtimeMinutes: 24, refs: [{ provider: "tvdb", id: "70101", source: "fixture" }],
        numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: 1 }] }] }, settings.movies.qualityPolicy, ["tvdb:70101"]);
    const oldAcquisition = f.repo.tv.startAcquisition(request.targetId, "initial", () =>
      f.repo.createJob({ type: "metadata_hydration" }).id, request.requestId).acquisition;
    const oldId = randomUUID(), oldPath = `files/${oldId.slice(0, 2)}/${oldId}.mkv`;
    const oldSource = path.join(f.root, "objects", oldPath);
    await fs.mkdir(path.dirname(oldSource), { recursive: true }); await fs.writeFile(oldSource, "abcdefgh", { mode: 0o444 });
    const oldFile = { id: oldId, relativePath: oldPath, sizeBytes: 8, probe: {} };
    const oldVersion = f.repo.tv.recordVersion(oldAcquisition.id, { identityVerified: true }, [{ ...oldFile, episodeIds: request.episodeIds }]);
    f.repo.tv.stagePublication(request.targetId, oldVersion, 0);
    f.repo.tv.promotePublication(request.targetId, oldVersion, 0); f.repo.tv.clearPublication(request.targetId, oldVersion);
    f.repo.tv.finishAcquisition(oldAcquisition.id);
    const feed = f.repo.releaseInbox.ensureFeed("tv-concurrent-reuse", "Other tracker", "tv", new Date().toISOString());
    const [releaseId] = f.repo.releaseInbox.ingest(feed.id, [{ ...f.repo.releaseInbox.entries([f.command.releaseId!])[0]!.result,
      mediaType: "tv", guid: "tv-concurrent-copy" }], new Date().toISOString());
    const command = crossSeedCommandSchema.parse({ ...f.command, operationId: randomUUID(), scope: { media: "tv", targetId: request.targetId }, releaseId });
    const first = queueCrossSeed(f.repo, command);
    const entered = new Set<number>();
    let firstHeld = false;
    runtime = await testWorker(f.ctx, {
      processJob: async (ctx, job) => {
        if (job.type === "torrent_reuse") return processCrossSeed({ ...ctx, execution: { ...ctx.execution!,
          run: (name, action) => ctx.execution!.run(name, async () => {
            entered.add(job.id);
            if (job.id === first.jobId && name === "reuse:optimistic:layout") { firstHeld = true; await hold; }
            return action();
          }) } }, job);
        if (job.type === "tv_acquire") {
          await ctx.execution!.run("publish-selected", () => publishTvVersion({ repo: ctx.repo.tv,
            roots: tvRoots(f.root, "/server/tv"), targetId: request.targetId, versionId: nextVersion,
            assertActive: () => ctx.execution!.assertActive(),
            library: { scan: async () => {}, verify: async (_entry, files) => files.length === 1 &&
              files[0]!.episodes[0]!.refs.some(ref => ref.provider === "tvdb" && ref.id === "70101") } }));
        }
        return "done";
      }
    });
    const until = async (check: () => boolean) => {
      const end = Date.now() + 4000;
      while (!check()) { if (Date.now() > end) throw new Error("Concurrent TV publication timed out"); await Bun.sleep(10); }
    };
    await runtime.reconcile(); await until(() => firstHeld);
    const second = queueCrossSeed(f.repo, { ...command, operationId: randomUUID() });
    const publication = f.repo.tv.startAcquisition(request.targetId, "recovery", id =>
      f.repo.createJob({ type: "tv_acquire", payload: { acquisitionId: id } }).id, request.requestId).acquisition;
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`, replacement = "replacement episode";
    await fs.mkdir(path.dirname(path.join(f.root, "objects", relativePath)), { recursive: true });
    await fs.writeFile(path.join(f.root, "objects", relativePath), replacement, { mode: 0o444 });
    const nextVersion = f.repo.tv.recordVersion(publication.id, { identityVerified: true }, [{ id, relativePath,
      sizeBytes: replacement.length, probe: {}, episodeIds: request.episodeIds }]);
    await runtime.reconcile();
    await until(() => f.repo.getJobStatus(publication.job_id!) === "succeeded");
    expect(entered.has(second.jobId)).toBe(false);
    expect(f.repo.tv.activeEpisodes(request.targetId)).toEqual([{ episode_id: request.episodeIds[0]!, version_id: nextVersion }]);
    const [entry] = tvViewEntries(f.repo.tv, tvRoots(f.root, "/server/tv"));
    expect(await fs.realpath(path.join(tvRoots(f.root, "/server/tv").viewRoot, entry!.relativePath))).toBe(path.join(f.root, "objects", relativePath));
    expect(await fs.readFile(oldSource, "utf8")).toBe("abcdefgh");
    release();
    await until(() => [first, second].every(receipt => f.repo.getJobStatus(receipt.jobId) === "succeeded"));
    // A durable mtime wait releases the lane; either job may win registration.
    const results = [first, second].map(receipt => f.repo.crossSeed.receipt(receipt.command.operationId)!);
    expect(results.map(receipt => receipt.outcome?.kind).sort()).toEqual(["seeding", "skipped"]);
    const winner = results.find(receipt => receipt.outcome?.kind === "seeding")!;
    expect(f.repo.crossSeed.registrationOwner({ clientId: f.adapters.client!(command.scope).id,
      nativeId: f.metadata.infoHash })).toBe(winner.command.operationId);
    expect(f.counts().adds).toBe(1);
    expect(f.repo.tv.activeEpisodes(request.targetId)[0]!.version_id).toBe(nextVersion);
    expect(await fs.readFile(oldSource, "utf8")).toBe("abcdefgh");
  } finally { release(); await runtime?.stop(); await f.cleanup(); }
}, 15000);

test("parallel targets with the same torrent hash cannot overwrite the winning add intent or owner", async () => {
  const f = await fixture("abcdefgh", "abcdefgh", "");
  let releaseAdd!: () => void;
  const addGate = new Promise<void>(resolve => { releaseAdd = resolve; });
  let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  try {
    const settings = f.repo.getSettings();
    const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reuse", username: "reuse", isAdmin: true });
    const request = f.repo.movies.request(user.id, { ...fixtureMovie, tmdbId: 102 }, settings.movies.qualityPolicy);
    const acquisition = f.repo.movies.startAcquisition(request.targetId, "initial", () => f.repo.createJob({ type: "movie_acquire" }).id).acquisition;
    const fileId = randomUUID(), relativePath = `files/${fileId.slice(0, 2)}/${fileId}.mkv`;
    const canonical = path.join(f.root, "objects", relativePath);
    await fs.mkdir(path.dirname(canonical), { recursive: true }); await fs.writeFile(canonical, "abcdefgh", { mode: 0o444 });
    const version = f.repo.movies.recordVersion(acquisition.id, fixtureFacts(), [{ id: fileId, relativePath, sizeBytes: 8, probe: {} }]);
    f.repo.movies.selectVersion(request.targetId, version, f.repo.movies.target(request.targetId)!.revision);
    f.repo.movies.finishAcquisition(acquisition.id);
    const secondCommand = crossSeedCommandSchema.parse({ ...f.command, operationId: randomUUID(), scope: { media: "movie", targetId: request.targetId } });
    const first = queueCrossSeed(f.repo, f.command), second = queueCrossSeed(f.repo, secondCommand);
    const client = f.adapters.client!(f.command.scope), ensureAdded = client.ensureAdded.bind(client);
    let calls = 0, winningLocation: DownloadLocation | undefined;
    client.ensureAdded = async input => {
      calls++; winningLocation = structuredClone(input.location);
      await addGate;
      return ensureAdded(input);
    };
    const staged = new Set<number>();
    runtime = await testWorker(f.ctx, {

      processJob: (ctx, job) => job.type !== "torrent_reuse" ? Promise.resolve("done" as const) : processCrossSeed({ ...ctx,
        execution: { ...ctx.execution!, run: (name, handler) => ctx.execution!.run(name, async () => {
          const result = await handler(); if (name === "reuse:optimistic:layout") staged.add(job.id); return result;
        }) },
      }, job),
    });
    await runtime.reconcile();
    const until = async (check: () => boolean) => {
      const deadline = Date.now() + 8000;
      while (!check()) { if (Date.now() > deadline) throw new Error("Parallel reuse acceptance timed out"); await Bun.sleep(10); }
    };
    await until(() => staged.size === 2 && calls === 1);
    const initialIntent = structuredClone(winningLocation);
    releaseAdd();
    await until(() => [first, second].every(receipt => f.repo.getJobStatus(receipt.jobId) === "succeeded"));
    expect(calls).toBe(1); expect(f.counts().adds).toBe(1);
    expect(winningLocation).toEqual(initialIntent);
    const receipts = [f.repo.crossSeed.receipt(f.command.operationId)!, f.repo.crossSeed.receipt(secondCommand.operationId)!];
    expect(receipts.map(receipt => receipt.outcome?.kind).sort()).toEqual(["seeding", "skipped"]);
    const winner = receipts.find(receipt => receipt.outcome?.kind === "seeding")!;
    const ref = { clientId: client.id, nativeId: f.metadata.infoHash };
    expect(f.repo.crossSeed.registrationOwner(ref)).toBe(winner.command.operationId);
    expect(JSON.parse(f.repo.reuseTorrent(ref)!.location_json)).toEqual(initialIntent);
    expect(receipts.find(receipt => receipt.outcome?.kind === "skipped")!.outcome?.reason).toContain("another registered operation");
  } finally { releaseAdd(); await runtime?.stop(); await f.cleanup(); }
}, 15_000);

test("an unsupported CoW filesystem has an explicit no-action outcome, not a full-copy fallback", async () => {
  const f = await fixture();
  try {
    f.adapters.materialize = async () => ({ status: "unsupported", reason: "CoW unavailable" });
    expect((await execute(f)).outcome?.kind).toBe("unsupported");
    expect(f.counts().adds).toBe(0); expect(await fs.readFile(f.canonical, "utf8")).toBe("abcdefgh");
  } finally { await f.cleanup(); }
});

test("eviction fencing and immutable inbox identity reject commands without starting torrents", async () => {
  const f = await fixture();
  try {
    expect(() => queueCrossSeed(f.repo, { ...f.command, releaseId: 9999 })).toThrow("retained");
    const intent = f.repo.retention.get({ namespace: "movie-target", id: String(f.command.scope.targetId) })!;
    f.repo.retention.evict({ namespace: "movie-target", id: String(f.command.scope.targetId) }, { expectedRevision: intent.revision, reason: "fixture" });
    expect(() => queueCrossSeed(f.repo, f.command)).toThrow("evicted");
    expect(f.counts().adds).toBe(0);
  } finally { await f.cleanup(); }
});

test("completed targets are considered by RSS without per-title searches or waiting for a quality upgrade", async () => {
  const f = await fixture();
  try {
    const job = f.repo.createJob({ type: "torrent_reuse_feed", payload: { releaseIds: [f.command.releaseId] } });
    const ctx = { ...f.ctx, movieFeedMatcher: async () => [{ targetId: f.command.scope.targetId, releaseIndexes: [0], reason: "Same movie, another tracker" }] };
    await discoverCrossSeeds(ctx, job); await discoverCrossSeeds(ctx, job);
    const operations = f.repo.crossSeed.receipts();
    expect(operations).toHaveLength(1); expect(operations[0]!.command.scope).toEqual(f.command.scope);
    expect(f.counts().adds).toBe(0);
  } finally { await f.cleanup(); }
});

test("reuse RPC is admin-only, accepts only retained release IDs, and reads status without effects", async () => {
  const f = await fixture();
  try {
    for (const name of ["admin", "reader"]) {
      const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: name, username: name, isAdmin: name === "admin" });
      f.repo.identity.createSession(user.id, hashSessionToken(name), null, "browser");
    }
    const handler = createPodibleFetchHandler(f.repo, Date.now());
    const rpc = async (method: string, token: string, params: unknown = {}) => {
      const response = await handler(new Request("http://localhost/rpc", { method: "POST",
        headers: { cookie: `podible_session=${token}`, "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) }));
      return await response.json() as any;
    };
    for (const method of ["crossSeed.create", "crossSeed.preview", "crossSeed.status", "crossSeed.reportNuked"]) {
      expect((await rpc(method, "missing")).error.code).toBe(-32001);
      expect((await rpc(method, "reader")).error.code).toBe(-32003);
    }
    expect((await rpc("crossSeed.create", "admin", { ...f.command, url: "https://arbitrary.invalid/torrent" })).error).toBeTruthy();
    const first = (await rpc("crossSeed.create", "admin", f.command)).result;
    expect(first.jobId).toBeGreaterThan(0);
    expect((await rpc("crossSeed.create", "admin", f.command)).result.jobId).toBe(first.jobId);
    const status = (await rpc("crossSeed.status", "admin", { operationId: f.command.operationId })).result;
    expect(status.operations).toHaveLength(1);
    expect(JSON.stringify(status)).not.toContain("fixture.invalid");
    expect(f.counts()).toEqual({ adds: 0, resumes: 0, stops: 0 });
  } finally { await f.cleanup(); }
});

test("RSS reuse queues every routed release rather than silently dropping the fifth match", async () => {
  const f = await fixture();
  try {
    const now = new Date().toISOString();
    const entry = f.repo.releaseInbox.entries([f.command.releaseId!])[0]!;
    const ids = f.repo.releaseInbox.ingest(entry.feed_id, Array.from({ length: 6 }, (_, i) => ({
      ...entry.result, guid: `extra-${i}`, infoHash: null,
    })), now);
    const job = f.repo.createJob({ type: "torrent_reuse_feed", payload: { releaseIds: ids } });
    await discoverCrossSeeds({ ...f.ctx, movieFeedMatcher: async () => [{ targetId: f.command.scope.targetId,
      releaseIndexes: ids.map((_, i) => i), reason: "Same work" }] }, job);
    expect(f.repo.crossSeed.receipts()).toHaveLength(6);
  } finally { await f.cleanup(); }
});

test("TV reuse reads its own canonical pool and leaves episode publication unchanged", async () => {
  const f = await fixture();
  try {
    const settings = f.repo.getSettings(); settings.tv.managedRoot = f.root; f.repo.updateSettings(settings);
    const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: "tv-reuse", username: "tv-reuse", isAdmin: true });
    const request = f.repo.tv.request(user.id, { key: "tvdb:123", tvdbId: 123, tmdbId: null, title: "Fixture TV", year: 2020,
      aliases: [], anime: false, relations: [], episodes: [{ key: "tvdb:1234", title: "Pilot", airDate: "2020-01-01", runtimeMinutes: 24,
        numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: 1 }] }] }, settings.movies.qualityPolicy, ["tvdb:1234"]);
    const acquisition = f.repo.tv.startAcquisition(request.targetId, "initial", id => f.repo.createJob({
      type: "tv_acquire", payload: { acquisitionId: id } }).id, request.requestId).acquisition;
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
    const source = path.join(f.root, "objects", relativePath);
    await fs.mkdir(path.dirname(source), { recursive: true }); await fs.writeFile(source, "abcdefgh", { mode: 0o444 });
    const version = f.repo.tv.recordVersion(acquisition.id, { identityVerified: true }, [{ id, relativePath, sizeBytes: 8,
      probe: {}, episodeIds: request.episodeIds }]);
    const revision = f.repo.tv.target(request.targetId)!.revision;
    f.repo.tv.stagePublication(request.targetId, version, revision);
    f.repo.tv.promotePublication(request.targetId, version, revision);
    f.repo.tv.clearPublication(request.targetId, version); f.repo.tv.finishAcquisition(acquisition.id);
    const published = f.repo.tv.activeEpisodes(request.targetId);
    const entry = f.repo.releaseInbox.entries([f.command.releaseId!])[0]!;
    const now = new Date().toISOString(), feed = f.repo.releaseInbox.ensureFeed("tv-reuse", "Other tracker", "tv", now);
    const [releaseId] = f.repo.releaseInbox.ingest(feed.id, [{ ...entry.result, mediaType: "tv", guid: "tv-candidate" }], now);
    f.command.scope = { media: "tv", targetId: request.targetId }; f.command.releaseId = releaseId!;
    const plan = await crossSeedPlan(f.repo, f.repo.getSettings(), f.command, f.metainfo);
    expect(plan.files[0]!.source?.id).toBe(id);
    expect((await execute(f)).outcome?.kind).toBe("seeding");
    expect(f.repo.tv.activeEpisodes(request.targetId)).toEqual(published);
    expect(await fs.readFile(source, "utf8")).toBe("abcdefgh");
  } finally { await f.cleanup(); }
});

test("retry after cleanup resumes the live record instead of trusting a cached start or completion", async () => {
  const f = await fixture(); let failed = false;
  try {
    const client = f.adapters.client!(f.command.scope), inspect = client.inspect.bind(client);
    client.inspect = async ref => {
      if (f.counts().resumes && !failed) { failed = true; throw new Error("Transient observation failure after start"); }
      return inspect(ref);
    };
    const receipt = queueCrossSeed(f.repo, f.command);
    await execute(f, receipt, undefined, true);
    expect(f.repo.getJob(receipt.jobId)?.status).toBe("failed");
    expect(f.repo.crossSeed.receipt(f.command.operationId)?.outcome).toBeUndefined();
    expect((await inspect({ clientId: client.id, nativeId: f.metadata.infoHash })).state).toBe("inactive");
    const run = f.repo.getJobExecution(receipt.jobId)!.run_id;
    f.repo.retryJob(receipt.jobId);
    expect((await execute(f, receipt)).outcome?.kind).toBe("seeding");
    expect(f.repo.getJobExecution(receipt.jobId)!.run_id).toBe(run);
    expect(f.counts()).toEqual({ adds: 1, resumes: 2, stops: 1 });
    expect((await inspect({ clientId: client.id, nativeId: f.metadata.infoHash })).state).toBe("seeding");
  } finally { await f.cleanup(); }
});

test("another reuse command cannot recheck or relocate an already registered seed", async () => {
  const f = await fixture();
  try {
    expect((await execute(f)).outcome?.kind).toBe("seeding");
    f.command.operationId = randomUUID(); f.command.policy.maximumExtraBytes++;
    expect((await execute(f)).outcome).toMatchObject({ kind: "skipped", reason: "Torrent identity already belongs to another registered operation" });
    expect(f.counts()).toEqual({ adds: 1, resumes: 1, stops: 0 });
  } finally { await f.cleanup(); }
});

test("an old operation receipt does not permanently own a registry identity after record retirement", async () => {
  const f = await fixture();
  try {
    await execute(f);
    const ref = { clientId: f.adapters.client!(f.command.scope).id, nativeId: f.metadata.infoHash };
    const retired = f.repo.reuseTorrent(ref)!;
    f.db.query(`DELETE FROM ${torrentReads(f.db).keys} WHERE id=?`).run(retired.id);
    const operationId = randomUUID();
    f.repo.reserveReuseTorrent(ref, JSON.parse(retired.location_json), "fresh-retained-offer", f.command.scope, operationId);
    expect(f.repo.crossSeed.registrationOwner(ref)).toBe(operationId);
    expect(() => f.repo.reserveReuseTorrent(ref, JSON.parse(retired.location_json), "other", f.command.scope, randomUUID())).toThrow("another operation");
  } finally { await f.cleanup(); }
});

test("feed retry rematches the reduced scope after live eviction", async () => {
  const f = await fixture();
  try {
    const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: "second", username: "second", isAdmin: true });
    const second = f.repo.movies.request(user.id, { ...fixtureMovie, tmdbId: 999 }, f.repo.getSettings().movies.qualityPolicy);
    const acquisition = f.repo.movies.startAcquisition(second.targetId, "initial", () => f.repo.createJob({ type: "movie_acquire" }).id).acquisition;
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
    await fs.mkdir(path.dirname(path.join(f.root, "objects", relativePath)), { recursive: true });
    await fs.writeFile(path.join(f.root, "objects", relativePath), "ijklmnop", { mode: 0o444 });
    f.repo.movies.recordVersion(acquisition.id, fixtureFacts(), [{ id, relativePath, sizeBytes: 8, probe: {} }]);
    f.repo.movies.finishAcquisition(acquisition.id);
    const job = f.repo.createJob({ type: "torrent_reuse_feed", payload: { releaseIds: [f.command.releaseId] }, maxAttempts: 1 });
    let interrupted = false, matches = 0;
    const context: WorkerContext = { ...f.ctx, movieFeedMatcher: async ({ targets }) => {
      matches++; return targets.map(target => ({ targetId: target.targetId, releaseIndexes: [0], reason: "Fixture routing" }));
    } };
    const run = async () => {
      const runtime = await testWorker(context, {
         processJob: async (ctx, current) => {
          if (current.id !== job.id) return "done";
          const execution = ctx.execution!;
          return discoverCrossSeeds({ ...ctx, execution: { ...execution,
            run: <T>(name: string, action: () => T | Promise<T>) => execution.run(name, async () => {
              const result = await action();
              if (name.startsWith("reuse-feed:queue:") && !interrupted) {
                interrupted = true;
                const key = { namespace: "movie-target" as const, id: String(f.command.scope.targetId) };
                f.repo.retention.evict(key, { expectedRevision: f.repo.retention.get(key)!.revision, reason: "Fixture eviction" });
                throw new Error("Lost queue checkpoint after target eviction");
              }
              return result;
            }) } }, current);
        },
      });
      try {
        await runtime.reconcile(); const deadline = Date.now() + 10_000;
        while (!["failed", "succeeded"].includes(f.repo.getJob(job.id)?.status ?? "")) {
          if (Date.now() > deadline) throw new Error("Feed replay timed out"); await Bun.sleep(10);
        }
      } finally { await runtime.stop(); }
    };
    await run(); expect(f.repo.getJob(job.id)?.status).toBe("failed");
    f.repo.retryJob(job.id); await run();
    expect(f.repo.getJob(job.id)?.status).toBe("succeeded");
    expect(matches).toBe(2);
    expect(f.repo.crossSeed.receipts().map(r => r.command.scope.targetId).sort()).toEqual([f.command.scope.targetId, second.targetId].sort());
    expect(f.counts().adds).toBe(0);
  } finally { await f.cleanup(); }
});
