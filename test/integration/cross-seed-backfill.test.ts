import { historicalSeed } from "../fixtures/historical-reuse";
import {
  forCancelCrossSeedBackfill, forCrossSeedBackfillStatus, forMovieAdmission, forQueueCrossSeed,
  forQueueSelectedCrossSeeds, forRememberSelectedCopies, forStartCrossSeedBackfill,
} from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { key, targetKey } from "../../src/media/backfill-progress";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { testWorker, type WorkerHost } from "../fixtures/native-worker";
import { startCrossSeedBackfill, crossSeedBackfillStatus, latestCrossSeedBackfill, cancelCrossSeedBackfill,
  type CrossSeedBackfillAdapters } from "../../src/media/cross-seed-backfill";
import type { IndexerGateway, IndexerMedia, SearchResult } from "../../src/media/indexer-gateway";
import { IndexerError, indexerFailure, type IndexerFailure } from "@podible/application/providers";
import { fixtureMovie, fixtureFacts } from "../fixtures/movie-services";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { queueSelectedCrossSeeds } from "../fixtures/selected-cross-seeds";
import { discoveryTick, feedTask } from "../fixtures/feed-worker";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { rememberSelectedCopies } from "../../src/media/selected-copies";
import { feedIdentity } from "../../src/media/release-inbox";

const source = { name: "Fixture tracker", baseUrl: "https://fixture.invalid/1/api", apiKey: "private-secret" };
function result(media: IndexerMedia, guid = "candidate"): SearchResult<IndexerMedia> {
  return { mediaType: media, title: "Retained work", provider: source.name, guid, url: `https://fixture.invalid/download/${guid}?secret=hidden`,
    infoHash: null, sizeBytes: 8, seeders: 1, leechers: 0, raw: {} };
}
function gateway(handler: (sources: { name: string }[], query: string, media: IndexerMedia, limit: number) => Promise<{ results: SearchResult<IndexerMedia>[]; failures: IndexerFailure[] }>): Pick<IndexerGateway, "search"> {
  return { search: ((sources, query, media, options) => handler(sources, query, media, options?.limit ?? 0)) as IndexerGateway["search"] };
}
async function fixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-backfill-")), db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db); repo.settings.ensureSettings();
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "admin", username: "admin", isAdmin: true });
  const book = (media: "audio" | "ebook", title = "Retained work") => {
    const book = repo.catalog.createBook({ title, author: "Fixture Author" });
    const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: media });
    repo.assets.addAsset({ bookId: book.id, manifestationId: manifestation.id, kind: "single", mime: media === "audio" ? "audio/mp4" : "application/epub+zip", totalSize: 8,
      files: [{ path: `/fixture/${book.id}/${media}`, size: 8, start: 0, end: 8, durationMs: media === "audio" ? 1000 : 0 }] });
    return book;
  };
  const movie = () => {
    const request = repo.movies.request(user.id, fixtureMovie, repo.settings.ensureSettings().movies.qualityPolicy);
    const acquisition = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
    const id = randomUUID();
    const version = repo.movies.recordVersion(acquisition.id, fixtureFacts(), [{ id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 8, probe: {} }]);
    publishFixtureMovie(repo.movies, request.targetId, version, repo.movies.target(request.targetId)!.revision); repo.movies.finishAcquisition(acquisition.id);
  };
  const tv = (key: number) => {
    const request = repo.tv.request(user.id, { key: `tvdb:${key}`, tvdbId: key, tmdbId: null, title: "Same Series", year: 2020,
      aliases: [], anime: false, relations: [], episodes: [{ key: `tvdb:${key}1`, title: "Pilot", airDate: "2020-01-01", runtimeMinutes: 24,
        numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: 1 }] }] }, repo.settings.ensureSettings().movies.qualityPolicy, [`tvdb:${key}1`]);
    const acquisition = repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial" }).primary!.acquisition;
    const id = randomUUID(), version = repo.tv.recordVersion(acquisition.key!, { identityVerified: true }, [{ id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 8, probe: {}, episodeIds: request.episodeIds }]);
    const revision = repo.tv.target(request.targetId)!.revision;
    repo.tv.stagePublication(request.targetId, version, revision);
    repo.tv.promotePublication(request.targetId, version, revision, {
      verified: request.episodeIds.map(id => "tv:" + request.targetId + ":" + id)
    });
    repo.tv.clearPublication(request.targetId, version); repo.tv.finishAcquisition(acquisition.key!);
    return request.targetId;
  };
  const ctx: WorkerHost = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {},
    bookFeedMatcher: async ({ targets, releases }) => targets.map(target => ({ bookId: target.bookId, media: target.media, releaseIndexes: releases.map((_, i) => i), reason: "Same work" })),
    movieFeedMatcher: async ({ targets, offers }) => targets.map(target => ({ targetId: target.targetId, releaseIndexes: offers.map((_, i) => i), reason: "Same work" })),
    tvFeedMatcher: async ({ targets, offers }) => targets.map(target => ({ targetId: target.targetId, releaseIndexes: offers.map((_, i) => i), reason: "Same work" })) };
  async function run(requestId: string, adapters: CrossSeedBackfillAdapters) {
    const { jobId } = startCrossSeedBackfill(forStartCrossSeedBackfill(repo), { requestId });
    for (;;) {
      await discoveryTick(ctx, jobId, {backfill: adapters});
      const op = repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id)!;
      expect(op.lease).toBeNull();
      if (op.status !== "ready") return repo.jobs.getJobStatus(jobId);
    }
  }
  return { root, db, repo, user, ctx, book, movie, tv, run,
    async close() { db.close(); await rm(root, { recursive: true, force: true }); } };
}

test("matching files are paged from one ordered inventory snapshot", async () => {
  const f = await fixture();
  try {
    const book = f.repo.catalog.createBook({ title: "Long work", author: "Fixture Author" });
    const format = f.repo.assets.addManifestation({ bookId: book.id, kind: "audio" });
    const add = (offset: number, count: number) => f.repo.assets.addAsset({
      bookId: book.id, manifestationId: format.id, kind: "multi", mime: "audio/mpeg", totalSize: count * 8,
      files: Array.from({ length: count }, (_, i) => ({
        path: `/fixture/${book.id}/${offset + i}.mp3`, size: 8, start: 8 * i, end: 8 * (i + 1), durationMs: 1000,
      })),
    });
    add(0, 501);
    const scope = { media: "audio" as const, targetId: book.id }, inventory = f.repo.crossSeed;
    const pages = inventory.filePages(scope, [8, 8]);
    const first = pages.next().value!;
    expect(first).toHaveLength(250);
    add(501, 2);
    const rest = [...pages];
    expect(rest.map(page => page.length)).toEqual([250, 1]);
    const ids = [...first, ...rest.flat()].map(file => file.id);
    expect(ids).toEqual([...new Set(ids)].sort());
    expect(inventory.files(scope, [8])).toHaveLength(503);
  } finally { await f.close(); }
});

test("every format checks the same intact version files for eligibility, planning and retries", async () => {
  const f = await fixture();
  try {
    f.movie();
    const inventory = f.repo.crossSeed;
    for (const scope of [
      { media: "movie", targetId: f.repo.movies.targets()[0]!.id },
      { media: "tv", targetId: f.tv(123) },
      { media: "audio", targetId: f.book("audio").id },
      { media: "ebook", targetId: f.book("ebook").id },
    ] as const) {
      expect(inventory.hasFiles(scope)).toBe(true);
      const [file] = inventory.files(scope, [8]);
      const before = inventory.contentRevision(scope);
      const moved = file!.relative_path + ".moved";
      f.db.query("UPDATE lifecycle_files SET path=? WHERE path=?").run(moved, file!.relative_path);
      const after = inventory.contentRevision(scope);
      expect(after).not.toBe(before);
      expect(inventory.files(scope, [8])).toEqual([{ ...file!, relative_path: moved }]);
      f.db.query("DELETE FROM lifecycle_version_files WHERE file_id IN (SELECT id FROM lifecycle_files WHERE path=?)").run(moved);
      expect(inventory.contentRevision(scope)).not.toBe(after);
      expect(inventory.hasFiles(scope)).toBe(false);
      expect(inventory.files(scope, [8])).toEqual([]);
    }
  } finally { await f.close(); }
});

for (const first of ["rss", "acquisition-search"] as const) {
  test(`the same offer from ${first}, another discovery path and a rescan has one owner`, async () => {
    const f = await fixture();
    try {
      f.movie();
      const scope = { media: "movie" as const, targetId: f.repo.movies.targets()[0]!.id };
      const now = new Date().toISOString(), feed = feedIdentity(source, scope.media);
      f.repo.releaseInbox.ensureFeed(feed, source.name, scope.media, now);
      const releaseIds = f.repo.releaseInbox.ingest(feed, [result(scope.media)], now);
      const job = f.repo.jobs.createJob({ type: "torrent_reuse_feed", payload: { releaseIds } });
      const primary = releaseOfferFromResult(result(scope.media, "primary"));
      const copy = releaseOfferFromResult({ ...result(scope.media), seeders: 12 });
      rememberSelectedCopies(forRememberSelectedCopies(f.repo), scope, 1, primary, [copy]);
      const selected = () => queueSelectedCrossSeeds(forQueueSelectedCrossSeeds(testStores(f.db)), scope, 1, primary.key);
      const rss = () => feedTask({ ...f.ctx, db: f.db }, job);
      if (first === "rss") await rss();
      else selected();
      const [receipt] = f.repo.crossSeed.receipts();
      if (!receipt?.jobId) throw Error("Expected historical job");
      // The opposite discovery path must recognize the same durable command.
      using reader = openDatabase(path.join(f.root, "app.sqlite"));
      expect(testStores(reader).crossSeed.receipt(receipt!.command.operationId)).toMatchObject({
        commandHash: receipt!.commandHash, offerKey: copy.key,
      });
      if (first === "rss") expect(selected()[0]?.jobId).toBe(receipt!.jobId);
      await rss();
      expect(selected()[0]?.jobId).toBe(receipt!.jobId);
      const id = randomUUID();
      await f.run(id, { sources: async () => [source], gateway: gateway(async () => ({ results: [], failures: [] })) });
      expect(crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id })).toMatchObject({ queued: 0, skipped: 1 });
      expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1);
      expect(f.repo.crossSeed.receipts().map(r => r.origin)).toEqual([first]);
      const actions = () => f.repo.releaseInbox.releaseFeedPage({ limit: 1 }).items[0]!.actions;
      expect(actions()).toMatchObject([{ purpose: "cross-seed", status: "candidate", targetId: scope.targetId }]);
      // A worker may have read the receipt before the feed linked the offer.
      f.repo.crossSeed.recordOutcome(receipt!, { kind: "skipped", at: now, reason: "No matching files" }, []);
      expect(actions()).toMatchObject([{ purpose: "cross-seed", status: "not-seeded", targetId: scope.targetId }]);
      const another = releaseOfferFromResult(result(scope.media, "another"));
      const saved = rememberSelectedCopies(forRememberSelectedCopies(f.repo), scope, 1, primary, [{ ...copy, seeders: 42 }, another]);
      expect(saved.copies.map(row => row.offer)).toEqual([copy, another]);
      expect(selected().map(row => row.jobId)).toEqual([receipt!.jobId, expect.any(Number)]);
      expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(2);
      expect(() => rememberSelectedCopies(forRememberSelectedCopies(f.repo), scope, 1, primary, [{ ...copy, provider: "wrong" }]))
        .toThrow("Copy identity changed");
    } finally { await f.close(); }
  });
}

test("backfill snapshots all formats, separates same-title TV identities, and exposes no credentials", async () => {
  const f = await fixture();
  try {
    f.book("audio"); f.book("ebook"); f.movie(); const first = f.tv(123), second = f.tv(124);
    const requests: string[] = [], id = randomUUID();
    await f.run(id, { sources: async () => [source], gateway: gateway(async (_, query, media, limit) => {
      requests.push(`${media}:${query}`); expect(limit).toBe(50); return { results: [result(media)], failures: [] };
    }) });
    const status = crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id });
    expect(status).toMatchObject({ status: "completed", total: 5, scanned: 5, queued: 5, errors: 0 });
    expect(requests.filter(request => request === "tv:Same Series S01E01")).toHaveLength(2);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(5);
    expect(f.repo.crossSeed.receipts().map(r => r.origin)).toEqual(Array(5).fill("backfill-search"));
    expect(new Set(f.repo.crossSeed.receipts().filter(r => r.command.scope.media === "tv").map(r => r.command.scope.targetId))).toEqual(new Set([first, second]));
    expect(JSON.stringify(status)).not.toContain("private-secret"); expect(JSON.stringify(status)).not.toContain("fixture.invalid");
  } finally { await f.close(); }
});

test("a backfill cannot queue an unsubstantiated book match rejected by RSS", async () => {
  const f = await fixture();
  try {
    const book = f.book("audio");
    const now = new Date().toISOString();
    f.repo.releaseInbox.ensureFeed("fixture", source.name, "audio", now);
    f.repo.releaseInbox.ingest("fixture", [result("audio")], now);
    f.ctx.bookFeedMatcher = async () => [{ bookId: book.id, media: "audio", releaseIndexes: [0], reason: " " }];
    await expect(f.run(randomUUID(), { sources: async () => [] })).rejects.toThrow("missing evidence");
    expect(f.repo.crossSeed.receipts()).toEqual([]);
  } finally { await f.close(); }
});

test("explicit backfill reconsiders terminal attempts but skips pending and currently registered seeds", async () => {
  const f = await fixture();
  try {
    const books = [0, 1, 2, 3].map(index => f.book("audio", `Work ${index}`));
    const now = new Date().toISOString(), feedId = feedIdentity(source, "audio");
    f.repo.releaseInbox.ensureFeed(feedId, source.name, "audio", now);
    const [releaseId] = f.repo.releaseInbox.ingest(feedId, [result("audio")], now);
    for (const [index, book] of books.entries()) {
      const receipt = historicalSeed(forQueueCrossSeed(f.repo), { operationId: randomUUID(), scope: { media: "audio", targetId: book.id }, releaseId: releaseId! });
      if (index === 1) continue;
      f.db.query("UPDATE operations SET status='done' WHERE id=(SELECT run_id FROM job_executions WHERE job_id=?)").run(receipt.jobId);
      receipt.outcome = { kind: index === 0 ? "skipped" : "seeding", reason: "Historical result", at: now };
      if (index === 2) {
        const clientId = `transmission:${randomUUID()}`, hash = "c".repeat(40);
        const torrent = f.repo.reuse.reserveReuseTorrent({ clientId, nativeId: hash }, { rootId: "books", relativePath: hash },
          "fixture", receipt.command.scope, receipt.command.operationId);
        receipt.outcome.torrentId = torrent.id;
      }
      f.repo.crossSeed.saveReceipt(receipt);
    }
    const requestId = randomUUID();
    await f.run(requestId, { sources: async () => [source], gateway: gateway(async () => ({ results: [], failures: [] })) });
    expect(crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId })).toMatchObject({ total: 4, queued: 2, skipped: 2 });
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(6);
    expect(f.repo.crossSeed.receipts().filter(r => r.origin === "backfill-history")).toHaveLength(2);
  } finally { await f.close(); }
});

test("entire library beyond 100 targets is included with paginated progress", async () => {
  const f = await fixture();
  try {
    for (let i = 0; i < 103; i++) f.book("audio", `Book ${i}`);
    f.repo.catalog.createBook({ title: "No completed files", author: "Fixture" });
    const id = randomUUID();
    await f.run(id, { sources: async () => [source], gateway: gateway(async () => ({ results: [], failures: [] })) });
    const first = crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id, limit: 100 });
    expect(first.total).toBe(103); expect(first.scanned).toBe(103); expect(first.targets).toHaveLength(100); expect(first.nextOffset).toBe(100);
    expect(crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id, offset: 100 }).targets).toHaveLength(3);
  } finally { await f.close(); }
});

test("retained pages survive holes and cursor state stays unchanged; missing sources are visible errors", async () => {
  const f = await fixture();
  try {
    f.book("audio"); const now = new Date().toISOString();
    const feed = f.repo.releaseInbox.ensureFeed("retained", source.name, "audio", now);
    const ids = f.repo.releaseInbox.ingest(feed.id, Array.from({ length: 31 }, (_, i) => result("audio", `retained-${i}`)), now);
    f.repo.releaseInbox.succeed(feed.id, "unchanged-head", null, now);
    f.db.query("DELETE FROM release_inbox WHERE id=?").run(ids[5]!);
    const before = f.repo.releaseInbox.feed(feed.id), id = randomUUID();
    await expect(f.run(id, { sources: async () => [], gateway: gateway(async () => { throw new Error("No source may be searched"); }) })).resolves.toBe("failed");
    const status = crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id });
    expect(status).toMatchObject({ total: 1, scanned: 1, queued: 30, errors: 1 });
    expect(status.targets[0]!.providers[0]).toMatchObject({ status: "error", provider: "No configured audio indexers" });
    expect(f.repo.releaseInbox.feed(feed.id)).toEqual(before);
  } finally { await f.close(); }
});

test("lost app progress checkpoint does not double-count or queue duplicate children", async () => {
  const f = await fixture();
  try {
    f.book("audio"); const id = randomUUID(); let calls = 0;
    const adapters = { sources: async () => [source], gateway: gateway(async () => { calls++; return { results: [result("audio")], failures: [] }; }) };
    f.db.exec(`CREATE TEMP TRIGGER lose_checkpoint BEFORE UPDATE ON operations
      WHEN NEW.stage = 'providers' AND json_extract(NEW.state_json, '$.round') = 2
      BEGIN SELECT RAISE(ABORT, 'Lost progress checkpoint'); END`);
    await expect(f.run(id, adapters)).rejects.toThrow("Lost progress checkpoint");
    f.db.exec("DROP TRIGGER lose_checkpoint");
    f.db.run("UPDATE operations SET due_ms=0 WHERE kind='torrent_reuse_backfill' AND status='ready'");
    await f.run(id, adapters);
    expect(crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id })).toMatchObject({ total: 1, scanned: 1, queued: 1, skipped: 0, errors: 0 });
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1); expect(calls).toBe(1);
  } finally { await f.close(); }
});

test("discovery outage in one format never blocks retained routing or healthy-format searches", async () => {
  const f = await fixture();
  try {
    f.book("audio"); f.book("ebook"); const now = new Date().toISOString();
    for (const media of ["audio", "ebook"] as const) {
      const feed = f.repo.releaseInbox.ensureFeed(`retained-${media}`, source.name, media, now);
      f.repo.releaseInbox.ingest(feed.id, [result(media, `retained-${media}`)], now);
    }
    const searched: string[] = [], id = randomUUID();
    await f.run(id, { sources: async media => {
      if (media === "audio") throw new IndexerError(indexerFailure("Audio discovery", 429, Date.now() + 60_000));
      return [source];
    }, gateway: gateway(async (_, _query, media) => { searched.push(media); return { results: [result(media, "new-ebook")], failures: [] }; }) });
    const status = crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id });
    expect(status).toMatchObject({ status: "waiting", total: 2, scanned: 1, queued: 3, errors: 0 });
    expect(status.targets.every(target => target.retainedDone)).toBe(true);
    expect(status.targets.find(target => target.scope.media === "audio")!.providers[0]!.status).toBe("waiting");
    expect(searched).toEqual(["ebook"]);
  } finally { await f.close(); }
});

test("start coalesces active clicks and scoped cancellation survives reload", async () => {
  const f = await fixture();
  try {
    const id = randomUUID(), first = startCrossSeedBackfill(forStartCrossSeedBackfill(f.repo), { requestId: id });
    expect(startCrossSeedBackfill(forStartCrossSeedBackfill(f.repo), { requestId: randomUUID() }).jobId).toBe(first.jobId);
    expect(latestCrossSeedBackfill(forCrossSeedBackfillStatus(f.repo)).backfill?.requestId).toBe(id);
    expect(cancelCrossSeedBackfill(forCancelCrossSeedBackfill(f.repo), id).status).toBe("cancelled");
    expect(latestCrossSeedBackfill(forCrossSeedBackfillStatus(f.repo)).backfill?.status).toBe("cancelled");
    f.repo.jobs.retryJob(first.jobId);
    expect(latestCrossSeedBackfill(forCrossSeedBackfillStatus(f.repo)).backfill?.status).toBe("queued");
    expect(f.repo.jobs.listJobsByType("torrent_reuse_backfill")).toHaveLength(1);
  } finally { await f.close(); }
});

test("retry keeps the original scope snapshot and refreshes failed searches in the next provider round", async () => {
  const f = await fixture();
  try {
    const original = f.book("audio"), id = randomUUID(); let fixed = false, calls = 0;
    const adapters: CrossSeedBackfillAdapters = { sources: async () => [source], gateway: gateway(async () => {
      calls++;
      return fixed ? { results: [result("audio")], failures: [] } : { results: [], failures: [indexerFailure(source.name, 401, null)] };
    }) };
    await expect(f.run(id, adapters)).resolves.toBe("failed");
    f.book("audio", "Added after snapshot");
    const { jobId } = crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id });
    const runId = f.repo.jobs.getJobExecution(jobId)!.run_id;
    f.repo.jobs.retryJob(jobId); fixed = true;
    expect(f.repo.jobs.getJobExecution(jobId)!.run_id).toBe(runId);
    expect(JSON.parse(f.repo.operations.get(runId)!.state_json!)).toMatchObject({ round: 2 });
    await f.run(id, adapters);
    const status = crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id });
    expect(status).toMatchObject({ total: 1, scanned: 1, queued: 1, errors: 0, status: "completed" });
    expect(status.targets.map(target => target.scope.targetId)).toEqual([original.id]); expect(calls).toBe(2);
  } finally { await f.close(); }
});

test("backfill RPCs require admin and never accept client-authored download URLs", async () => {
  const f = await fixture();
  try {
    f.repo.identity.createSession(f.user.id, hashSessionToken("admin"), null, "browser");
    const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader", isAdmin: false });
    f.repo.identity.createSession(reader.id, hashSessionToken("reader"), null, "browser");
    const handler = createPodibleFetchHandler(f.repo.db, Date.now());
    const rpc = async (method: string, token: string, params: unknown = {}) => {
      const response = await handler(new Request("http://localhost/rpc", { method: "POST", headers: { cookie: `podible_session=${token}`, "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }) }));
      return await response.json() as { error?: { code: number }; result?: unknown };
    };
    for (const method of ["startBackfill", "backfillStatus", "backfillLatest", "cancelBackfill"]) {
      expect((await rpc(`crossSeed.${method}`, "missing")).error?.code).toBe(-32001);
      expect((await rpc(`crossSeed.${method}`, "reader")).error?.code).toBe(-32003);
    }
    expect((await rpc("crossSeed.startBackfill", "admin", { requestId: randomUUID(), url: "https://arbitrary.invalid/torrent" })).error).toBeTruthy();
    expect((await rpc("crossSeed.backfillLatest", "admin")).result).toEqual({ backfill: null });
  } finally { await f.close(); }
});

test("SQLite restart preserves provider cooldown progress, isolates failures and retries only failed searches", async () => {
  const f = await fixture(); let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  try {
    f.book("audio"); const id = randomUUID(), request = startCrossSeedBackfill(forStartCrossSeedBackfill(f.repo), { requestId: id });
    let cooled = false, fixed = false, healthyCalls = 0, brokenCalls = 0;
    const broken = { ...source, name: "Broken tracker", baseUrl: "https://fixture.invalid/2/api" };
    const adapters: CrossSeedBackfillAdapters = { sources: async () => [source, broken], gateway: gateway(async sources => {
      if (sources[0]!.name === source.name) {
        healthyCalls++;
        if (!cooled) { cooled = true; return { results: [], failures: [indexerFailure(source.name, 429, Date.now() + 300)] }; }
        return { results: [result("audio")], failures: [] };
      }
      brokenCalls++;
      return fixed ? { results: [], failures: [] } : { results: [], failures: [indexerFailure(broken.name, 401, null)] };
    }) };
    const start = () => testWorker({ ...f.ctx, crossSeedAdapters: {
      client() { throw Error("Backfill fixture has no torrent daemon"); },
      async fetchMetainfo() { throw Error("Backfill fixture has no torrent tracker"); },
    } }, { backfill: adapters });
    const until = async (check: () => boolean | Promise<boolean>) => {
      const deadline = Date.now() + 8000;
      while (!await check()) {
        if (Date.now() > deadline) {
          const link = f.repo.jobs.getJobExecution(request.jobId), execution = link ? f.repo.operations.get(link.run_id) : null;
          throw new Error("Backfill runtime timed out: " + JSON.stringify({ job: f.repo.jobs.getJob(request.jobId), progress: crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id }),
            stage: execution?.stage }));
        }
        await runtime!.reconcile(); await Bun.sleep(10);
      }
    };
    runtime = await start(); await runtime.reconcile();
    await until(async () => {
      const link = f.repo.jobs.getJobExecution(request.jobId);
      return crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id }).status === "waiting" && !!link &&
        (f.repo.operations.get(link.run_id))?.status === "waiting";
    });
    const link = f.repo.jobs.getJobExecution(request.jobId)!;
    expect(brokenCalls).toBe(1);
    await runtime.stop(); runtime = await start(); await runtime.reconcile();
    await until(() => f.repo.jobs.getJobStatus(request.jobId) === "failed");
    expect(f.repo.jobs.getJobExecution(request.jobId)?.run_id).toBe(link.run_id);
    expect(crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id })).toMatchObject({ queued: 1, errors: 1, status: "failed" });
    const healthyBeforeRetry = healthyCalls;
    fixed = true; f.repo.jobs.retryJob(request.jobId);
    expect(latestCrossSeedBackfill(forCrossSeedBackfillStatus(f.repo)).backfill?.status).toBe("queued");
    await runtime.reconcile(); await until(() => f.repo.jobs.getJobStatus(request.jobId) === "succeeded");
    expect(crossSeedBackfillStatus(forCrossSeedBackfillStatus(f.repo), { requestId: id })).toMatchObject({ total: 1, scanned: 1, queued: 1, errors: 0, status: "completed" });
    expect(healthyCalls).toBe(healthyBeforeRetry); expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1);
  } finally { await runtime?.stop(); await f.close(); }
}, 15_000);

test.each(["success", "cancel", "cooldown", "lost lease"])("native provider handoff: %s", async scenario => {
  const f = await fixture();
  try {
    f.book("audio"); f.book("ebook");
    const requestId = randomUUID(), sources = async () => [source];
    const { jobId } = startCrossSeedBackfill(forStartCrossSeedBackfill(f.repo), { requestId });
    const tick = operationDispatcher(f.ctx, { backfill: {
      sources, gateway: gateway(async (_, query, media) =>
        media === "audio" ? { results: [], failures: [indexerFailure("offline",429,Date.now()-1)] }
          : { results: [result(media)], failures: [] }) } });
    expect(await tick()).toBe(true);
    expect(await tick()).toBe(true);
    expect(f.repo.settings.getJsonState(key(requestId))).toMatchObject({ requestId, jobId, status: "waiting", scanned: 1, total: 2 });
    const progress = [0,1].map(i => f.repo.settings.getJsonState<{providers:{status:string}[]}>(targetKey(requestId,i)));
    expect(progress.flatMap(p => p!.providers.map(r => r.status)).sort()).toEqual(["completed","waiting"]);
    const id = f.repo.jobs.getJobExecution(jobId)!.run_id, ops = f.repo.operations;
    const claim = () => ops.claim("torrent_reuse_backfill", { id, concurrency: 1, leaseMs: 30_000 })!;
    const calls: string[] = [];
    const deadline = Date.now() + 60_000;
    const work = discoveryTick(f.ctx, jobId, { backfill: { sources, gateway: gateway(async (_, query, media) => {
      calls.push(media);
      if (scenario === "cancel") cancelCrossSeedBackfill(forCancelCrossSeedBackfill(f.repo), requestId);
      if (scenario === "lost lease") ops.cancel(id);
      if (scenario === "cooldown") return { results: [], failures: [indexerFailure("offline", 429, deadline)] };
      return { results: [result(media, "new")], failures: [] };
    }) } });
    if (scenario === "cancel" || scenario === "lost lease") await expect(work).rejects.toThrow("ownership");
    else await work;
    expect(calls).toEqual(["audio"]);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(scenario === "success" ? 2 : 1);
    if (scenario === "success") {
      expect(ops.get(id)?.status).toBe("done");
      expect(f.repo.settings.getJsonState(key(requestId))).toMatchObject({ status: "completed", scanned: 2, queued: 2 });
    }
    if (scenario === "cooldown") {
      expect(ops.get(id)).toMatchObject({ status: "waiting", due_ms: deadline });
      expect(JSON.parse(ops.get(id)!.state_json!)).toEqual({ v: 1, round: 3 });
      expect(claim()).toBeNull();
    }
  } finally { await f.close(); }
});
