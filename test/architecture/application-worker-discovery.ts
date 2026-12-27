import { forCrossSeedBackfillStatus, forStartCrossSeedBackfill } from "../fixtures/inputs";
import { expect } from "bun:test";
import { randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { crossSeedBackfillStatus, startCrossSeedBackfill } from "../../src/media/cross-seed-backfill";
import { RecentWorkMatches } from "../../src/media/feed-identity";
import type { IndexerMedia } from "../../src/media/indexer-gateway";
import { feedIdentity, feedReleaseKey } from "../../src/media/release-inbox";
import { tickJob } from "../fixtures/native-worker";
import { LostLease } from "../../src/runtime/lease";
import { advanceBackfill } from "../../src/worker/backfill-operation";
import { deliverFeed } from "../../src/worker/bindings/discovery";
import { syncIndexerFeeds } from "../../src/worker/indexer-feeds";
import { model } from "../fixtures/model";
import { fixtureMovie } from "../fixtures/movie-services";
import { catalog } from "../fixtures/tv-services";
import { fixture, fn, methods, secret, type workerSweep } from "./application-worker-probe";

type Fixture = ReturnType<typeof fixture>;
type Sweep = ReturnType<typeof workerSweep>;
const tracker = { name: "Private tracker", baseUrl: "https://tracker.invalid/api", apiKey: secret };
const novel = { title: "Tide", author: "Aster" };
const attr = [{ name: "category", value: "fixture" }];
function release<M extends IndexerMedia>(mediaType: M, title: string) {
  return {
    title, mediaType, provider: tracker.name, seeders: 3, leechers: 1, sizeBytes: 8, infoHash: null,
    guid: title, url: "https://tracker.invalid/download?key=" + secret, raw: { attr, passkey: secret },
  };
}

// Describe only routing evidence. The inbox retains the credential-bearing
// source for the eventual downloader; it must not reach either matcher.
function listing<M extends IndexerMedia>(id: number, mediaType: M, title: string) {
  return { id, result: { title, mediaType, provider: tracker.name, sizeBytes: 8, seeders: 3, infoHash: null, raw: { attr } } };
}

function ingest({ repo }: Fixture, media: IndexerMedia, title: string) {
  const now = new Date().toISOString();
  const feed = repo.releaseInbox.ensureFeed("fixture:" + media, tracker.name, media, now);
  return repo.releaseInbox.ingest(feed.id, [release(media, title)], now)[0]!;
}

function viewer({ repo }: Fixture) {
  return repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer" }).id;
}

async function indexerAndMovie(sweep: Sweep) {
  using f = fixture();
  const { repo, host, settings } = f;
  const userId = viewer(f);
  const { targetId } = repo.movies.request(userId, fixtureMovie, settings.movies.qualityPolicy);
  const title = fixtureMovie.title + " 2024 1080p";
  const pages: unknown[] = [];
  host.indexerFeedSources = async () => [tracker];
  host.indexerFeedGateway = {
    async page(source, media, offset = 0, limit) {
      pages.push([source.apiKey, media, offset, limit]);
      return { results: [release(media, title)], offset, count: 1, total: 1 };
    },
  };
  let expired!: () => Promise<unknown>;
  let checkInventory!: () => Promise<void>;
  await sweep.run(f, {
    kind: "indexer_feed_sync", id: repo.jobs.createJob({ type: "indexer_feed_sync" }).id, operation: syncIndexerFeeds,
    grants: { inventories: [fn], live: true },
    inspect(d, check) {
      const read = d.inventories[0]!;
      const inventory = read();
      checkInventory = async () => check(await inventory, { feeds: [{ endpoint: "https://tracker.invalid", open: fn }], failure: null }, "indexer inventory");
      expired = read;
    },
  });
  await checkInventory();
  await expect(expired()).rejects.toThrow(LostLease);
  expect(pages).toEqual([[secret, "movie", 0, 100]]);
  const feed = repo.releaseInbox.feed(feedIdentity(tracker, "movie"))!;
  expect(feed.head_key).toBe(feedReleaseKey(release("movie", title)));
  const job = repo.jobs.latestJobByType("movie_feed_match")!;
  const { releaseIds: [id] }: { releaseIds: [number] } = JSON.parse(job.payload_json!);
  expect(repo.releaseInbox.entries([id])[0]!.result.url).toContain(secret);
  await checkDelivery(sweep, f, "movie_feed_match", job.id, id, "movie");
  expect(repo.movies.currentAcquisition(targetId)).toBeTruthy();
}

async function checkDelivery(sweep: Sweep, f: Fixture, kind: "movie_feed_match" | "tv_feed_match" | "book_feed_match",
  id: number, release: number, format: string) {
  let expired!: () => boolean;
  await sweep.run(f, {
    kind, id, operation: deliverFeed, input: "match", grants: { deliver: fn },
    inspect(d) { expired = d.deliver; },
  });
  expect(expired).toThrow(LostLease);
  const rows = f.db.query(`
    SELECT i.format, d.release_id, f.state, f.event, f.decision FROM lifecycle_engine_deliveries d
    JOIN lifecycle_engine_events f ON f.event_id=d.event_id AND f.source_job_id=d.source_job_id
    JOIN json_each(f.decision,'$.changes') c ON c.value->>'$.kind'='assign' AND f.acquisition_id IS NULL
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=d.acquisition_id AND m.item_id=c.value->>'$.item'
    JOIN lifecycle_items i ON i.id=m.item_id WHERE d.source_job_id=?`).values(id);
  expect(rows).toHaveLength(1);
  expect(rows[0]!.slice(0, 2)).toEqual([format, release]);
  expect(JSON.stringify(rows)).not.toContain(secret);
  expect(JSON.parse(String(rows[0]![4])).changes.filter((c: {kind: string}) => c.kind==="assign")).toEqual([
    { kind: "assign", item: expect.any(String), reason: "initial", key: expect.any(Object) },
  ]);
}

async function television(sweep: Sweep) {
  using f = fixture();
  const { repo, settings } = f;
  const entry = catalog();
  entry.episodes = entry.episodes.slice(0, 1);
  const { targetId } = repo.tv.request(viewer(f), entry, settings.movies.qualityPolicy, [entry.episodes[0]!.key]);
  const id = ingest(f, "tv", entry.title + " S02E01 1080p");
  const job = repo.jobs.createJob({ type: "tv_feed_match", payload: { releaseIds: [id] } });
  await checkDelivery(sweep, f, "tv_feed_match", job.id, id, "tv");
  expect(repo.tv.acquisitions(targetId)).toHaveLength(1);
}

async function bookMatch(sweep: Sweep) {
  using f = fixture();
  const { repo } = f;
  const { id: bookId } = repo.catalog.createBook(novel);
  repo.catalog.recordRequest(bookId, viewer(f));
  const id = ingest(f, "audio", novel.title + " Aster English M4B");
  const job = repo.jobs.createJob({ type: "book_feed_match", payload: { releaseIds: [id] } });
  await checkDelivery(sweep, f, "book_feed_match", job.id, id, "audio");
  expect(f.db.query("SELECT item_id FROM lifecycle_acquisition_items").values()).toEqual([["audio:" + bookId]]);
}

function retainedBook({ repo, root }: Fixture) {
  const { id } = repo.catalog.createBook(novel);
  const manifestation = repo.assets.addManifestation({ bookId: id, kind: "ebook" });
  const path = join(root, "tide.epub");
  writeFileSync(path, "retained");
  repo.assets.addAsset({ bookId: id, manifestationId: manifestation.id, kind: "single",
    mime: "application/epub+zip", totalSize: 8, files: [{ path, size: 8, start: 0, end: 8, durationMs: 0 }] });
  return { media: "ebook" as const, targetId: id };
}

async function reuse() {
  using f = fixture();
  const { repo, host } = f;
  const scope = retainedBook(f);
  const id = ingest(f, "ebook", novel.title);
  const job = repo.jobs.createJob({ type: "torrent_reuse_feed", payload: { releaseIds: [id] } });
  host.recentWorkMatches = new RecentWorkMatches();
  host.bookFeedMatcher = async () => [{ bookId: scope.targetId, media: scope.media, releaseIndexes: [0], reason: "Owned edition" }];
  // The old callback is gone. Keep the required user-visible result on
  // the real dispatcher. The pending reuse route must still fail this check.
  await tickJob(host, job.id);
  expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  const seed = repo.jobs.latestJobByType("torrent_reuse")!;
  expect(repo.crossSeed.receipts()).toMatchObject([{ jobId: seed.id, origin: "rss", command: { scope, releaseId: id } }]);
  expect(repo.jobs.listJobsByType("acquire")).toHaveLength(0);
}

async function backfill(sweep: Sweep) {
  using f = fixture();
  const { repo, host } = f;
  const scope = retainedBook(f);
  const old = ingest(f, "ebook", "Unrelated");
  const target = { scope, title: novel.title, query: "Tide Aster" };
  const planner = model([{ primaryQuery: "Aster Tide", alternateQuery: null }]);
  host.modelProvider = planner.provider;
  const searched: unknown[] = [];
  host.backfill = {
    sources: async () => [tracker],
    gateway: { async search(sources, query, media, options) {
      searched.push([sources, query, media, options?.limit]);
      return { results: [release(media, novel.title)], failures: [] };
    } },
  };
  const reviewed: string[] = [];
  host.bookFeedMatcher = async ({ releases }) => {
    reviewed.push(releases[0]!.title);
    return releases[0]!.title === novel.title
      ? [{ bookId: scope.targetId, media: scope.media, releaseIndexes: [0], reason: "Same edition" }] : [];
  };
  const requestId = randomUUID();
  const { jobId: id } = startCrossSeedBackfill(forStartCrossSeedBackfill(repo), { requestId });
  const common = {
    ...methods("eligible", "receipt", "progress", "update", "record"),
    matching: methods("book", "movie", "series", "matchBooks", "matchMovies", "matchSeries"),
  };
  await sweep.run(f, {
    kind: "torrent_reuse_backfill", id, operation: advanceBackfill, status: "ready", stage: "providers",
    grants: { ...common, inventory: fn, retained: fn },
    inspect(d, check) {
      if (!("retained" in d)) throw Error("Missing retained history");
      check(d.matching.book(scope.targetId), { ...novel, language: null }, "backfill work");
      check(d.retained("ebook", 0, old), [listing(old, "ebook", "Unrelated")], "backfill history");
      expect(d.eligible(scope)).toBe(true);
    },
  });
  expect(reviewed).toEqual(["Unrelated"]);
  expect(searched).toEqual([]);
  await sweep.run(f, {
    kind: "torrent_reuse_backfill", id, operation: advanceBackfill,
    grants: { ...common, ...methods("sources", "rememberSources", "discover", "lookup", "finishRound") },
    input: { generation: 0, round: 1, inventory: { targets: [target], throughId: old } },
    inspect(d, check) {
      if (!("lookup" in d)) throw Error("Missing provider lookup");
      check(d.progress(0), { scope, title: novel.title, retainedDone: true, retainedSkipped: 1, retainedQueued: 0,
        providers: [{ key: "discovery:ebook", provider: "Indexer discovery", status: "pending",
          queued: 0, skipped: 0, error: null, retryAt: null }] }, "backfill progress");
      const lookup = d.lookup(target, { key: feedIdentity(tracker, "ebook"), provider: tracker.name });
      check(lookup, methods("cached", "failed", "search"), "provider search");
      check(lookup.cached(), null, "empty search cache");
    },
  });
  expect(planner.calls).toHaveLength(1);
  expect(searched).toEqual([[[tracker], "Aster Tide", "ebook", 50]]);
  expect(reviewed).toEqual(["Unrelated", novel.title]);
  expect(crossSeedBackfillStatus(forCrossSeedBackfillStatus(repo), { requestId })).toMatchObject({
    status: "completed", scanned: 1, queued: 1, skipped: 1, errors: 0,
  });
  expect(repo.crossSeed.receipts()).toMatchObject([{ origin: "backfill-search", command: { scope } }]);
  expect(repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1);
}

export async function deliveryJobs(sweep: Sweep) {
  await indexerAndMovie(sweep);
  await television(sweep);
  await bookMatch(sweep);
}

export async function discoveryJobs(sweep: Sweep) {
  await deliveryJobs(sweep);
  await reuse();
  await backfill(sweep);
}
