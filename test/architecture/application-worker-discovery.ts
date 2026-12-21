import { forCrossSeedBackfillStatus, forStartCrossSeedBackfill } from "../fixtures/inputs";
import { expect } from "bun:test";
import { randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { crossSeedBackfillStatus, startCrossSeedBackfill } from "../../src/media/cross-seed-backfill";
import { RecentWorkMatches } from "../../src/media/feed-identity";
import type { IndexerMedia } from "../../src/media/indexer-gateway";
import { feedIdentity, feedReleaseKey } from "../../src/media/release-inbox";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { LostLease } from "../../src/runtime/lease";
import { advanceBackfill } from "../../src/worker/backfill-operation";
import { matchBookFeed } from "../../src/worker/book-feeds";
import { discoverCrossSeeds, matchMovieFeed, matchTvFeed } from "../../src/worker/feed-matching";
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
const decisions = methods("read", "write");
const routing = { decisions, ...methods("considered", "consider", "commit", "retry", "match") };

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

function videoInput({ repo }: Fixture, jobId: number, id: number, media: "tv" | "movie", title: string) {
  const { feed_id, release_key, content_key, first_seen_at } = repo.releaseInbox.entries([id])[0]!;
  return {
    jobId,
    entries: [{ ...listing(id, media, title), feed_id, release_key, content_key, first_seen_at }],
    offers: [{ inboxId: id, key: releaseOfferFromResult(release(media, title)).key,
      title, provider: tracker.name, sizeBytes: 8, seeders: 3, attributes: { attr } }],
  };
}

function viewer({ repo }: Fixture) {
  return repo.identity.upsertUser({ provider: "local", providerUserId: "viewer", username: "viewer" }).id;
}

async function indexerAndMovie(sweep: Sweep) {
  using f = fixture();
  const { repo, host, settings } = f;
  const userId = viewer(f);
  const { movieId, requestId, targetId } = repo.movies.request(userId, fixtureMovie, settings.movies.qualityPolicy);
  const title = fixtureMovie.title;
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
    grants: { inventories: [fn], catalogs: [] },
    inspect(d, check) {
      const read = d.inventories[0]!;
      const inventory = read();
      checkInventory = async () => check(await inventory, { feeds: [fn], failure: null }, "indexer inventory");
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
  const { policy_key, policy_json, created_at } = f.db.query<{
    policy_key: string; policy_json: string; created_at: string;
  }, [number]>("SELECT policy_key, policy_json, created_at FROM movie_target_keys WHERE id=?").get(targetId)!;
  const createdAt = repo.movies.requestById(requestId)!.created_at;
  const target = { id: targetId, movie_id: movieId, policy_key, policy_json, created_at, active_version_id: null, revision: 0 };
  const input = videoInput(f, job.id, id, "movie", title);
  const calls: unknown[] = [];
  host.movieFeedMatcher = async request => {
    calls.push(request);
    return [{ targetId, releaseIndexes: [0], reason: "Same film" }];
  };
  await sweep.run(f, {
    kind: "movie_feed_match", id: job.id, operation: matchMovieFeed, input,
    grants: { ...routing, share: fn, queue: fn, films: methods("targets", "target", "movie", "demand", "repairSource", "busy") },
    inspect({ films, decisions }, check) {
      check(Reflect.apply(films.targets, {}, []), [target], "movie inventory");
      check(films.movie(movieId), fixtureMovie, "movie details");
      check(films.demand(target), { item: { media: "movie", id: targetId }, evicted: false,
        claims: [{ requestId, userId, createdAt, source: "direct" }] }, "movie demand");
      check(decisions.read("unknown"), undefined, "fresh movie decision");
    },
  });
  expect(calls).toEqual([{ targets: [{ targetId, movie: fixtureMovie }], offers: input.offers }]);
  const acquisition = repo.movies.currentAcquisition(targetId)!;
  expect(repo.jobs.getJob(acquisition.job_id!)!.type).toBe("movie_acquire");
  expect(JSON.parse(acquisition.decision_json!).feedOffers[0].inboxId).toBe(id);
  expect(repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
}

async function television(sweep: Sweep) {
  using f = fixture();
  const { repo, host, settings } = f;
  const entry = catalog();
  entry.episodes = entry.episodes.slice(0, 1);
  const episode = entry.episodes[0]!;
  const userId = viewer(f);
  const { requestId, targetId, entryId, episodeIds } = repo.tv.request(userId, entry, settings.movies.qualityPolicy, [episode.key]);
  const createdAt = repo.tv.requestById(requestId)!.created_at;
  const ref = (provider: string, id: string) => ({ provider, id, instance: null, source: entry.source });
  const title = entry.title + " S02E01";
  const id = ingest(f, "tv", title);
  const job = repo.jobs.createJob({ type: "tv_feed_match", payload: { releaseIds: [id], shareIdentity: 1 } });
  const matches: unknown[] = [];
  host.tvFeedMatcher = async ({ targets, offers }) => {
    matches.push([targets.map(t => t.episodes.map(ep => ep.id)), offers.map(o => o.title)]);
    return [{ targetId, releaseIndexes: [0], reason: "Requested pilot", reuseOnly: false }];
  };
  await sweep.run(f, {
    kind: "tv_feed_match", id: job.id, operation: matchTvFeed, input: videoInput(f, job.id, id, "tv", title),
    grants: { ...routing, queue: fn, share: fn, joint: fn,
      series: methods("feedInventory", "entry", "promotionEnabled", "season", "active", "joined") },
    inspect({ series }, check) {
      check(series.entry(entryId), {
        ...entry, id: entryId, posterUrl: null, backdropUrl: undefined, refs: [ref("anidb", "11826"), ref("tvdb", "307375")],
        episodes: [{ ...episode, id: episodeIds[0], refs: [ref("tvdb", "201")],
          identity: { source: entry.source, stability: "provider" },
          numbering: episode.numbering.map(row => ({ ...row, entryId })) }],
      }, "TV entry");
      const inventory = series.feedInventory(false, targetId);
      expect([...inventory.keys()]).toEqual([targetId]);
      const seriesTarget = inventory.get(targetId)!;
      check(seriesTarget.demand, [{ requestId, episodeIds, userId, createdAt, source: "direct" }], "episode demand");
      expect(series.joined(targetId, requestId, episodeIds)).toBe(false);
    },
  });
  expect(matches).toEqual([[[episodeIds], [title]]]);
  const acquisition = repo.tv.acquisitions(targetId)[0]!;
  expect(repo.jobs.getJob(acquisition.job_id!)!.type).toBe("tv_acquire");
  expect(JSON.parse(acquisition.decision_json!)).toMatchObject({
    feedEvidence: { sourceJobId: job.id, targetId, requestId, requestedEpisodeIds: episodeIds },
    feedOffers: [{ inboxId: id }],
  });
  expect(repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
}

async function bookMatch(sweep: Sweep) {
  using f = fixture();
  const { repo, host } = f;
  const { id: bookId } = repo.catalog.createBook(novel);
  const book = { ...novel, id: bookId, addedAt: repo.catalog.getBook(bookId)!.addedAt,
    language: null, identifiers: {}, audioStatus: "wanted", ebookStatus: "wanted" };
  const id = ingest(f, "audio", novel.title);
  const job = repo.jobs.createJob({ type: "book_feed_match", payload: { releaseIds: [id] } });
  host.bookFeedMatcher = async ({ releases }) => {
    expect(releases).toEqual([listing(id, "audio", novel.title).result]);
    return [{ bookId, media: "audio", releaseIndexes: [0], reason: "Matching recording" }];
  };
  let stale!: () => void;
  await sweep.run(f, {
    kind: "book_feed_match", id: job.id, operation: matchBookFeed, input: [listing(id, "audio", novel.title)],
    grants: { ...routing, busy: fn, acquire: fn, review: methods("books", "book", "demand", "facts") },
    inspect({ review, consider }, check, hostile) {
      check(review.books(), [book], "book inventory");
      const row = review.book(bookId)!;
      check(row, book, "book details");
      check(review.demand(row, "audio"), { item: { media: "audio", id: bookId }, purpose: "initial" }, "recording demand");
      check(review.facts(row, "audio"), { ...novel, media: "audio", language: null, identifiers: {},
        editionPreference: f.settings.agents.editionPreference, releases: [], manifestations: [] }, "edition facts");
      if (hostile) expect(() => consider(id, "movie", bookId, "wrong", job.id, "wrong")).toThrow("Foreign feed consideration");
      stale = () => consider(id, "book:audio", bookId, "late", job.id, "late");
    },
  });
  expect(stale).toThrow(LostLease);
  const acquisition = repo.jobs.latestJobByType("acquire")!;
  expect(acquisition.book_id).toBe(bookId);
  expect(JSON.parse(acquisition.payload_json!)).toMatchObject({ media: ["audio"], feedCandidateIds: [id] });
  expect(repo.releaseInbox.consideredEntries("book:audio", bookId).map(row => row.id)).toEqual([id]);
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

async function reuse(sweep: Sweep) {
  using f = fixture();
  const { repo, host } = f;
  const scope = retainedBook(f);
  const id = ingest(f, "ebook", novel.title);
  const job = repo.jobs.createJob({ type: "torrent_reuse_feed", payload: { releaseIds: [id] } });
  host.recentWorkMatches = new RecentWorkMatches();
  host.bookFeedMatcher = async () => [{ bookId: scope.targetId, media: scope.media, releaseIndexes: [0], reason: "Owned edition" }];
  await sweep.run(f, {
    kind: "torrent_reuse_feed", id: job.id, operation: discoverCrossSeeds,
    grants: { decisions, ...methods("identify", "books", "matchBooks", "queue", "retry") },
    input: { entries: [listing(id, "ebook", novel.title)], identity: undefined },
    inspect(d, check) {
      if (!("books" in d)) throw Error("Missing retained book lookup");
      check(d.books(), [{ ...novel, bookId: scope.targetId, media: scope.media, language: null }], "retained work");
    },
  });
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

export async function discoveryJobs(sweep: ReturnType<typeof workerSweep>) {
  await indexerAndMovie(sweep);
  await television(sweep);
  await bookMatch(sweep);
  await reuse(sweep);
  await backfill(sweep);
}
