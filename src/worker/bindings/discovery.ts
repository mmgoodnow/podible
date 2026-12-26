import type { Database } from "bun:sqlite";
import { settings } from "../../runtime/persistence/accounts";
import { interested, routeFeed, wantedFormats } from "../../runtime/persistence/engine-feed";
import { registrationFor } from "../lifecycle/readers";
import { listing as lifecycleListing } from "../../media/lifecycle-listings";
import { catalog } from "../../runtime/persistence/books";
import { retention, selections } from "../../runtime/persistence/lifecycle";
import { crossSeed, releaseInbox } from "../../runtime/persistence/transfers";
import { movies, tv } from "../../runtime/persistence/video";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import { bookFormats, formatJobs, libraryFormats, type LibraryFormat } from "@podible/application/formats";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import type { JobStore } from "../../db/job-store";
import { createBookFeedMatcher, type BookFeedMatcher } from "../../library/feed-matcher";
import { createMovieFeedMatcher, type MovieFeedMatcher } from "../../movies/agents";
import type { TvFeedMatcher } from "../../tv/feed";
import { createTvFeedMatcher } from "../../tv/feed-agent";
import type { FamilyRegistration } from "../../media/formats";
import { enqueueReleaseMatches } from "../../media/enqueue-release-matches";
import { endpointIdentity, sourceInventory } from "../../media/indexer-discovery";
import { indexerGateway, type IndexerGateway, type SearchResult } from "../../media/indexer-gateway";
import type { DiscoveredIndexer } from "../../media/prowlarr";
import { feedIdentity, feedReleaseKey, type FeedMedia, type ReleaseInboxRepo } from "../../media/release-inbox";
import { feedBatch, identityReceipt, type RecentWorkMatches } from "../../media/feed-identity";
import { releaseOfferFromResult } from "../../media/release-offer";
import type { Listing } from "../../media/feed-routing";
import { itemFeed, workBatch } from "../../media/reuse-items";
import { canReuse } from "../../media/reuse-policy";
import { queueMatchedReuse } from "../../media/seed-queue";
import type { CrossSeedBackfillAdapters } from "../../media/cross-seed-backfill";
import { movieQueryEvidence, movieSearchIds, planIndexerQuery, tvSearchEvidence } from "../../media/indexer-query-plan";
import { recordIndexerTraffic } from "../../media/indexer-traffic";
import { key, providerCursor, type Snapshot, type Target } from "../../media/backfill-progress";
import { backfillLedger } from "../../media/backfill-ledger";
import { advanceBackfill, type Discovery, type Search } from "../backfill-operation";
import { syncIndexerFeeds, type FeedInventory, type Poll } from "../indexer-feeds";
import { bind, methods, provider } from "../binding";
import type { BaseTurn, JobResult, Turn } from "../turn";

function reuseCommands(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  return {
    ...methods(jobs, "getJobStatus", "createJob"),
    ...methods(settings(db, guard), "getJsonState", "setJsonState"),
    catalog: methods(catalog(db, jobs), "listAllBooks", "getBookRow"),
    movies: methods(movies(db, guard), "targets", "target", "movie"),
    tv: methods(tv(db, guard), "targets", "target", "entry", "activeEpisodes"),
    retention: methods(retention(db, guard), "get"),
    releaseInbox: methods(releaseInbox(db, guard), "ensureFeed", "entries", "retainedHighWater",
      "retainedPage", "retainSearchResults"),
    selections: methods(selections(db, guard), "copy"),
    crossSeed: methods(crossSeed(db, guard), "hasFiles", "contentRevision", "attemptsForOffer",
      "optimisticRegistration", "hasRegistration", "saveReceipt", "receipt"),
  };
}
type ReuseCommands = ReturnType<typeof reuseCommands>;

export type DiscoveryProviders = {
  getSettings(): AppSettings;
  modelProvider?: ModelProvider;
  recentWorkMatches?: RecentWorkMatches;
  bookFeedMatcher?: BookFeedMatcher;
  movieFeedMatcher?: MovieFeedMatcher;
  tvFeedMatcher?: TvFeedMatcher;
  indexerFeedMediaSources?(media: LibraryFormat): Promise<DiscoveredIndexer[]>;
  indexerFeedSources?(): Promise<DiscoveredIndexer[]>;
  indexerFeedGateway?: Pick<IndexerGateway, "page">;
  backfill?: CrossSeedBackfillAdapters;
};
type Providers = DiscoveryProviders;

const digest = (value: string) => createHash("sha256").update(value).digest("hex");

type SyncTurn = Turn<"indexer_feed_sync">;
type Page<T> = (offset: number, limit: number) => Promise<{results: T[]; count: number; total: number | null}>;

function pollScope(db: Database, jobs: JobStore, providers: Providers, turn: SyncTurn) {
  const guard = jobs.writeFence(db);
  const inbox = releaseInbox(db, guard);
  const current = () => {
    const { prowlarr, torznab } = providers.getSettings();
    return digest(JSON.stringify([prowlarr, torznab]));
  };
  const configuration = current();
  function active() {
    turn.active();
    if (configuration !== current()) throw new Error("Indexer configuration changed; start a new feed sync");
  }
  const inventory = {
    catalog: { hasBooks: () => catalog(db, jobs).hasBooks() },
    movies: { hasTargets: () => movies(db, guard).hasTargets() },
    tv: { hasTargets: () => tv(db, guard).hasTargets() },
  };

  // A successful source page can wake a listener before the next page returns.
  // The cursor advances only after the complete overlap check succeeds.
  function poll<T>(id: string, name: string, media: FeedMedia, source: {
    page: Page<T>;
    pagination?: boolean;
    key(row: T): string;
    retain(rows: T[], now: string): void;
    incremental?(rows: T[]): boolean;
    check?(): void;
    receipt?: string;
  }): Poll | null {
    const key = source.receipt ?? configuration + ":" + id;
    const receipt = turn.syncReceipts.feed(key);
    if (receipt === "committed") return null;
    function check() {
      active();
      source.check?.();
    }
    check();
    const feed = turn.transaction(() => inbox.ensureFeed(id, indexerFailure(name, null, null).provider, media, new Date().toISOString()));
    const rows: T[] = [];
    let latest: T[] = [];
    return {
      previousSuccessAt: feed.last_success_at, previousPollAt: feed.last_polled_at,
      previousPollFailed: feed.last_error !== null, retryAt: feed.retry_at,
      previousFailure: receipt && receipt.previous === feed.last_success_at
        ? indexerFailure(name, receipt.status, receipt.retryAt) : undefined,
      pagination: source.pagination,
      anchors: () => inbox.boundaryKeys(feed),
      page: provider({active: check}, async (offset: number, limit: number) => {
        if (latest.length && source.incremental?.(latest)) {
          turn.transaction(() => {
            check();
            source.retain(latest, new Date().toISOString());
          });
        } else rows.push(...latest);
        const {results, count, total} = await source.page(offset, limit);
        latest = results;
        return {results: results.map(source.key), count, total};
      }),
      fail(failure) {
        check();
        // Keep cooldown if the following failure record cannot be committed.
        turn.transaction(() => turn.syncReceipts.recordFeed(key, {
          status: failure.status, retryAt: failure.retryAt, previous: feed.last_success_at,
        }));
        turn.transaction(() => inbox.fail(id, failure, new Date().toISOString(), feed.last_success_at));
      },
      commit(keys, now, gap, diagnostics) {
        turn.transaction(() => {
          check();
          source.retain([...rows,...latest], now);
          inbox.succeed(id, keys[0] ?? null, gap, now, feed.head_key, keys, feed.boundary_json, diagnostics);
          turn.syncReceipts.recordFeed(key, "committed");
        });
      },
    };
  }

  return {db, guard, turn, active, inventory, providers, poll, jobs, inbox};
}

type Scope = ReturnType<typeof pollScope>;
export type FeedSlot = {
  order: number;
  media?: LibraryFormat;
  enabled(scope: Scope): boolean;
  discover(scope: Scope): ReturnType<FeedInventory>;
};

export function indexerSources(registration: FamilyRegistration<"book" | "movie" | "tv">): FeedSlot[] {
  return registration.formats.map(media => ({
    media, order: libraryFormats.indexOf(media),
    enabled({providers, inventory}) {
      if (providers.indexerFeedMediaSources) return true;
      return providers.indexerFeedSources ? media === "movie" : registration.active(inventory);
    },
    async discover({db, providers, jobs, inbox, poll}) {
      const {sources, failure} = providers.indexerFeedMediaSources
        ? {sources: await providers.indexerFeedMediaSources(media), failure: null}
        : providers.indexerFeedSources ? {sources: await providers.indexerFeedSources(), failure: null}
        : await sourceInventory(providers.getSettings(), media, "rss");
      const gateway = providers.indexerFeedGateway ?? indexerGateway;
      return {failure, feeds: sources.map(raw => ({
        endpoint: endpointIdentity(raw.baseUrl) ?? raw.name,
        open() {
          const indexer: DiscoveredIndexer = {...raw, categories: {audio: "3030", ebook: "7020", ...raw.categories}};
          const id = feedIdentity(indexer, media);
          return poll<SearchResult<LibraryFormat>>(id, raw.name, media, {
            pagination: indexer.supportsPagination, key: feedReleaseKey,
            incremental(rows) {
              const now = new Date().toISOString();
              const listings = rows.map(row => lifecycleListing(releaseOfferFromResult(row), [{
                via: "feed", transport: "rss", endpoint: id, entry: feedReleaseKey(row), firstSeenAt: now,
              }]));
              return !!listings.length && interested(db, registrationFor(media === "audio" ? "audiobook" : media),
                media, [listings[0]!, ...listings.slice(1)]);
            },
            page: (offset, limit) => gateway.page(indexer, media, offset, limit),
            retain(rows, now) {
              if (rows.some(row => row.mediaType !== media)) throw Error("Mismatched feed format");
              enqueueReleaseMatches(methods(jobs, "createJob"), id, media, inbox.ingest(id, rows, now));
            },
          });
        },
      }))};
    },
  }));
}

function entries(read: ReleaseInboxRepo["entries"], ids: number[]) {
  const rows = read(ids);
  const wanted = new Set(ids);
  if (rows.length !== wanted.size || rows.some(e => !wanted.delete(e.id))) throw new Error("RSS inbox entries are missing");
  return rows;
}

function listing({id, result}: Listing): Listing {
  const {mediaType, title, provider, sizeBytes, seeders, infoHash, raw} = result;
  return {id, result: {mediaType, title, provider, sizeBytes, seeders, infoHash, raw: {attr: raw.attr}}};
}

function matchBooks(turn: BaseTurn, providers: Providers): BookFeedMatcher {
  return provider(turn, input => (providers.bookFeedMatcher ?? createBookFeedMatcher(providers.getSettings(), providers.modelProvider))(input));
}

function matchMovies(turn: BaseTurn, providers: Providers): MovieFeedMatcher {
  return provider(turn, input => (providers.movieFeedMatcher ?? createMovieFeedMatcher(providers.getSettings(), providers.modelProvider))(input));
}

function matchSeries(turn: BaseTurn, providers: Providers): TvFeedMatcher {
  return provider(turn, input => (providers.tvFeedMatcher ?? createTvFeedMatcher(providers.getSettings(), providers.modelProvider, "reuse"))(input));
}

function movie(source: ReuseCommands, id: number) {
  return source.movies.movie(source.movies.target(id)!.movie_id)!;
}
function series(source: ReuseCommands, id: number) {
  return source.tv.entry(source.tv.target(id)!.entry_id)!;
}

function memory(providers: Providers) {
  return providers.recentWorkMatches ? { identify: providers.recentWorkMatches.identify.bind(providers.recentWorkMatches) } : {};
}

function reuse(source: ReuseCommands, turn: BaseTurn) {
  const demand = {
    catalog: methods(source.catalog, "getBookRow"),
    movies: methods(source.movies, "target"),
    tv: methods(source.tv, "target"),
    retention: source.retention,
    crossSeed: methods(source.crossSeed, "hasFiles"),
  };
  const queue = {
    ...demand, transaction: turn.transaction,
    releaseInbox: methods(source.releaseInbox, "entries"),
    selections: source.selections, crossSeed: source.crossSeed,
    ...methods(source, "getJobStatus", "createJob"),
  };
  return {
    eligible: (scope: Target["scope"]) => canReuse(demand, scope),
    queue: (scope: Target["scope"], matches: Parameters<typeof queueMatchedReuse>[2]) =>
      queueMatchedReuse(queue, scope, matches).filter(row => row.queued).length,
  };
}

const retainedBatch = feedBatch.pick({ releaseIds: true }).extend({ identity: identityReceipt.optional() });
const sharedBatch = z.union([retainedBatch, itemFeed, workBatch]);

// A legacy reuse receipt has no work identity. Only its complete, strict
// payload can select that codec; never fall back after a bad work receipt.
export function feedOwner(payload: string | null) {
  const batch = sharedBatch.parse(JSON.parse(payload ?? "null"));
  return "workId" in batch ? batch.family : null;
}

function snapshot(source: ReuseCommands, eligible: (scope: Target["scope"]) => boolean): Snapshot {
  const targets: Target[] = [];
  for (const book of source.catalog.listAllBooks()) for (const media of bookFormats) {
    const scope = { media, targetId: book.id };
    if (eligible(scope)) targets.push({ scope, title: book.title, query: `${book.title} ${book.author}`.trim() });
  }
  for (const target of source.movies.targets()) {
    const scope = { media: "movie" as const, targetId: target.id }, film = source.movies.movie(target.movie_id);
    if (film && eligible(scope)) targets.push({ scope, title: film.title, query: film.title + (film.year ? " " + film.year : "") });
  }
  for (const target of source.tv.targets()) {
    const scope = { media: "tv" as const, targetId: target.id }, entry = source.tv.entry(target.entry_id);
    if (entry && eligible(scope)) targets.push({ scope, title: entry.title, query: entry.title });
  }
  return { targets, throughId: source.releaseInbox.retainedHighWater() };
}

function query(source: ReuseCommands, target: Target) {
  const {media, targetId} = target.scope;
  const movieTarget = media === "movie" ? source.movies.target(targetId) : null;
  const film = movieTarget ? source.movies.movie(movieTarget.movie_id) : null;
  const tvTarget = media === "tv" ? source.tv.target(targetId) : null;
  const entry = tvTarget ? source.tv.entry(tvTarget.entry_id) : null;
  const book = media === "audio" || media === "ebook" ? source.catalog.getBookRow(targetId) : null;
  const owned = new Set(entry ? source.tv.activeEpisodes(targetId).map(ep => ep.episode_id) : []);
  const tv = entry ? tvSearchEvidence(entry, entry.episodes.filter(ep => owned.has(ep.id))) : null;
  const evidence = film ? movieQueryEvidence(film) : tv?.evidence ??
    { media, query: target.query, title: target.title, author: book?.author };
  const options = film ? { ids: movieSearchIds(film) } : tv?.options;
  return { evidence, options };
}

function backfill(source: ReuseCommands, providers: Providers, turn: Turn<"torrent_reuse_backfill">): {
  dependencies: Parameters<typeof advanceBackfill>[0]; input: Parameters<typeof advanceBackfill>[1];
} {
  const {requestId} = z.strictObject({ requestId: z.string().uuid() }).parse(JSON.parse(turn.job.payload_json!));
  const store = { getJsonState: source.getJsonState, setJsonState: source.setJsonState, transaction: turn.transaction };
  const ledger = backfillLedger({ ...store, active: turn.active }, requestId, turn.job.id);
  const {active} = ledger;
  const admission = reuse(source, turn);
  const origin = turn.stage === "inventory" ? "backfill-history" : "backfill-search";
  const common = {
    matching: {
      ...memory(providers),
      book(id: number) {
        const {title, author, language} = source.catalog.getBookRow(id)!;
        return {title, author, language};
      },
      movie: (id: number) => movie(source, id),
      series: (id: number) => series(source, id),
      matchBooks: matchBooks(turn, providers),
      matchMovies: matchMovies(turn, providers),
      matchSeries: matchSeries(turn, providers),
    },
    eligible: admission.eligible,
    receipt: ledger.receipt, progress: ledger.progress, update: ledger.update,
    record: (step: string, scope: Target["scope"], ids: number[], considered: number) =>
      ledger.record(step, scope, ids, considered, (scope, ids) =>
        admission.queue(scope, ids.map(releaseId => ({releaseId, origin, backfillId: requestId})))),
  };
  if (turn.stage === "inventory") return { input: undefined, dependencies: {
    ...common,
    inventory: () => ledger.inventory(() => snapshot(source, admission.eligible)),
    retained: (media, after, through) => source.releaseInbox.retainedPage(media, after, through, 25).map(listing),
  }};
  if (turn.stage !== "providers") throw new Error("Invalid backfill stage");
  const { generation } = turn;
  const { round } = providerCursor.parse(JSON.parse(turn.state_json ?? "null"));
  const state = ledger.summary();
  const inventory = ledger.snapshot();
  if (state.total !== inventory.targets.length) throw new Error("Backfill inventory changed");
  const prefix = key(requestId);
  const adapters = providers.backfill;
  const list = provider({active}, async (media: LibraryFormat) => adapters?.sources
    ? {sources: await adapters.sources(media), failure: null} : sourceInventory(providers.getSettings(), media));
  const gateway = adapters?.gateway ?? indexerGateway;
  return { input: { generation, round, inventory }, dependencies: {
    ...common,
    sources(media) {
      active();
      return source.getJsonState<Discovery>(prefix + ":sources:" + media);
    },
    rememberSources(media, result) {
      turn.transaction(() => {
        active();
        source.setJsonState(prefix + ":sources:" + media, result);
      });
    },
    async discover(media) {
      const {sources, failure} = await list(media);
      const unique = new Map(sources.map(item => {
        const key = feedIdentity(item, media);
        return [key, {key, provider: indexerFailure(item.name, null, null).provider}];
      }));
      return {sources: [...unique.values()], failure};
    },
    lookup(target, indexer) {
      const {media} = target.scope;
      const {evidence, options} = query(source, target);
      const cacheKey = prefix + ":search:" + digest(JSON.stringify([evidence, options, indexer.key]));
      const remember = (entries: Listing[], failure: Search["failure"]) => {
        active();
        const result = {generation, round, entries, failure};
        source.setJsonState(cacheKey, result);
        return result;
      };
      return {
        cached() {
          active();
          const saved = source.getJsonState<Search>(cacheKey);
          // Older search receipts contain entire inbox rows, including expiring links.
          return saved && {generation: saved.generation, round: saved.round, failure: saved.failure, entries: saved.entries.map(listing)};
        },
        failed: failure => turn.transaction(() => remember([], failure)),
        async search() {
          const endpoint = (await list(media)).sources.find(item => feedIdentity(item, media) === indexer.key);
          if (!endpoint) throw new IndexerError(indexerFailure(indexer.provider, 400, null));
          const plan = await provider({active}, () => planIndexerQuery(providers.getSettings(), evidence, providers.modelProvider))();
          const batch = await provider({active}, () => gateway.search([endpoint], plan.primaryQuery, media, {
            limit: state.limitPerProvider, ...options, alternateQuery: plan.alternateQuery,
            onRequest: mode => recordIndexerTraffic(store, "reuse", mode === "id" ? "search_id" : "search_text"),
          }))();
          return () => turn.transaction(() => {
            active();
            const now = new Date().toISOString();
            source.releaseInbox.ensureFeed(indexer.key, indexer.provider, media, now);
            return remember(source.releaseInbox.retainSearchResults(indexer.key,
              batch.results.slice(0, state.limitPerProvider), now).map(listing), batch.failures[0] ?? null);
          });
        },
      };
    },
    finishRound(waiting) {
      const checkpoint = () => {
        active();
        turn.checkpoint(providerCursor.parse({v: 1, round: round + 1}));
      };
      // Only retry preserves the cursor read at entry to advance, before
      // its commit callback. Fence that cursor first to expire negative cache.
      const retry = !waiting && ledger.summary().errors > 0;
      if (retry) turn.transaction(checkpoint);
      return () => turn.transaction(() => {
        if (!retry) checkpoint();
        return ledger.finish(waiting);
      });
    },
  }};
}

export function deliverFeed(dependencies: { deliver(): boolean }, stage: string): JobResult {
  return dependencies.deliver() ? { to: "waiting", stage, deadline: Date.now() + 1000 } : "done";
}

function feedBinding<K extends "book_feed_match" | "movie_feed_match" | "tv_feed_match">(db: Database, kind: K) {
  return bind(kind, deliverFeed, (turn, jobs) => {
    const { releaseIds } = feedBatch.parse(JSON.parse(turn.job.payload_json ?? "{}"));
    return {
      input: turn.stage,
      dependencies: { deliver: () => turn.transaction(() => {
        const inbox = releaseInbox(db);
        const rows = entries(inbox.entries.bind(inbox), releaseIds);
        const media = rows[0]!.result.mediaType;
        if (formatJobs[media].feed !== kind || rows.some(row => row.result.mediaType !== media))
          throw Error("Mismatched lifecycle feed batch");
        return routeFeed(db, jobs, registrationFor(media === "audio" ? "audiobook" : media), media, turn.job.id, releaseIds);
      }) },
    };
  });
}

export function discoveryBindings(db: Database, providers: Providers, feeds: FeedSlot[]) {
  // Preserve persisted format order and stable registration order on ties.
  feeds.sort((a, b) => a.order - b.order);
  return [
    feedBinding(db, "book_feed_match"),
    feedBinding(db, "movie_feed_match"),
    feedBinding(db, "tv_feed_match"),
    bind("indexer_feed_sync", syncIndexerFeeds, (turn, jobs) => {
      const scope = pollScope(db, jobs, providers, turn);
      const wanted = wantedFormats(db);
      const enabled = feeds.filter(feed => feed.enabled(scope));
      const priority = (feed: FeedSlot) => !feed.media || !wanted.has(feed.media) ? 0 : feed.media === "tv" ? 2 : 1;
      enabled.sort((a, b) => priority(b) - priority(a));
      const inventories = enabled.map(feed => provider(scope, () => feed.discover(scope)));
      return {dependencies: {inventories, live: enabled.some(priority)}, input: undefined};
    }),
    bind("torrent_reuse_backfill", advanceBackfill, (turn, jobs) => backfill(reuseCommands(db, jobs), providers, turn)),
  ] as const;
}
