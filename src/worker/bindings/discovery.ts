import type { Database } from "bun:sqlite";
import { settings } from "../../runtime/persistence/accounts";
import { backfillCandidates, routeFeed, wantedFormats } from "../../runtime/persistence/engine-feed";
import { registrationFor } from "../lifecycle/readers";
import { catalog } from "../../runtime/persistence/books";
import { activeItems } from "../../runtime/persistence/engine-seed";
import { releaseInbox } from "../../runtime/persistence/transfers";
import { movies, tv } from "../../runtime/persistence/video";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import { bookFormats, libraryFormats, type LibraryFormat } from "@podible/application/formats";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import type { LibraryStore } from "../../db/library-store";
import type { BookFeedMatcher } from "../../library/feed-matcher";
import type { MovieFeedMatcher } from "../../movies/agents";
import type { TvFeedMatcher } from "../../tv/feed";
import type { FamilyRegistration } from "../../media/formats";
import { acceptFeed } from "../../runtime/persistence/engine-intake";
import { endpointIdentity, sourceInventory } from "../../media/indexer-discovery";
import { indexerGateway, type IndexerGateway, type SearchResult } from "../../media/indexer-gateway";
import type { DiscoveredIndexer } from "../../media/prowlarr";
import { feedIdentity, feedReleaseKey, type FeedMedia } from "../../media/release-inbox";
import { feedBatch, type RecentWorkMatches } from "../../media/feed-identity";
import type { Listing } from "../../media/feed-routing";
import type { CrossSeedBackfillAdapters } from "../../media/cross-seed-backfill";
import { movieQueryEvidence, movieSearchIds, tvSearchEvidence } from "../../media/indexer-query-plan";
import { recordIndexerTraffic } from "../../media/indexer-traffic";
import { key, providerCursor, type Snapshot, type Target } from "../../media/backfill-progress";
import { backfillLedger } from "../../media/backfill-ledger";
import { advanceBackfill, type Discovery, type Search } from "../backfill-operation";
import { syncIndexerFeeds, type FeedInventory, type Poll } from "../indexer-feeds";
import { bind, methods, provider } from "../binding";
import type { ServiceResult, Turn } from "../turn";

function reuseCommands(db: Database, repository: LibraryStore) {
  const guard = repository.writeFence(db);
  return {
    ...methods(settings(db, guard), "getJsonState", "setJsonState"),
    catalog: methods(catalog(db, repository), "listAllBooks", "getBookRow"),
    movies: methods(movies(db, guard), "targets", "target", "movie"),
    tv: methods(tv(db, guard), "targets", "target", "entry", "activeEpisodes"),
    releaseInbox: methods(releaseInbox(db, guard), "ensureFeed", "entries", "retainedHighWater",
      "retainedPage", "retainSearchResults"),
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
  // A requested category is a source hint. An upstream page can include
  // other categories, and each row retains its own format through intake.
  indexerFeedGateway?: { page(...args: Parameters<IndexerGateway["page"]>): ReturnType<IndexerGateway["page"]> };
  backfill?: CrossSeedBackfillAdapters;
};
type Providers = DiscoveryProviders;

const digest = (value: string) => createHash("sha256").update(value).digest("hex");

type SyncTurn = Turn<"indexer_feed_sync">;
type Page<T> = (offset: number, limit: number) => Promise<{results: T[]; count: number; total: number | null}>;

function pollScope(db: Database, repository: LibraryStore, providers: Providers, turn: SyncTurn) {
  const guard = repository.writeFence(db);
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
    catalog: { hasBooks: () => catalog(db, repository).hasBooks() },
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
    let latest: T[] = [];
    return {
      previousSuccessAt: feed.last_success_at, previousPollAt: feed.last_polled_at,
      previousPollFailed: feed.last_error !== null, retryAt: feed.retry_at,
      previousFailure: receipt && receipt.previous === feed.last_success_at
        ? indexerFailure(name, receipt.status, receipt.retryAt) : undefined,
      pagination: source.pagination,
      anchors: () => inbox.boundaryKeys(feed),
      page: provider({active: check}, async (offset: number, limit: number) => {
        if (latest.length) {
          turn.transaction(() => {
            check();
            source.retain(latest, new Date().toISOString());
          });
        }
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
          source.retain(latest, now);
          inbox.succeed(id, keys[0] ?? null, gap, now, feed.head_key, keys, feed.boundary_json, diagnostics);
          turn.syncReceipts.recordFeed(key, "committed");
        });
      },
    };
  }

  return {db, guard, turn, active, inventory, providers, poll, repository, inbox};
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
    async discover({db, providers, repository, inbox, poll}) {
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
            page: (offset, limit) => gateway.page(indexer, media, offset, limit),
            retain(rows, now) {
              acceptFeed(db,repository,id,media,inbox.ingest(id,rows,now));
            },
          });
        },
      }))};
    },
  }));
}

function listing({id, result}: Listing): Listing {
  const {mediaType, title, provider, sizeBytes, seeders, infoHash, raw} = result;
  return {id, result: {mediaType, title, provider, sizeBytes, seeders, infoHash, raw: {attr: raw.attr}}};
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

function backfill(db: Database, source: ReuseCommands, providers: Providers, turn: Turn<"torrent_reuse_backfill">): {
  dependencies: Parameters<typeof advanceBackfill>[0]; input: Parameters<typeof advanceBackfill>[1];
} {
  const {requestId} = z.strictObject({ requestId: z.string().uuid() }).parse(JSON.parse(turn.input_json!));
  const store = { getJsonState: source.getJsonState, setJsonState: source.setJsonState, transaction: turn.transaction };
  const ledger = backfillLedger({ ...store, active: turn.active }, requestId, turn.receipt);
  const {active} = ledger;
  const eligible = (scope: Target["scope"]) => activeItems(db,scope).length > 0;
  const origin = turn.stage === "inventory" ? "backfill-history" : "backfill-search";
  const common = {
    receipt: ledger.receipt, progress: ledger.progress, update: ledger.update,
    record: (step: string, scope: Target["scope"], ids: number[], considered: number) =>
      ledger.record(step, scope, ids, considered, (scope, ids) =>
        backfillCandidates(db, registrationFor(scope.media === "audio" ? "audiobook" : scope.media), scope, ids, origin, requestId)),
  };
  if (turn.stage === "inventory") return { input: undefined, dependencies: {
    ...common,
    inventory: () => ledger.inventory(() => snapshot(source, eligible)),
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
          const batch = await provider({active}, () => gateway.search([endpoint], evidence.query, media, {
            limit: state.limitPerProvider, ...options,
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

export function deliverFeed(dependencies: { deliver(): boolean }, stage: string): ServiceResult {
  return dependencies.deliver() ? { to: "waiting", stage, deadline: Date.now() + 1000 } : "done";
}

function feedBinding<K extends "book_feed_match" | "movie_feed_match" | "tv_feed_match">(db: Database, kind: K) {
  return bind(kind, deliverFeed, (turn, repository) => {
    const { releaseIds } = feedBatch.parse(JSON.parse(turn.input_json ?? "{}"));
    return {
      input: turn.stage,
      dependencies: { deliver: () => turn.transaction(() => {
        return routeFeed(db, repository, registrationFor, turn.receipt, releaseIds);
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
    bind("indexer_feed_sync", syncIndexerFeeds, (turn, repository) => {
      const scope = pollScope(db, repository, providers, turn);
      const wanted = wantedFormats(db);
      const enabled = feeds.filter(feed => feed.enabled(scope));
      const priority = (feed: FeedSlot) => !feed.media || !wanted.has(feed.media) ? 0 : feed.media === "tv" ? 2 : 1;
      enabled.sort((a, b) => priority(b) - priority(a));
      const inventories = enabled.map(feed => provider(scope, () => feed.discover(scope)));
      return {dependencies: {inventories, live: enabled.some(priority)}, input: undefined};
    }),
    bind("torrent_reuse_backfill", advanceBackfill, (turn, repository) => backfill(db, reuseCommands(db, repository), providers, turn)),
  ] as const;
}
