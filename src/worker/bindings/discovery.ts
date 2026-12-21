import { createHash } from "node:crypto";
import { z } from "zod";
import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import { bookFormats, bookJobs, libraryFormats, type LibraryFormat } from "@podible/application/formats";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import { bookCandidates, bookFeedScope, bookFeedTarget } from "@podible/books/feed";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import type { BookCatalog } from "../../library/book-catalog";
import type { BookAssets } from "../../library/book-assets";
import type { BookReleases } from "../../library/book-releases";
import { createBookFeedMatcher, type BookFeedMatcher } from "../../library/feed-matcher";
import { createMovieFeedMatcher, type MovieFeedMatcher } from "../../movies/agents";
import type { MovieRepo } from "../../movies/repo";
import type { TvRepo } from "../../tv/repo";
import type { TvFeedMatcher } from "../../tv/feed";
import { createTvFeedMatcher } from "../../tv/feed-agent";
import { captureTvSeasonScope } from "../../tv/season-promotion";
import { tvSeasonPackPromotionTargets } from "../../tv/season-promotion-pilot";
import type { RetentionRepo } from "../../media/retention-repo";
import type { ReleaseHealthRepo } from "../../media/release-health";
import type { ItemServices } from "../../media/item-family";
import { activeFormats } from "../../media/formats";
import { enqueueReleaseMatches } from "../../media/enqueue-release-matches";
import { sourceInventory } from "../../media/indexer-discovery";
import { indexerGateway, type IndexerGateway, type SearchResult } from "../../media/indexer-gateway";
import type { DiscoveredIndexer } from "../../media/prowlarr";
import { boundedFeedBoundary, feedIdentity, feedReleaseKey, type ReleaseInboxRepo } from "../../media/release-inbox";
import { feedBatch, identityReceipt, type RecentWorkMatches } from "../../media/feed-identity";
import { refreshFeedOffers } from "../../media/feed-offers";
import { releaseOfferFromResult } from "../../media/release-offer";
import type { Listing, VideoFeed } from "../../media/feed-routing";
import { AUTOBRR_ID_PREFIX } from "../../media/autobrr";
import { admitFeedCopies, ingestItemFeed, itemFeed, pendingFeed, retryItemFeed } from "../../media/reuse-items";
import { canReuse } from "../../media/reuse-policy";
import { queueMatchedReuse } from "../../media/seed-queue";
import type { CrossSeedBackfillAdapters } from "../../media/cross-seed-backfill";
import { movieQueryEvidence, movieSearchIds, planIndexerQuery, tvSearchEvidence } from "../../media/indexer-query-plan";
import { recordIndexerTraffic } from "../../media/indexer-traffic";
import { key, providerCursor, type Snapshot, type Target } from "../../media/backfill-progress";
import { backfillLedger } from "../../media/backfill-ledger";
import { advanceBackfill, type Discovery, type Search } from "../backfill-operation";
import { bookDemand } from "../book-demand";
import { matchBookFeed } from "../book-feeds";
import { syncIndexerFeeds } from "../indexer-feeds";
import { discoverCrossSeeds, matchMovieFeed, matchTvFeed, type FeedDispatch } from "../feed-matching";
import { bind, methods, provider, type BaseTurn, type Turn } from "../binding";

type Sources = Pick<JobStore, "jobDedupeKey" | "getJobStatus" | "admit" | "bookReservations" | "createJob">
  & Pick<SettingsStore, "getJsonState" | "setJsonState">
  & Parameters<typeof queueMatchedReuse>[0]
  & Parameters<typeof ingestItemFeed>[0] & Parameters<typeof admitFeedCopies>[0] & {
    catalog: Pick<BookCatalog, "listAllBooks" | "hasBooks" | "getBook" | "getBookRow" | "claims">;
    movies: Pick<MovieRepo, "hasTargets" | "targets" | "target" | "movie" | "demand" | "currentAcquisition" | "acquisition" | "decision">;
    tv: Pick<TvRepo, "hasTargets" | "targets" | "target" | "entry" | "activeEpisodes" | "feedInventory" | "openJobs" | "allocate" | "acquisition" | "decision">;
    retention: Pick<RetentionRepo, "get" | "suspended">;
    assets: Pick<BookAssets, "listManifestationsByBook">;
    bookReleases: Pick<BookReleases, "forBook">;
    releaseHealth: Pick<ReleaseHealthRepo, "currentMovieNuke">;
    releaseInbox: Pick<ReleaseInboxRepo, "ensureFeed" | "boundaryKeys" | "fail" | "ingest" | "succeed" |
      "considered" | "consideredForDispatch" | "consider" | "consideredEntries" | "retainedHighWater" | "retainedPage" | "retainSearchResults">;
  };

type Providers = {
  getSettings(): AppSettings;
  modelProvider?: ModelProvider;
  recentWorkMatches?: RecentWorkMatches;
  bookFeedMatcher?: BookFeedMatcher;
  movieFeedMatcher?: MovieFeedMatcher;
  tvFeedMatcher?: TvFeedMatcher;
  itemServices?: Pick<ItemServices, "client" | "families" | "recent">;
  indexerFeedMediaSources?(media: LibraryFormat): Promise<DiscoveredIndexer[]>;
  indexerFeedSources?(): Promise<DiscoveredIndexer[]>;
  indexerFeedGateway?: Pick<IndexerGateway, "page">;
  backfill?: CrossSeedBackfillAdapters;
};

const digest = (value: string) => createHash("sha256").update(value).digest("hex");
type Sync = Parameters<typeof syncIndexerFeeds>[0];
type InboxEntry = ReturnType<ReleaseInboxRepo["entries"]>[number];
type MatchTurn = Turn<"book_feed_match" | "movie_feed_match" | "tv_feed_match" | "torrent_reuse_feed">;

function indexers(source: Sources, providers: Providers, turn: Turn<"indexer_feed_sync">): Sync {
  const { releaseInbox: inbox } = source;
  const current = () => {
    const { prowlarr, torznab } = providers.getSettings();
    return digest(JSON.stringify([prowlarr, torznab]));
  };
  const configuration = current();
  function active() {
    turn.active();
    if (configuration !== current()) throw new Error("Indexer configuration changed; start a new feed sync");
  }
  // The no-argument injection historically supplied a movie-only inventory.
  const formats: readonly LibraryFormat[] = providers.indexerFeedMediaSources ? libraryFormats
    : providers.indexerFeedSources ? ["movie"] : activeFormats(source);
  const gateway = providers.indexerFeedGateway ?? indexerGateway;
  const services = providers.itemServices;
  return {
    inventories: formats.map(media => provider({active}, async () => {
      const {sources, failure} = providers.indexerFeedMediaSources
        ? {sources: await providers.indexerFeedMediaSources(media), failure: null}
        : providers.indexerFeedSources ? {sources: await providers.indexerFeedSources(), failure: null}
        : await sourceInventory(providers.getSettings(), media, "rss");
      return { failure, feeds: sources.map(raw => () => {
        const indexer: DiscoveredIndexer = { ...raw, categories: {audio: "3030", ebook: "7020", ...raw.categories} };
        const id = feedIdentity(indexer, media);
        const key = configuration + ":" + id;
        const receipt = turn.syncReceipts.feed(key);
        if (receipt === "committed") return null;
        active();
        const feed = turn.transaction(() => inbox.ensureFeed(id, indexerFailure(raw.name, null, null).provider, media, new Date().toISOString()));
        // Keep retrievable URLs in this one poll. Only overlap keys leave the adapter.
        const rows: SearchResult<LibraryFormat>[] = [];
        return {
          previousSuccessAt: feed.last_success_at, previousPollAt: feed.last_polled_at,
          previousPollFailed: feed.last_error !== null, retryAt: feed.retry_at,
          previousFailure: receipt && receipt.previous === feed.last_success_at
            ? indexerFailure(raw.name, receipt.status, receipt.retryAt) : undefined,
          pagination: indexer.supportsPagination,
          anchors: () => inbox.boundaryKeys(feed),
          page: provider({active}, async (offset: number, limit: number) => {
            const {results, count, total} = await gateway.page(indexer, media, offset, limit);
            rows.push(...results);
            return {results: results.map(feedReleaseKey), count, total};
          }),
          fail(failure) {
            active();
            // Keep cooldown if the following failure record cannot be committed.
            turn.transaction(() => turn.syncReceipts.recordFeed(key, {
              status: failure.status, retryAt: failure.retryAt, previous: feed.last_success_at,
            }));
            turn.transaction(() => inbox.fail(id, failure, new Date().toISOString(), feed.last_success_at));
          },
          commit(keys, anchors, now, gap, diagnostics) {
            turn.transaction(() => {
              active();
              const inserted = inbox.ingest(id, rows, now);
              enqueueReleaseMatches({createJob: input => source.createJob(input)}, id, media, inserted);
              inbox.succeed(id, keys[0] ?? null, gap, now, feed.head_key,
                boundedFeedBoundary([...keys, ...anchors]), feed.boundary_json, diagnostics);
              turn.syncReceipts.recordFeed(key, "committed");
            });
          },
        };
      }) };
    })),
    catalogs: services?.recent ? services.families.map(({family}) => ({
      recent: provider({active}, () => services.recent!(family)),
      ingest(grouped) {
        turn.transaction(() => {
          active();
          const intake = {
            transaction: turn.transaction,
            itemJobs: methods(source.itemJobs, "family", "feedRequests", "admitFeed"),
            crossSeed: methods(source.crossSeed, "reuseOwner"),
            releaseInbox: methods(inbox, "retainItemOffer"),
            createJob: (input: Parameters<Parameters<typeof ingestItemFeed>[0]["createJob"]>[0]) => source.createJob(input),
          };
          const client = {families: services.families.map(({family}) => ({family})), client: {id: services.client.id}};
          for (const [workId, offers] of grouped) ingestItemFeed(intake, client, workId, offers, family);
        });
      },
    })) : [],
  };
}

function entries(source: Sources, ids: number[]) {
  const rows = source.releaseInbox.entries(ids);
  const wanted = new Set(ids);
  if (rows.length !== wanted.size || rows.some(e => !wanted.delete(e.id))) throw new Error("RSS inbox entries are missing");
  return rows;
}

function listing({id, result}: Listing): Listing {
  const {mediaType, title, provider, sizeBytes, seeders, infoHash, raw} = result;
  return {id, result: {mediaType, title, provider, sizeBytes, seeders, infoHash, raw: {attr: raw.attr}}};
}

function readFeed(source: Sources, turn: MatchTurn, media: "movie" | "tv" | "book") {
  const {releaseIds, shareIdentity} = feedBatch.parse(JSON.parse(turn.job.payload_json ?? "{}"));
  const rows = entries(source, releaseIds);
  const formats: readonly LibraryFormat[] = media === "book" ? bookFormats : [media];
  if (rows.some(e => !formats.includes(e.result.mediaType))) throw new Error(`Not a ${media === "tv" ? "TV" : media} feed batch`);
  if (shareIdentity && rows.some(e => e.result.mediaType !== rows[0]!.result.mediaType)) throw new Error("Mixed feed identity batch");
  const jobId = turn.job.id;
  const inbox = source.releaseInbox;
  const kinds = new Map(rows.map(({id, result}) => [id, media === "book" ? "book:" + result.mediaType : media]));
  function checkRelease(id: number, kind: string) {
    if (kinds.get(id) !== kind) throw new Error("Foreign feed consideration");
  }
  const dispatch: FeedDispatch = {
    decisions: decisions(turn),
    considered(id, kind, target, revision) {
      // Candidate discovery checks every listing, even the other format in a mixed book batch.
      if (kinds.get(id) !== kind) return false;
      return !!(inbox.considered(id, kind, target, revision) || inbox.consideredForDispatch(id, kind, target, jobId));
    },
    consider(id, kind, target, revision, job, note) {
      checkRelease(id, kind);
      turn.transaction(() => inbox.consider(id, kind, target, revision, job, note, jobId));
    },
    commit: commit => turn.transaction(commit),
    retry: () => turn.deferProvider(60_000),
    ...(shareIdentity && {share: (identity: z.infer<typeof identityReceipt>) => {
      turn.transaction(() => {
        source.createJob({ type: "torrent_reuse_feed", idempotencyKey: "rss-identity-reuse:" + jobId,
          payload: {releaseIds: rows.map(row => row.id), identity: identityReceipt.parse(identity)}, maxAttempts: 3 });
      });
    }}),
  };
  return { rows, dispatch, checkRelease };
}

function decisions(turn: MatchTurn) {
  return {
    read: (id: string) => structuredClone(turn.feedDecisions.read(id)),
    write: (data: Parameters<typeof turn.feedDecisions.write>[0]) => turn.transaction(() => turn.feedDecisions.write(data)),
  };
}

function matchBooks(turn: BaseTurn, providers: Providers): BookFeedMatcher {
  return provider(turn, input => (providers.bookFeedMatcher ?? createBookFeedMatcher(providers.getSettings(), providers.modelProvider))(input));
}

function matchMovies(turn: BaseTurn, providers: Providers): MovieFeedMatcher {
  return provider(turn, input => (providers.movieFeedMatcher ?? createMovieFeedMatcher(providers.getSettings(), providers.modelProvider))(input));
}

function matchSeries(turn: BaseTurn, providers: Providers, mode: "acquire" | "joint" | "reuse"): TvFeedMatcher {
  return provider(turn, input => (providers.tvFeedMatcher ?? createTvFeedMatcher(providers.getSettings(), providers.modelProvider, mode))(input));
}

function videoFeed(rows: InboxEntry[], jobId: number): VideoFeed {
  return {
    jobId,
    entries: rows.map(row => {
      const { feed_id, release_key, content_key, first_seen_at } = row;
      return { ...listing(row), feed_id, release_key, content_key, first_seen_at };
    }),
    offers: rows.map(({id, result}) => {
      const {key, title, provider, sizeBytes, seeders} = releaseOfferFromResult(result);
      return {inboxId: id, key, title, provider, sizeBytes, seeders, attributes: {attr: result.raw.attr}};
    }),
  };
}

function videoQueue(source: Sources, turn: MatchTurn, rows: InboxEntry[], media: "movie" | "tv") {
  const offers = rows.map(({id, result}) => ({...releaseOfferFromResult(result), inboxId: id}));
  return (id: number, reason: "upgrade" | "recovery", indexes: number[], episodes?: number[], evidence?: object) =>
    turn.transaction(() => {
      const feedOffers = refreshFeedOffers({releaseInbox: methods(source.releaseInbox, "entries")}, media,
        indexes.map(index => offers[index]!));
      const {shared, acquisition} = source.admit(media === "movie"
        ? {kind: "movie", targetId: id, reason}
        : {kind: "tv", requestId: id, reason, episodes, seasons: false}).primary!;
      const records = media === "movie" ? source.movies : source.tv;
      const row = records.acquisition(acquisition.key!)!;
      if (shared || row.job_id === null) throw new Error("Acquisition became active before RSS dispatch");
      records.decision(row.id, {
        ...(row.decision_json ? JSON.parse(row.decision_json) : {}), ...evidence, feedOffers,
      });
      return row.job_id;
    });
}

function review(source: Sources, providers: Providers): Parameters<typeof matchBookFeed>[0]["review"] {
  const reads = {
    catalog: methods(source.catalog, "claims"), retention: methods(source.retention, "suspended"),
    getJsonState: (key: string) => source.getJsonState(key),
  };
  const project = ({id, title, author, language, identifiers, addedAt, audioStatus, ebookStatus}: import("../../app-types").LibraryBook) =>
    ({id, title, author, language, identifiers, addedAt, audioStatus, ebookStatus});
  return {
    books: () => source.catalog.listAllBooks().map(project),
    book: id => {
      const book = source.catalog.getBook(id);
      return book && project(book);
    },
    demand: (book, media) => bookDemand(reads, book, media,
      !!providers.modelProvider || !!providers.getSettings().agents.apiKey.trim()),
    facts: (book, media) => bookFeedScope(book, media, providers.getSettings().agents.editionPreference,
      source.bookReleases.forBook(book.id).filter(row => row.media_type === media),
      source.assets.listManifestationsByBook(book.id)),
  };
}

function movie(source: Sources, id: number) {
  return source.movies.movie(source.movies.target(id)!.movie_id)!;
}
function series(source: Sources, id: number) {
  return source.tv.entry(source.tv.target(id)!.entry_id)!;
}

function memory(providers: Providers) {
  return providers.recentWorkMatches ? methods(providers.recentWorkMatches, "identify") : {};
}

function reuse(source: Sources, turn: BaseTurn) {
  const demand = {
    catalog: methods(source.catalog, "getBookRow"),
    movies: methods(source.movies, "target"),
    tv: methods(source.tv, "target"),
    retention: methods(source.retention, "get"),
    crossSeed: methods(source.crossSeed, "hasFiles"),
  };
  const queue = {
    ...demand, transaction: turn.transaction,
    releaseInbox: methods(source.releaseInbox, "entries"),
    selections: methods(source.selections, "copy"),
    crossSeed: methods(source.crossSeed, "hasFiles", "contentRevision", "attemptsForOffer", "optimisticRegistration",
      "hasRegistration", "saveReceipt", "receipt"),
    ...methods(source, "getJobStatus"),
    createJob: (input: Parameters<Parameters<typeof queueMatchedReuse>[0]["createJob"]>[0]) => source.createJob(input),
  };
  return {
    eligible: (scope: Target["scope"]) => canReuse(demand, scope),
    queue: (scope: Target["scope"], matches: Parameters<typeof queueMatchedReuse>[2]) =>
      queueMatchedReuse(queue, scope, matches).filter(row => row.queued).length,
  };
}

const retainedBatch = feedBatch.pick({ releaseIds: true }).extend({ identity: identityReceipt.optional() });

function retained(source: Sources, providers: Providers, turn: Turn<"torrent_reuse_feed">): {
  dependencies: Parameters<typeof discoverCrossSeeds>[0]; input: Parameters<typeof discoverCrossSeeds>[1];
} {
  const raw = JSON.parse(turn.job.payload_json ?? "{}");
  const retry = () => turn.deferProvider(60_000);
  if (raw?.workId !== undefined) {
    const services = providers.itemServices;
    if (!services) throw Error("Missing registered family");
    const client = {id: services.client.id};
    const releaseInbox = methods(source.releaseInbox, "itemOffer");
    if (raw.pending !== undefined) {
      const batch = pendingFeed.parse(raw);
      const families = services.families.map(({family}) => ({family}));
      return { dependencies: {
        pending: () => turn.transaction(() => retryItemFeed({
          itemJobs: methods(source.itemJobs, "family", "feedRequests", "admitFeed"), releaseInbox,
        }, {families, client}, source.jobDedupeKey(turn.job.id), batch)), retry,
      }, input: undefined };
    }
    const batch = itemFeed.parse(raw);
    const families = services.families.filter(f => f.family === batch.family).map(f => ({
      family: f.family, ...methods(f, "rank"), sources: methods(f.sources, "listings"),
      position: f.position && ((id: string) => f.position!(id)),
    }));
    return { dependencies: { copies: () => turn.transaction(() => admitFeedCopies({
      releaseInbox, itemJobs: methods(source.itemJobs, "owned", "family", "seedScope"),
      crossSeed: methods(source.crossSeed, "reuseOwner", "attemptsForOffer", "seedReceipt", "optimisticRegistration",
        "hasRegistration", "saveReceipt"),
      getJobStatus: id => source.getJobStatus(id), createJob: input => source.createJob(input),
    }, batch, {families, client})) }, input: undefined };
  }
  const { releaseIds, identity } = retainedBatch.parse(raw);
  const rows = entries(source, releaseIds);
  const media = rows[0]!.result.mediaType;
  const input = { entries: rows.map(listing), identity };
  const admission = reuse(source, turn);
  const eligible = ({id}: {id: number}) => admission.eligible({media, targetId: id});
  const common = {
    ...memory(providers), decisions: decisions(turn), retry,
    queue(targetId: number, index: number) {
      const entry = rows[index]!;
      admission.queue({media, targetId}, [{
        releaseId: entry.id, origin: entry.feed_id.startsWith(AUTOBRR_ID_PREFIX) ? "autobrr" : "rss",
      }]);
    },
  };
  if (media === "movie") return { input, dependencies: {
    ...common, matchMovies: matchMovies(turn, providers), movie: id => movie(source, id),
    targets: () => source.movies.targets().filter(eligible).map(t => t.id),
  }};
  if (media === "tv") return { input, dependencies: {
    ...common, matchSeries: matchSeries(turn, providers, "reuse"), series: id => series(source, id),
    targets: () => source.tv.targets().filter(eligible).map(t => t.id),
  }};
  return { input, dependencies: {
    ...common, matchBooks: matchBooks(turn, providers),
    books: () => source.catalog.listAllBooks().filter(eligible).map(book => bookFeedTarget({book, media})),
  }};
}

function snapshot(source: Sources, eligible: (scope: Target["scope"]) => boolean): Snapshot {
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

function query(source: Sources, target: Target) {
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

function backfill(source: Sources, providers: Providers, turn: Turn<"torrent_reuse_backfill">): {
  dependencies: Parameters<typeof advanceBackfill>[0]; input: Parameters<typeof advanceBackfill>[1];
} {
  const {requestId} = z.strictObject({ requestId: z.string().uuid() }).parse(JSON.parse(turn.job.payload_json!));
  const store = { ...methods(source, "getJsonState", "setJsonState"), transaction: turn.transaction };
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
      matchSeries: matchSeries(turn, providers, "reuse"),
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

export function bindings(source: Sources, providers: Providers) {
  return [
    bind("indexer_feed_sync", syncIndexerFeeds, turn => ({ dependencies: indexers(source, providers, turn), input: undefined })),
    bind("book_feed_match", matchBookFeed, turn => {
      const { dispatch, rows, checkRelease } = readFeed(source, turn, "book");
      return { input: rows.map(listing), dependencies: {
        ...dispatch, review: review(source, providers), match: matchBooks(turn, providers),
        busy: (id, media) => source.bookReservations(id, [media]).length > 0,
        acquire: (bookId, media, ids, feedRoutingNote, considerUpgrade) => turn.transaction(() => {
          const kind = "book:" + media;
          for (const id of ids) checkRelease(id, kind);
          const prior = source.releaseInbox.consideredEntries(kind, bookId);
          const releases = source.bookReleases.forBook(bookId).filter(row => row.media_type === media);
          return source.createJob({
            type: bookJobs.acquire, bookId,
            payload: { bookId, media: [media], ...bookCandidates(ids, prior, releases), feedRoutingNote, considerUpgrade, forceAgent: true },
            idempotencyKey: `rss-book-acquire:${turn.job.id}:${bookId}:${media}`,
          }).id;
        }),
      }};
    }),
    bind("movie_feed_match", matchMovieFeed, turn => {
      const { dispatch, rows } = readFeed(source, turn, "movie");
      const queue = videoQueue(source, turn, rows, "movie");
      return { input: videoFeed(rows, turn.job.id), dependencies: {
        ...dispatch, match: matchMovies(turn, providers),
        queue: (id, reason, indexes) => queue(id, reason, indexes),
        films: {
          ...methods(source.movies, "targets", "target", "demand", "movie"),
          repairSource: id => source.releaseHealth.currentMovieNuke(id)?.evidence.source.id,
          busy: id => !!source.movies.currentAcquisition(id),
        },
      }};
    }),
    bind("tv_feed_match", matchTvFeed, turn => {
      const { dispatch, rows } = readFeed(source, turn, "tv");
      const queue = videoQueue(source, turn, rows, "tv");
      return { input: videoFeed(rows, turn.job.id), dependencies: {
        ...dispatch, match: matchSeries(turn, providers, "acquire"),
        ...(dispatch.share && { joint: matchSeries(turn, providers, "joint") }),
        queue: (id, episodes, reason, indexes, evidence) => queue(id, reason, indexes, episodes, evidence),
        series: {
          ...methods(source.tv, "feedInventory", "entry"),
          promotionEnabled: id => tvSeasonPackPromotionTargets(methods(source, "getJsonState")).has(id),
          season(...args) {
            const scope = captureTvSeasonScope({retention: methods(source.retention, "get")}, ...args);
            return scope && {requestId: scope.requestId, episodes: scope.episodes, intent: scope.intent};
          },
          active: id => source.tv.openJobs(id).some(row => row.active),
          joined: (target, request, ids) => source.tv.allocate(target, request, ids).joined.length > 0,
        },
      }};
    }),
    bind("torrent_reuse_feed", discoverCrossSeeds, turn => retained(source, providers, turn)),
    bind("torrent_reuse_backfill", advanceBackfill, turn => backfill(source, providers, turn)),
  ] as const;
}
