import type { Database } from "bun:sqlite";
import { settings } from "../../runtime/persistence/accounts";
import { assets, bookReleases, catalog } from "../../runtime/persistence/books";
import { itemJobs } from "../../runtime/persistence/jobs";
import { retention, selections } from "../../runtime/persistence/lifecycle";
import { crossSeed, releaseHealth, releaseInbox } from "../../runtime/persistence/transfers";
import { movies, tv } from "../../runtime/persistence/video";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import { bookFormats, formatJobs, libraryFormats, type LibraryFormat } from "@podible/application/formats";
import type { Selection } from "@podible/application/item-command";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import { bookCandidates, bookFeedScope, bookFeedTarget } from "@podible/books/feed";
import type { JobStore } from "../../db/job-store";
import { createBookFeedMatcher, type BookFeedMatcher } from "../../library/feed-matcher";
import { createMovieFeedMatcher, type MovieFeedMatcher } from "../../movies/agents";
import type { TvFeedMatcher } from "../../tv/feed";
import { createTvFeedMatcher } from "../../tv/feed-agent";
import { captureTvSeasonScope } from "../../tv/season-promotion";
import { tvSeasonPackPromotionTargets } from "../../tv/season-promotion-pilot";
import type { ItemFamily, ItemServices } from "../../media/item-family";
import { bindFamily, familyByStorage, type FamilyRegistration } from "../../media/formats";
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
import { admitFeedCopies, enqueueItemMatches, itemFeed, seedListings, workBatch, workFeedEntries, workMatchKey } from "../../media/reuse-items";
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
import { matchWorkFeed } from "../work-feed";
import { syncIndexerFeeds, type FeedInventory, type Poll } from "../indexer-feeds";
import { discoverCrossSeeds, matchMovieFeed, matchTvFeed, type FeedDispatch } from "../feed-matching";
import { bind, evidence, provider, type Evidence } from "../binding";
import type { BaseTurn, JobResult, Turn } from "../turn";

function reuseCommands(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  const config = settings(db, guard);
  const books = catalog(db, jobs);
  const films = movies(db, guard);
  const shows = tv(db, guard);
  const policy = retention(db, guard);
  const inbox = releaseInbox(db, guard);
  const items = itemJobs(db, jobs);
  const selected = selections(db, guard);
  const seeds = crossSeed(db, guard);
  return {
    getJobStatus: jobs.getJobStatus.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    getJsonState: config.getJsonState.bind(config), setJsonState: config.setJsonState.bind(config),
    catalog: {
      listAllBooks: books.listAllBooks.bind(books), getBookRow: books.getBookRow.bind(books),
    },
    movies: { targets: films.targets.bind(films), target: films.target.bind(films), movie: films.movie.bind(films) },
    tv: {
      targets: shows.targets.bind(shows), target: shows.target.bind(shows), entry: shows.entry.bind(shows),
      activeEpisodes: shows.activeEpisodes.bind(shows),
    },
    retention: { get: policy.get.bind(policy) },
    releaseInbox: {
      ensureFeed: inbox.ensureFeed.bind(inbox), entries: inbox.entries.bind(inbox), itemOffer: inbox.itemOffer.bind(inbox),
      retainedHighWater: inbox.retainedHighWater.bind(inbox), retainedPage: inbox.retainedPage.bind(inbox),
      retainSearchResults: inbox.retainSearchResults.bind(inbox),
    },
    itemJobs: {
      owned: items.owned.bind(items), family: items.family.bind(items),
      seedScope: items.seedScope.bind(items),
    },
    selections: {
      copy: selected.copy.bind(selected),
    },
    crossSeed: {
      hasFiles: seeds.hasFiles.bind(seeds), contentRevision: seeds.contentRevision.bind(seeds),
      attemptsForOffer: seeds.attemptsForOffer.bind(seeds),
      optimisticRegistration: seeds.optimisticRegistration.bind(seeds),
      hasRegistration: seeds.hasRegistration.bind(seeds), saveReceipt: seeds.saveReceipt.bind(seeds),
      receipt: seeds.receipt.bind(seeds), reuseOwner: seeds.reuseOwner.bind(seeds),
      seedReceipt: seeds.seedReceipt.bind(seeds),
    },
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
type Sync = Parameters<typeof syncIndexerFeeds>[0];
type InboxEntry = ReturnType<ReleaseInboxRepo["entries"]>[number];
type MatchTurn = Turn<"book_feed_match" | "movie_feed_match" | "tv_feed_match" | "torrent_reuse_feed">;

type SyncTurn = Turn<"indexer_feed_sync">;
type Scope = ReturnType<typeof pollScope>;
export type FeedSlot = {
  order: number;
  inventory(scope: Scope): FeedInventory | null;
};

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
  return { db, jobs, providers, turn, guard, inbox, active, configuration, inventory };
}

function indexers(db: Database, jobs: JobStore, providers: Providers, turn: SyncTurn, slots: readonly FeedSlot[]): Sync {
  const scope = pollScope(db, jobs, providers, turn);
  return { inventories: slots.flatMap(slot => slot.inventory(scope) ?? []) };
}

export function categoryFeeds(registration: FamilyRegistration<"book" | "movie" | "tv">): FeedSlot[] {
  return registration.formats.map(media => ({
    order: libraryFormats.indexOf(media),
    inventory({ providers, inventory, active, jobs, turn, inbox, configuration }) {
      // The no-argument test inventory only provides movie evidence.
      if (!providers.indexerFeedMediaSources &&
          (providers.indexerFeedSources ? media !== "movie" : !registration.active(inventory))) return null;
      const gateway = providers.indexerFeedGateway ?? indexerGateway;
      return provider({active}, async () => {
        const {sources, failure} = providers.indexerFeedMediaSources
          ? {sources: await providers.indexerFeedMediaSources(media), failure: null}
          : providers.indexerFeedSources ? {sources: await providers.indexerFeedSources(), failure: null}
          : await sourceInventory(providers.getSettings(), media, "rss");
        return { failure, feeds: sources.map(raw => (): Poll | null => {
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
                enqueueReleaseMatches({ createJob: jobs.createJob.bind(jobs) }, id, media, inserted);
                inbox.succeed(id, keys[0] ?? null, gap, now, feed.head_key,
                  boundedFeedBoundary([...keys, ...anchors]), feed.boundary_json, diagnostics);
                turn.syncReceipts.recordFeed(key, "committed");
              });
            },
          };
        }) };
      });
    },
  }));
}

// A recent snapshot has one complete, non-paginated page. Keep the opaque
// offers local to that poll, just like retrievable URLs for a category feed.
export function snapshotFeeds(registration: FamilyRegistration<"ordered">,
  services: Pick<ItemServices, "client" | "recent">): FeedSlot[] {
  const {family} = registration;
  return [{
    order: libraryFormats.length,
    inventory({db, jobs, inventory, active, guard, inbox, turn}) {
      if (!registration.active(inventory)) return null;
      const clientId = services.client.id;
      const key = "recent:" + digest(JSON.stringify([family, clientId]));
      const check = () => {
        active();
        if (services.client.id !== clientId) throw Error("Feed client changed");
      };
      return provider({active: check}, async () => ({failure: null, feeds: [() => {
        check();
        if (turn.syncReceipts.feed(key) === "committed") return null;
        const grouped = new Map<string, Selection[]>();
        return {
          previousSuccessAt: null, previousPollAt: null, previousPollFailed: false, retryAt: null,
          anchors: () => [], pagination: false,
          page: provider({active: check}, async () => {
            const batch = await services.recent(family);
            const results = batch.flatMap(({workId, offers}) => {
              const rows = grouped.get(workId) ?? [];
              for (const offer of offers) rows.push(offer);
              grouped.set(workId, rows);
              return offers.map(({release}) => digest(JSON.stringify([workId, release.provider, release.id])));
            });
            return {results, count: results.length, total: results.length};
          }),
          commit() {
            turn.transaction(() => {
              check();
              const items = itemJobs(db, jobs), seeds = crossSeed(db, guard);
              const intake = {
                transaction: turn.transaction,
                itemJobs: {
                  family: items.family.bind(items), feedRequests: items.feedRequests.bind(items),
                },
                crossSeed: { reuseOwner: seeds.reuseOwner.bind(seeds) },
                releaseInbox: { retainItemOffer: inbox.retainItemOffer.bind(inbox) },
                createJob: jobs.createJob.bind(jobs),
              };
              const client = {registrations: [registration], client: {id: clientId}};
              for (const [workId, offers] of grouped) enqueueItemMatches(intake, client, workId, offers);
              turn.syncReceipts.recordFeed(key, "committed");
            });
          },
        };
      }]}));
    },
  }];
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

function readFeed(inbox: ReleaseInboxRepo, createJob: JobStore["createJob"], turn: MatchTurn,
  registration: FamilyRegistration<"book" | "movie" | "tv">) {
  const {adapter: media, formats} = registration;
  const {releaseIds, shareIdentity} = feedBatch.parse(JSON.parse(turn.job.payload_json ?? "{}"));
  const rows = entries(inbox.entries.bind(inbox), releaseIds);
  if (rows.some(e => !formats.some(format => format === e.result.mediaType))) throw new Error(`Not a ${media === "tv" ? "TV" : media} feed batch`);
  if (shareIdentity && rows.some(e => e.result.mediaType !== rows[0]!.result.mediaType)) throw new Error("Mixed feed identity batch");
  const kinds = new Map(rows.map(({id, result}) => [id, media === "book" ? "book:" + result.mediaType : media]));
  const { dispatch, checkRelease } = feedDispatch(inbox, turn, kinds);
  if (shareIdentity) dispatch.share = identity => {
    turn.transaction(() => {
      createJob({ type: "torrent_reuse_feed", idempotencyKey: "rss-identity-reuse:" + turn.job.id,
        payload: {releaseIds: rows.map(row => row.id), identity: identityReceipt.parse(identity)}, maxAttempts: 3 });
    });
  };
  return { rows, dispatch, checkRelease };
}

function feedDispatch(inbox: ReleaseInboxRepo, turn: MatchTurn, kinds: Map<number, string>) {
  const jobId = turn.job.id;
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
  };
  return { dispatch, checkRelease };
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

type FeedTarget = {
  acquisition(id: number): { id: number; job_id: number | null; decision_json: string | null } | null;
  decision(id: number, value: unknown): void;
};

function videoQueue(records: FeedTarget, read: ReleaseInboxRepo["entries"], admit: JobStore["admit"],
  turn: MatchTurn, rows: InboxEntry[], media: "movie" | "tv") {
  const offers = rows.map(({id, result}) => ({...releaseOfferFromResult(result), inboxId: id}));
  return (id: number, reason: "upgrade" | "recovery", indexes: number[], episodes?: number[], evidence?: object) =>
    turn.transaction(() => {
      const feedOffers = refreshFeedOffers({releaseInbox: { entries: read }}, media,
        indexes.map(index => offers[index]!));
      const {shared, acquisition} = admit(media === "movie"
        ? {kind: "movie", targetId: id, reason}
        : {kind: "tv", requestId: id, reason, episodes, seasons: false}).primary!;
      const row = records.acquisition(acquisition.key!)!;
      if (shared || row.job_id === null) throw new Error("Acquisition became active before RSS dispatch");
      records.decision(row.id, {
        ...(row.decision_json ? JSON.parse(row.decision_json) : {}), ...evidence, feedOffers,
      });
      return row.job_id;
    });
}

function review(db: Database, jobs: JobStore, forBook: ReturnType<typeof bookReleases>["forBook"], providers: Providers): Parameters<typeof matchBookFeed>[0]["review"] {
  const guard = jobs.writeFence(db), books = catalog(db, jobs), files = assets(db, jobs);
  const policy = retention(db, guard), config = settings(db, guard);
  const reads = {
    catalog: { claims: books.claims.bind(books) }, retention: { suspended: policy.suspended.bind(policy) },
    getJsonState: config.getJsonState.bind(config),
  };
  const project = ({id, title, author, language, identifiers, addedAt, audioStatus, ebookStatus}: import("../../app-types").LibraryBook) =>
    ({id, title, author, language, identifiers, addedAt, audioStatus, ebookStatus});
  return {
    books: () => books.listAllBooks().map(project),
    book: id => {
      const book = books.getBook(id);
      return book && project(book);
    },
    demand: (book, media) => bookDemand(reads, book, media,
      !!providers.modelProvider || !!providers.getSettings().agents.apiKey.trim()),
    facts: (book, media) => bookFeedScope(book, media, providers.getSettings().agents.editionPreference,
      forBook(book.id).filter(row => row.media_type === media),
      files.listManifestationsByBook(book.id)),
  };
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
    catalog: { getBookRow: source.catalog.getBookRow },
    movies: { target: source.movies.target },
    tv: { target: source.tv.target },
    retention: { get: source.retention.get },
    crossSeed: { hasFiles: source.crossSeed.hasFiles },
  };
  const queue = {
    ...demand, transaction: turn.transaction,
    releaseInbox: { entries: source.releaseInbox.entries },
    selections: { copy: source.selections.copy },
    crossSeed: {
      hasFiles: source.crossSeed.hasFiles,
      contentRevision: source.crossSeed.contentRevision,
      attemptsForOffer: source.crossSeed.attemptsForOffer,
      optimisticRegistration: source.crossSeed.optimisticRegistration,
      hasRegistration: source.crossSeed.hasRegistration,
      saveReceipt: source.crossSeed.saveReceipt,
      receipt: source.crossSeed.receipt,
    },
    getJobStatus: source.getJobStatus,
    createJob: (input: Parameters<Parameters<typeof queueMatchedReuse>[0]["createJob"]>[0]) => source.createJob(input),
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

type Retained = {
  dependencies: Parameters<typeof discoverCrossSeeds>[0]; input: Parameters<typeof discoverCrossSeeds>[1];
};

function workCopies(source: ReuseCommands, services: Pick<ItemServices, "client">, registration: FamilyRegistration<"ordered">,
  {sources}: Pick<ItemFamily, "sources">, turn: MatchTurn, batch: z.infer<typeof itemFeed>): Retained {
  const client = {id: services.client.id};
  const releaseInbox = { itemOffer: source.releaseInbox.itemOffer };
  const listings = seedListings(sources);
  return { dependencies: { copies: () => turn.transaction(() => admitFeedCopies({
    releaseInbox, itemJobs: {
      owned: source.itemJobs.owned,
      family: source.itemJobs.family,
      seedScope: source.itemJobs.seedScope,
    },
    crossSeed: {
      reuseOwner: source.crossSeed.reuseOwner,
      attemptsForOffer: source.crossSeed.attemptsForOffer,
      seedReceipt: source.crossSeed.seedReceipt,
      optimisticRegistration: source.crossSeed.optimisticRegistration,
      hasRegistration: source.crossSeed.hasRegistration,
      saveReceipt: source.crossSeed.saveReceipt,
    },
    getJobStatus: id => source.getJobStatus(id), createJob: input => source.createJob(input),
  }, batch, {registrations: [registration], sources:listings, client})) }, input: undefined };
}

export function workFeedEvidence(db: Database, services: Pick<ItemServices, "client">,
  registration: FamilyRegistration<"ordered">, provider: Pick<ItemFamily, "sources">, turn: MatchTurn, jobs: JobStore): Evidence<JobResult> {
  const batch = z.union([workBatch, itemFeed]).parse(JSON.parse(turn.job.payload_json!));
  const items = itemJobs(db, jobs);
  if (batch.family !== registration.family || items.family(batch.workId) !== registration.storageFamily)
    throw Error("Changed feed family");
  if (jobs.jobDedupeKey(turn.job.id) !== workMatchKey(batch)) throw Error("Changed feed match");
  if (!("itemIds" in batch))
    return evidence(discoverCrossSeeds, workCopies(reuseCommands(db, jobs), services, registration, provider, turn, batch));

  const {family, workId, itemIds, releaseIds} = batch;
  const roster = new Set(itemIds);
  const inbox = releaseInbox(db, jobs.writeFence(db));
  const kind = "items:" + digest(JSON.stringify([family, workId, itemIds]));
  const {dispatch, checkRelease} = feedDispatch(inbox, turn, new Map(releaseIds.map(id => [id, kind])));
  const read = (ids: number[]) => workFeedEntries({itemJobs: items, releaseInbox: inbox}, services, {family, workId, releaseIds: ids});
  const entries = read(releaseIds).map(({workId, source, offer: {release}}) => ({
    id: source.releaseId, workId, result: {mediaType: kind, title: release.externalId, provider: release.provider, raw: {}},
  }));
  const requests = (ids: string[]) => {
    if (!ids.length || ids.some(id => !roster.has(id))) throw Error("Foreign feed member");
    return items.feedRequests(workId, ids);
  };
  return evidence(matchWorkFeed, {input: {kind, workId, itemIds, entries}, dependencies: {
    ...dispatch, requests,
    acquire(scope, ids) {
      for (const id of ids) checkRelease(id, kind);
      if (!requests(scope.ids).some(row => Bun.deepEquals(row, scope, true) && row.items.every(item => !item.busy)))
        throw Error("Changed feed coverage");
      read(ids);
      const recent = {workId, ids: scope.ids, feed: {family, releaseIds: ids}};
      return jobs.admit({kind: "items", family, ...scope.owner, reason: "initial", recent}).primary!.acquisition.jobId;
    },
  }});
}

export function retainedFeedEvidence(db: Database, providers: Providers, registrations: readonly FamilyRegistration[],
  turn: MatchTurn, jobs: JobStore): Evidence<JobResult> {
  const source = reuseCommands(db, jobs);
  const raw = JSON.parse(turn.job.payload_json!);
  const retry = () => turn.deferProvider(60_000);
  const { releaseIds, identity } = retainedBatch.parse(raw);
  const rows = entries(source.releaseInbox.entries, releaseIds);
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
  if (!Object.hasOwn(formatJobs, media)) throw Error("Unsupported feed format");
  const registration = familyByStorage(formatJobs[media].rootId, registrations);
  if (!registration.formats.some(format => format === media)) throw Error("Mismatched feed format");
  const dependencies = bindFamily<Retained["dependencies"]>(registration, {
    movie: () => ({
      ...common, matchMovies: matchMovies(turn, providers), movie: id => movie(source, id),
      targets: () => source.movies.targets().filter(eligible).map(t => t.id),
    }),
    tv: () => ({
      ...common, matchSeries: matchSeries(turn, providers, "reuse"), series: id => series(source, id),
      targets: () => source.tv.targets().filter(eligible).map(t => t.id),
    }),
    book: () => {
      if (media !== "audio" && media !== "ebook") throw Error("Not a book feed batch");
      return {
        ...common, matchBooks: matchBooks(turn, providers),
        books: () => source.catalog.listAllBooks().filter(eligible).map(book => bookFeedTarget({book, media})),
      };
    },
    ordered: () => { throw Error("Missing retained work identity"); },
  });
  return evidence(discoverCrossSeeds, {dependencies, input});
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

export function bookFeedEvidence(db: Database, providers: Providers, registration: FamilyRegistration<"book">,
  turn: MatchTurn, jobs: JobStore): Evidence<JobResult> {
  const guard = jobs.writeFence(db), inbox = releaseInbox(db, guard);
  const history = bookReleases(db, guard);
  const { dispatch, rows, checkRelease } = readFeed(inbox, jobs.createJob.bind(jobs), turn, registration);
  return evidence(matchBookFeed, { input: rows.map(listing), dependencies: {
    ...dispatch, review: review(db, jobs, history.forBook.bind(history), providers), match: matchBooks(turn, providers),
    busy: (id, media) => jobs.bookReservations(id, [media]).length > 0,
    acquire: (bookId, media, ids, feedRoutingNote, considerUpgrade) => turn.transaction(() => {
      const kind = "book:" + media;
      for (const id of ids) checkRelease(id, kind);
      const prior = inbox.consideredEntries(kind, bookId);
      const releases = history.forBook(bookId).filter(row => row.media_type === media);
      return jobs.createJob({
        type: registration.jobs.acquire, bookId,
        payload: { bookId, media: [media], ...bookCandidates(ids, prior, releases), feedRoutingNote, considerUpgrade, forceAgent: true },
        idempotencyKey: `rss-book-acquire:${turn.job.id}:${bookId}:${media}`,
      }).id;
    }),
  }});
}

export function movieFeedEvidence(db: Database, providers: Providers, registration: FamilyRegistration<"movie">,
  turn: MatchTurn, jobs: JobStore): Evidence<JobResult> {
  const guard = jobs.writeFence(db), inbox = releaseInbox(db, guard);
  const films = movies(db, guard), health = releaseHealth(db, guard);
  const { dispatch, rows } = readFeed(inbox, jobs.createJob.bind(jobs), turn, registration);
  const queue = videoQueue({
    acquisition: films.acquisition.bind(films), decision: films.decision.bind(films),
  }, inbox.entries.bind(inbox), jobs.admit.bind(jobs), turn, rows, "movie");
  return evidence(matchMovieFeed, { input: videoFeed(rows, turn.job.id), dependencies: {
    ...dispatch, match: matchMovies(turn, providers),
    queue: (id, reason, indexes) => queue(id, reason, indexes),
    films: {
      targets: films.targets.bind(films),
      target: films.target.bind(films),
      demand: films.demand.bind(films),
      movie: films.movie.bind(films),
      repairSource: id => health.currentMovieNuke(id)?.evidence.source.id,
      busy: id => !!films.currentAcquisition(id),
    },
  }});
}

export function tvFeedEvidence(db: Database, providers: Providers, registration: FamilyRegistration<"tv">,
  turn: MatchTurn, jobs: JobStore): Evidence<JobResult> {
  const guard = jobs.writeFence(db), inbox = releaseInbox(db, guard);
  const shows = tv(db, guard), policy = retention(db, guard), config = settings(db, guard);
  const { dispatch, rows } = readFeed(inbox, jobs.createJob.bind(jobs), turn, registration);
  const queue = videoQueue({
    acquisition: shows.acquisition.bind(shows), decision: shows.decision.bind(shows),
  }, inbox.entries.bind(inbox), jobs.admit.bind(jobs), turn, rows, "tv");
  return evidence(matchTvFeed, { input: videoFeed(rows, turn.job.id), dependencies: {
    ...dispatch, match: matchSeries(turn, providers, "acquire"),
    ...(dispatch.share && { joint: matchSeries(turn, providers, "joint") }),
    queue: (id, episodes, reason, indexes, evidence) => queue(id, reason, indexes, episodes, evidence),
    series: {
      feedInventory: shows.feedInventory.bind(shows), entry: shows.entry.bind(shows),
      promotionEnabled: id => tvSeasonPackPromotionTargets({ getJsonState: config.getJsonState.bind(config) }).has(id),
      season(...args) {
        const scope = captureTvSeasonScope({retention: { get: policy.get.bind(policy) }}, ...args);
        return scope && {requestId: scope.requestId, episodes: scope.episodes, intent: scope.intent};
      },
      active: id => shows.openJobs(id).some(row => row.active),
      joined: (target, request, ids) => shows.allocate(target, request, ids).joined.length > 0,
    },
  }});
}

export function discoveryBindings(db: Database, providers: Providers, slots: () => FeedSlot[]) {
  // Declaration order is part of the persisted resume sequence. Providers
  // with the same order keep the registry's stable installation order.
  return [
    bind("indexer_feed_sync", syncIndexerFeeds, (turn, jobs) => ({
      dependencies: indexers(db, jobs, providers, turn, slots().sort((a, b) => a.order - b.order)), input: undefined,
    })),
    bind("torrent_reuse_backfill", advanceBackfill, (turn, jobs) => backfill(reuseCommands(db, jobs), providers, turn)),
  ] as const;
}
