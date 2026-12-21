import type { Database } from "bun:sqlite";
import { settings } from "../../runtime/persistence/accounts";
import { assets, bookTorrents, catalog, testRequests } from "../../runtime/persistence/books";
import { itemJobs as orderedJobs } from "../../runtime/persistence/jobs";
import { contentLoss, registrations as registrationJournal, retention as retentionStore, tvRetention } from "../../runtime/persistence/lifecycle";
import { readStewardshipInventory, readTorrentRetirementConsumers, retentionInventory, setStewardshipBindingProof } from "../../runtime/persistence/queries";
import { crossSeed, releaseHealth, reuse, trackerAnnounces, transferMetrics } from "../../runtime/persistence/transfers";
import { movies as filmStore, tv as seriesStore } from "../../runtime/persistence/video";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { JobStore } from "../../db/job-store";
import type { RegistrationJournal } from "@podible/lifecycle/registration";
import { familyIdentity, formatJobs } from "@podible/application/formats";
import { familyByStorage, linkedFamilies } from "../../media/formats";
import { managedClient, readTransmissionIdentity } from "../../media/managed-transmission";
import { TransmissionRpc } from "../../media/transmission-client";
import { storageRoots } from "../../media/managed-roots";
import { trackerRotationRoots } from "../../media/tracker-rotation";
import { processStewardshipCollection } from "../../media/torrent-stewardship-worker";
import {
  boundedStewardshipFetch, savedObservation, collectStewardship, collectionJournal, findBinding,
  observedSeedFloor, stewardshipBindingPage, verifyStewardshipDirectory, type StewardshipAdapters,
} from "../../media/torrent-stewardship";
import { checkOptimisticSeed, type CrossSeedMonitorAdapters, type SeedMonitor } from "../../media/cross-seed-monitor";
import { TorrentRetirement, type TorrentRetirementAdapters } from "../../media/torrent-retirement";
import { readRetirementEvidence } from "../../media/torrent-retirement-evidence";
import type { ItemRetirement } from "../../media/torrent-retirement-worker";
import { sealedRegistration } from "../../media/torrent-retirement-sealed";
import { guardedDaemon, retireDaemonRecord, scopedSeedClient } from "../../media/transfer-controls";
import {
  privateRetirementDaemon, daemonRemovalProof,
} from "../../media/torrent-retirement-transmission";
import { packPlayback, type PackStorage } from "../../tv/pack-retirement";
import { nextPackRetirementCandidate } from "../../tv/pack-retirement-discovery";
import { bookViewEntries } from "../../library/book-storage";
import type { ItemServices } from "../../media/item-family";
import { readMountPin, recoveryDigest } from "../../media/recovery-filesystem";
import { runRetentionCleanup } from "../../media/retention-execution";
import { freshWatch, type RetentionAdapters } from "../../media/retention-policy";
import { movieHistory, type MovieSnapshot } from "../../media/retention-service";
import { observeSeedRecords, seedReader } from "../../media/retention-seeds";
import { readPlexWatchHistory } from "../../media/plex-watch-history";
import { readSeasonPlayback, type SeasonSnapshot, type TvRetentionAdapters } from "../../media/tv-retention";
import { configuredTvCatalog } from "../../tv/catalog";
import { collectTransferMetrics, type TransferMetricsAdapters } from "../../media/transfer-metrics-collect";
import { transferSamples } from "../metrics-operation";
import { bind, provider, write } from "../binding";
import type { Turn } from "../turn";

type Cleanup = Parameters<typeof runRetentionCleanup>[0];
type CleanupTurn = Turn<"retention_cleanup">;
type Providers = {
  getSettings(): AppSettings;
  onLog?: (message: string) => void;
  itemServices?: ItemServices;
  retentionAdapters?: RetentionAdapters;
  tvRetentionAdapters?: TvRetentionAdapters;
  transferMetricsAdapters?: TransferMetricsAdapters;
  stewardshipAdapters?: StewardshipAdapters & { optimistic?: CrossSeedMonitorAdapters };
};

function inspection(turn: CleanupTurn, adapters: Omit<RetentionAdapters, "watchHistory">) {
  return {
    now: adapters.now && (() => adapters.now!()),
    observeDisk: adapters.observeDisk && provider(turn, root => adapters.observeDisk!(root)),
    reclaimableAllocation: adapters.reclaimableAllocation && provider(turn, file => adapters.reclaimableAllocation!(file)),
    seedObservation() {
      turn.active();
      const reader = seedReader(adapters.transmission);
      return { clientId: reader.clientId, observe: provider(turn, (ids: string[], deadline?: number) =>
        observeSeedRecords(reader, ids, deadline)) };
    },
    afterCheckpoint: adapters.afterCheckpoint && provider(turn, async (name: string) => { await adapters.afterCheckpoint!(name); }),
  } satisfies RetentionAdapters;
}

function publisher(turn: CleanupTurn, services: ItemServices): NonNullable<Cleanup["holdings"]["publisher"]> {
  const { client, retirement, storage } = services;
  return {
    storage: { contentRoot: storage.contentRoot, downloadRoot: storage.downloadRoot },
    ownershipTag: services.ownershipTag,
    client: { id: client.id, files: provider(turn, ref => client.files(ref)) },
    retirement: { read: provider(turn, (binding, files) => retirement.read(binding, files)) },
    submitted: provider(turn, (version, ids) => services.submitted(version, ids)),
    publish: provider(turn, (version, rows) => services.publish(version, rows)),
    verify: provider(turn, (version, rows) => services.verify(version, rows)),
    retract: provider(turn, (version, ids) => services.retract(version, ids)),
  };
}

function cleanup(db: Database, jobs: JobStore, providers: Providers, turn: CleanupTurn): Cleanup {
  const movies = providers.retentionAdapters ?? {}, tv = providers.tvRetentionAdapters ?? {};
  const guard = jobs.writeFence(db);
  const retention = retentionStore(db, guard), { removals, journal } = retention;
  const itemJobs = orderedJobs(db, jobs), config = settings(db, guard);
  const films = filmStore(db, guard), series = seriesStore(db, guard), policy = tvRetention(db, guard);
  const books = catalog(db, jobs), files = assets(db, jobs), tests = testRequests(db, jobs);
  const metrics = transferMetrics(db, jobs), loss = contentLoss(db, jobs);
  const seasons = tv.repository ?? policy;
  const job = turn.job.id, active = () => turn.active();
  const reservations = () => removals.forJob(job);
  const mountPin = (root: string) => readMountPin({ getJsonState: config.getJsonState.bind(config) }, root);
  function owned(id: string) {
    const rows = reservations();
    if (rows.length !== 1 || rows[0]?.id !== id) throw Error("Eviction does not belong to this job");
    return id;
  }
  const readMovie = (): MovieSnapshot | null => {
    const settings = config.readSettings();
    if (!settings) return null;
    const { managedRoot, plexViewPath } = settings.movies;
    return {
      digest: recoveryDigest(settings), retention: { minimumFreeBytes: settings.retention.minimumFreeBytes },
      movies: { managedRoot, plexViewPath, digest: recoveryDigest(settings.movies),
        history: provider(turn, (identity, fresh) => movieHistory(settings.movies,
          movies.watchHistory ? input => movies.watchHistory!(input) : fresh ? freshWatch : readPlexWatchHistory, identity, fresh)) },
    };
  };
  const readSeason = (): SeasonSnapshot | null => {
    const settings = config.readSettings();
    if (!settings) return null;
    const { managedRoot, plexViewPath, plexSectionId } = settings.tv;
    return {
      digest: recoveryDigest(settings), tv: { managedRoot, plexViewPath, plexSectionId },
      resolve: provider(turn, async id => {
        const catalog = tv.catalog === undefined ? configuredTvCatalog(settings) : tv.catalog;
        if (!catalog) throw Error("Authoritative season membership unavailable");
        return catalog.resolve(id);
      }),
      history: provider(turn, ({ tvdbId, episodes }) => {
        const input = { tvdbId, episodes, plexSectionId, plexUrl: settings.movies.plexUrl, plexToken: settings.movies.plexToken };
        return tv.watchHistory ? tv.watchHistory(input) : readSeasonPlayback(input);
      }),
    };
  };
  const registrations = providers.itemServices?.registrations ?? linkedFamilies.descriptors;
  const cursorKey = (family?: string) => family ? "pressure-family:" + family : "book-pressure-cursor";
  return {
    registrations: registrations.map(entry => familyIdentity(familyByStorage(entry.storageFamily,registrations))),
    movies: inspection(turn, movies),
    tv: {
      ...inspection(turn, tv), maxHashBytes: tv.maxHashBytes, timeoutMs: tv.timeoutMs,
      readInventory: tv.readInventory && (scope => tv.readInventory!(scope)),
      membership: tv.membership && provider(turn, (work, scope) => tv.membership!(work, scope)),
      onHashBytes: tv.onHashBytes && ((name, bytes) => tv.onHashBytes!(name, bytes)),
    },
    journal: {
      active, reservations,
      pressure() {
        const settings = config.readSettings();
        if (!settings) return null;
        const digest = recoveryDigest(settings);
        return { minimumFreeBytes: settings.retention.minimumFreeBytes, unchanged: () => recoveryDigest(config.readSettings()) === digest };
      },
      unfinishedOn: device => retention.unfinishedOn(device),
      evidence: () => metrics.pressureEvidence(),
      disk: (key, read) => turn.maintenance.disk(key, read),
      proof: (key, read) => turn.maintenance.proof(key, read),
      restoreFence: effect => turn.transaction(() => { effect(); }),
      observe: write(turn, retention.observe.bind(retention)),
      finish: (id, result) => turn.transaction(() => removals.finish(owned(id), result)),
    },
    films: {
      active, testing: id => !!tests.get("movie", id),
      reserveFilm(plan) { retention.queueEviction(plan, () => job); },
      cursor: () => config.getJsonState("retention-pressure-cursor"),
      advanceCursor: next => turn.transaction(() => config.setJsonState("retention-pressure-cursor", next)),
      repo: {
        readSettings: readMovie, mountPin,
        contentLoss: { fileIds: loss.fileIds.bind(loss) },
        movies: {
          targets: films.targets.bind(films),
          target: films.target.bind(films),
          movie: films.movie.bind(films),
          version: films.version.bind(films),
          publications: films.publications.bind(films),
          activeRequestCount: films.activeRequestCount.bind(films),
          hasTargets: films.hasTargets.bind(films),
        },
        retentionInventory: retentionInventory(db),
        retention: {
          get: retention.get.bind(retention),
          lastRequestAt: retention.lastRequestAt.bind(retention),
          retiredFileIds: retention.retiredFileIds.bind(retention),
          seedDownloads: retention.seedDownloads.bind(retention),
          eviction: id => retention.eviction(owned(id)),
          reconcileDemand: id => retention.reconcileDemand(owned(id)),
          assertEviction: id => retention.assertEviction(owned(id)),
          withEvictionFence: (id, effect) => retention.withEvictionFence(owned(id), effect),
          restoreMovie: (plan, present) => turn.transaction(() => { owned(plan.id); return retention.restoreMovie(plan, present); }),
        },
      },
    },
    seasons: {
      active, testing: id => !!tests.get("tv", id),
      pressureId: () => turn.maintenance.id("pressure"),
      cursor: () => config.getJsonState("tv-retention-pressure-cursor"),
      advanceCursor: next => turn.transaction(() => config.setJsonState("tv-retention-pressure-cursor", next)),
      repo: {
        readSettings: readSeason, mountPin,
        tv: {
          target: series.target.bind(series),
          hasTargets: series.hasTargets.bind(series),
          episodeClaims: series.episodeClaims.bind(series),
          publicationViewRows: series.publicationViewRows.bind(series),
        },
        retention: { get: retention.get.bind(retention) },
        tvRetention: {
          inventory: seasons.inventory.bind(seasons),
          selected: seasons.selected.bind(seasons),
          demandChanged: seasons.demandChanged.bind(seasons),
          eviction: seasons.eviction.bind(seasons),
          pressureCandidates: (id, number) => policy.pressureCandidates(id, number),
          queue: plan => turn.transaction(() => seasons.queue(plan, () => job)),
          assert: id => seasons.assert(owned(id)),
          withFence: (id, effect) => seasons.withFence(owned(id), effect),
          restoreSelection: (plan, ids) => turn.transaction(() => { owned(plan.id); return seasons.restoreSelection(plan, ids); }),
        },
      },
    },
    holdings: {
      active, libraryRoot: () => providers.getSettings().libraryRoot,
      bookEntries: root => bookViewEntries({
        catalog: { listAllBooks: books.listAllBooks.bind(books) }, assets: {
          listAssetsByBook: files.listAssetsByBook.bind(files),
          getAssetFiles: files.getAssetFiles.bind(files),
        },
      }, root),
      testingBook: id => !!tests.get("book", id),
      publisher: providers.itemServices && publisher(turn, providers.itemServices),
      reserveHolding(plan, selections, verify) {
        retention.reserveRemoval(plan, { namespace: "item", id: plan.item }, plan.intentRevision - 1,
          () => job, { selections, verify });
      },
      cursor: family => config.getJsonState(cursorKey(family)),
      advanceCursor: (family, next) => turn.transaction(() => config.setJsonState(cursorKey(family), next)),
      retention: {
        get: retention.get.bind(retention),
        holding: retention.holding.bind(retention),
        publishedVersions: retention.publishedVersions.bind(retention),
        removalFence: retention.removalFence.bind(retention),
        observe: write(turn, retention.observe.bind(retention)),
        removals: { read: (id, schema, key) => removals.read(owned(id), schema, key) },
        journal: { bookBusy: journal.bookBusy.bind(journal),
        selection: journal.selection.bind(journal),
        editions: journal.editions.bind(journal), restore: write(turn, journal.restore.bind(journal)) },
      },
      versionFiles: itemJobs.versionFiles.bind(itemJobs),
      usage: itemJobs.store.usage.bind(itemJobs.store),
    },
  };
}

type Collection = NonNullable<Parameters<typeof processStewardshipCollection>[0]["collection"]>;
type StewardshipTurn = Turn<"torrent_stewardship_collect">;
type SeedCheck = Parameters<typeof checkOptimisticSeed>[0];

function stewardshipCommands(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  const config = settings(db, guard);
  const holds = registrationJournal(db, guard);
  const announces = trackerAnnounces(db, guard);
  const tests = testRequests(db, jobs);
  const items = orderedJobs(db, jobs);
  const retirement = items.retirement;
  const seeds = crossSeed(db, guard);
  const health = releaseHealth(db, guard);
  const books = catalog(db, jobs);
  const torrents = bookTorrents(db, guard);
  const films = filmStore(db, guard);
  const series = seriesStore(db, guard);
  const policy = retentionStore(db, guard);
  return {
    jobDedupeKey: jobs.jobDedupeKey.bind(jobs), getJobStatus: jobs.getJobStatus.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    getJsonState: config.getJsonState.bind(config), setJsonState: config.setJsonState.bind(config),
    readSettings: config.readSettings.bind(config),
    registrations: {
      state: holds.state.bind(holds), review: holds.review.bind(holds), intent: holds.intent.bind(holds),
      pendingIntents: holds.pendingIntents.bind(holds), bindingOperation: holds.bindingOperation.bind(holds),
      claim: holds.claim.bind(holds), finish: holds.finish.bind(holds), plan: holds.plan.bind(holds),
      advance: holds.advance.bind(holds),
    },
    trackerAnnounces: {
      pendingProvider: announces.pendingProvider.bind(announces), defer: announces.defer.bind(announces),
      reconcile: announces.reconcile.bind(announces),
    },
    testRequests: {
      pending: tests.pending.bind(tests), inventory: tests.inventory.bind(tests),
      release: tests.release.bind(tests), finish: tests.finish.bind(tests), withdraw: tests.withdraw.bind(tests),
      historicalLinks: tests.historicalLinks.bind(tests),
    },
    itemJobs: {
      registrationFiles: items.registrationFiles.bind(items),
      retirement: { page: retirement.page.bind(retirement) },
    },
    crossSeed: {
      optimisticRegistrations: seeds.optimisticRegistrations.bind(seeds),
      seedReceipt: seeds.seedReceipt.bind(seeds), optimisticRegistration: seeds.optimisticRegistration.bind(seeds),
      receipt: seeds.receipt.bind(seeds), ownsOptimisticRegistration: seeds.ownsOptimisticRegistration.bind(seeds),
      isIncompatible: seeds.isIncompatible.bind(seeds),
      completeOptimisticRemoval: seeds.completeOptimisticRemoval.bind(seeds),
      markIncompatible: seeds.markIncompatible.bind(seeds),
      tvLayoutCoverageCandidates: seeds.tvLayoutCoverageCandidates.bind(seeds),
      registrationOwner: seeds.registrationOwner.bind(seeds),
      recordTvLayoutCoverage: seeds.recordTvLayoutCoverage.bind(seeds),
    },
    releaseHealth: {
      isOfferBlocked: health.isOfferBlocked.bind(health),
      isContentFileBlocked: health.isContentFileBlocked.bind(health),
      isLibraryFileBlocked: health.isLibraryFileBlocked.bind(health),
    },
    catalog: {
      deleteBook: books.deleteBook.bind(books),
    },
    bookTorrents: {
      get: torrents.get.bind(torrents),
    },
    movies: {
      torrent: films.torrent.bind(films), target: films.target.bind(films),
      withdrawRequest: films.withdrawRequest.bind(films),
    },
    tv: {
      target: series.target.bind(series), withdrawRequest: series.withdrawRequest.bind(series),
      packRetirementNomination: series.packRetirementNomination.bind(series),
      publicationAcquisitionId: series.publicationAcquisitionId.bind(series),
      requestById: series.requestById.bind(series), wantedEpisodeIds: series.wantedEpisodeIds.bind(series),
      entry: series.entry.bind(series), activeEpisodes: series.activeEpisodes.bind(series),
      version: series.version.bind(series), acquisition: series.acquisition.bind(series),
      downloadBindings: series.downloadBindings.bind(series),
      versionDownloads: series.versionDownloads.bind(series),
    },
    retention: {
      get: policy.get.bind(policy), evict: policy.evict.bind(policy),
    },
    readTorrentRetirementConsumers: readTorrentRetirementConsumers(db),
    readStewardshipInventory: readStewardshipInventory(db),
    reuseTorrent: reuse(db, jobs).reuseTorrent,
    setStewardshipBindingProof: setStewardshipBindingProof(db, jobs),
  };
}
type StewardshipCommands = ReturnType<typeof stewardshipCommands>;

export function bindItemRetirement(db: Database, jobs: JobStore, services: ItemServices | undefined, check: () => void): ItemRetirement {
  const guard = jobs.writeFence(db);
  const ordered = orderedJobs(db, jobs), store = ordered.retirement;
  const holds = registrationJournal(db, guard), seeds = crossSeed(db, guard);
  const active = () => check();
  const items = {
    active,
    workFamily: store.workFamily.bind(store), reviews: store.reviews.bind(store),
    busy: (ref: Parameters<RegistrationJournal["review"]>[0]) => holds.review(ref).status !== "idle",
    available: () => holds.pending().length < 5,
  };
  if (!services?.retirement) return items;
  const { storage, ownershipTag, client, families } = services;
  const daemon = guardedDaemon(services.retirement, active);
  const inventory = {
    assertOperationActive: active,
    repo: {
      itemJobs: { registrationFiles: ordered.registrationFiles.bind(ordered), retirement: {
        seedOnly: store.seedOnly.bind(store),
        removal: store.removal.bind(store),
      } },
      crossSeed: {
        registrationOwner: seeds.registrationOwner.bind(seeds),
        optimisticRegistration: seeds.optimisticRegistration.bind(seeds),
        ownsOptimisticRegistration: seeds.ownsOptimisticRegistration.bind(seeds),
      },
      reuseTorrent: reuse(db, jobs).reuseTorrent,
    },
  };
  const layout = {
    client: { id: client.id }, ownershipTag,
    storage: { contentRoot: storage.contentRoot, downloadRoot: storage.downloadRoot },
  };
  return {
    ...items,
    sealed: {
      registered: family => families.filter(f => f.family === family).length === 1,
      unfinished: store.unfinished.bind(store),
      retire(workId, transfer, operationId) {
        active();
        const { binding, ...evidence } = sealedRegistration(inventory, layout, workId, transfer, operationId);
        return retireDaemonRecord(daemon, binding, { ...evidence, active });
      },
    },
  };
}

function retirementReview(source: StewardshipCommands, turn: StewardshipTurn, active: () => void,
  overrides: TorrentRetirementAdapters, now: () => number) {
  let client = overrides.daemon;
  if (client === undefined) try { client = privateRetirementDaemon(); } catch { return; }
  if (!client) return;
  const daemon = guardedDaemon(client, active);
  const { registrations, tv } = source;
  const inventory = {
    transaction: turn.transaction.bind(turn),
    readTorrentRetirementConsumers: source.readTorrentRetirementConsumers,
    getJobStatus: source.getJobStatus,
    readStewardshipInventory: source.readStewardshipInventory,
    reuseTorrent: source.reuseTorrent,
    readSettings(): PackStorage | null {
      const settings = source.readSettings();
      if (!settings) return null;
      const roots = storageRoots(settings);
      return {
        libraryRoot: roots.libraryRoot, movies: roots.movies,
        tv: { managedRoot: roots.tv.managedRoot, plexViewPath: settings.tv.plexViewPath },
        playback: packPlayback({ url: settings.movies.plexUrl, token: settings.movies.plexToken, sectionId: settings.tv.plexSectionId }),
      };
    },
    evidence: (key: string) => readRetirementEvidence(source, key),
    history: (binding: Parameters<typeof savedObservation>[1]) => savedObservation(source, binding),
    mountPin: (root: string) => readMountPin(source, root),
    bookTorrents: { get: source.bookTorrents.get },
    movies: { torrent: source.movies.torrent },
    testRequests: { historicalLinks: source.testRequests.historicalLinks },
    tv: {
      packRetirementNomination: tv.packRetirementNomination,
      target: tv.target,
      publicationAcquisitionId: tv.publicationAcquisitionId,
      requestById: tv.requestById,
      wantedEpisodeIds: tv.wantedEpisodeIds,
      entry: tv.entry,
      activeEpisodes: tv.activeEpisodes,
      version: tv.version,
      acquisition: tv.acquisition,
      downloadBindings: tv.downloadBindings,
      versionDownloads: tv.versionDownloads,
    },
    retention: { get: source.retention.get },
    crossSeed: { registrationOwner: source.crossSeed.registrationOwner },
    registrations: {
      state: registrations.state,
      review: registrations.review,
      intent: registrations.intent,
      pendingIntents: registrations.pendingIntents,
      bindingOperation: registrations.bindingOperation,
      claim: write(turn, registrations.claim),
      finish: write(turn, registrations.finish),
      plan: write<RegistrationJournal["plan"]>(turn, registrations.plan),
      advance: write<RegistrationJournal["advance"]>(turn, registrations.advance),
    },
  };
  const service = new TorrentRetirement(inventory, {
    daemon, now,
    fence: overrides.fence && {
      inspect: overrides.fence.inspect.bind(overrides.fence),
      assert: overrides.fence.assert.bind(overrides.fence),
      claim: overrides.fence.claim.bind(overrides.fence),
      finish: overrides.fence.finish.bind(overrides.fence),
    },
    packLibrary: overrides.packLibrary && { verify: provider(turn, (entry, files) => overrides.packLibrary!.verify(entry, files)) },
    readIdentityDigest: overrides.readIdentityDigest && (() => overrides.readIdentityDigest!()),
    afterCheckpoint: overrides.afterCheckpoint && provider(turn, stage => overrides.afterCheckpoint!(stage)),
  });
  return { daemon, service, inventory };
}

function sweep(source: StewardshipCommands, turn: StewardshipTurn, active: () => void, log: (message: string) => void,
  review: ReturnType<typeof retirementReview>, now: () => number): Collection["sweep"] {
  const tests = source.testRequests;
  const key = "retirement-work-cursor";
  return {
    log,
    page: () => source.itemJobs.retirement.page(source.getJsonState<string>(key) ?? ""),
    saveCursor: next => turn.transaction(() => source.setJsonState(key, next)),
    tests: {
      pending: tests.pending, inventory: tests.inventory,
      release: write(turn, tests.release), finish: write(turn, tests.finish),
      transaction: effect => turn.transaction(() => { effect(); }),
      withdraw: (test, rows) => turn.transaction(() => tests.withdraw({
        transaction: turn.transaction.bind(turn),
        catalog: { deleteBook: source.catalog.deleteBook },
        retention: { get: source.retention.get, evict: source.retention.evict },
        movies: { target: source.movies.target, withdrawRequest: source.movies.withdrawRequest },
        tv: { target: source.tv.target, withdrawRequest: source.tv.withdrawRequest },
        createJob: input => {
          const expected = test.kind === "book" ? "reconcile" : test.kind + "_reconcile";
          if (input.type !== expected) throw Error("Unrelated withdrawal job");
          return source.createJob({ type: input.type, payload: test.kind === "book" ? { bookViewOnly: true } : {} });
        },
      }, test, rows)),
    },
    candidates: review && {
      pending: () => review.service.pending(),
      retired: ref => source.registrations.review(ref).status === "retired",
      seedFloor: binding => observedSeedFloor(review.inventory, binding),
      async observe(binding) {
        await verifyStewardshipDirectory(review.inventory, binding);
        active();
        return daemonRemovalProof(binding, await review.daemon.read(binding), now());
      },
      pack: () => nextPackRetirementCandidate({
        transaction: turn.transaction.bind(turn),
        readStewardshipInventory: source.readStewardshipInventory,
        getJsonState: source.getJsonState,
        setJsonState: source.setJsonState,
        tv: { packRetirementNomination: source.tv.packRetirementNomination },
      }, review.daemon.clientId),
      bindings: batch => stewardshipBindingPage(review.inventory, batch.source, batch.offset, 50, review.daemon.clientId).bindings,
    },
  };
}

function monitor(source: StewardshipCommands, services: Providers, turn: StewardshipTurn,
  active: () => void, log: (message: string) => void): SeedMonitor {
  const key = "cross-seed:optimistic-monitor-cursor", records = source.crossSeed;
  const inspection: Omit<SeedCheck, "receipt" | "client"> = {
    active, log,
    roots: () => storageRoots(services.getSettings()),
    itemDownloads: services.itemServices?.storage.downloadRoot,
    getJobStatus: source.getJobStatus, reuseTorrent: source.reuseTorrent,
    registrationFiles: source.itemJobs.registrationFiles,
    releaseHealth: {
      isOfferBlocked: source.releaseHealth.isOfferBlocked,
      isContentFileBlocked: source.releaseHealth.isContentFileBlocked,
      isLibraryFileBlocked: source.releaseHealth.isLibraryFileBlocked,
    },
    crossSeed: {
      optimisticRegistration: records.optimisticRegistration,
      receipt: records.receipt,
      ownsOptimisticRegistration: records.ownsOptimisticRegistration,
      isIncompatible: records.isIncompatible,
      completeOptimisticRemoval: write(turn, records.completeOptimisticRemoval),
      markIncompatible: write(turn, records.markIncompatible),
    },
  };
  return {
    active,
    cursor: () => source.getJsonState<string>(key) ?? "",
    saveCursor: next => turn.transaction(() => source.setJsonState(key, next)),
    batch: (cursor, limit) => records.optimisticRegistrations(Math.min(25, limit), cursor).map(({ operationId, ref, location }) => ({
      operationId, clientId: ref.clientId, infoHash: ref.nativeId,
      check: () => checkOptimisticSeed({
        ...inspection,
        client: provider({ active }, async (scope, downloads) => {
          const client = scope
            ? await (services.stewardshipAdapters?.optimistic?.client?.(scope) ?? managedClient(formatJobs[scope.media].rootId, downloads))
            : services.itemServices?.client;
          if (!client) throw Error("Seed client not configured");
          return scopedSeedClient(client, { ref, location }, active, "monitor");
        }),
        receipt() {
          const receipt = records.seedReceipt(operationId);
          if (!receipt) return null;
          const { jobId, command } = receipt;
          return { jobId, source: "scope" in command ? { scope: command.scope } : { transferId: command.offer.transfer.id } };
        },
      }, operationId),
    })),
  };
}

function collection(source: StewardshipCommands, services: Providers, turn: StewardshipTurn,
  active: () => void, operationId: string | undefined, review: ReturnType<typeof retirementReview>, now: () => number): Collection {
  const adapters = services.stewardshipAdapters;
  const log = (message: string) => services.onLog?.(message);
  const announces = source.trackerAnnounces, pending = announces.pendingProvider();
  const coverageKey = "cross-seed:tv-layout-coverage-cursor";
  const journal = collectionJournal({
    transaction: turn.transaction.bind(turn),
    readStewardshipInventory: source.readStewardshipInventory, getJsonState: source.getJsonState,
    setJsonState: write(turn, source.setJsonState),
    setStewardshipBindingProof: write(turn, source.setStewardshipBindingProof),
    readSettings() {
      const settings = source.readSettings();
      return settings && storageRoots(settings);
    },
  });
  const connection = adapters?.connection;
  return {
    log,
    rotation: pending ? {
      defer: () => turn.transaction(() => announces.defer(pending)),
      reconcile: provider(turn, async () => {
        const identity = readTransmissionIdentity();
        const rpc = new TransmissionRpc({ url: "http://127.0.0.1:9091/transmission/rpc", username: identity.username,
          password: identity.password, timeoutMs: 5000, fetcher: boundedStewardshipFetch });
        const result = await announces.reconcile(pending, {
          rpc: { call: provider(turn, (method, args) => rpc.call(method, args)) },
          clientId: `transmission:${identity.id}`, roots: trackerRotationRoots(services.getSettings()),
        });
        return result && { cached: result.cached, registered: result.registered };
      }),
    } : undefined,
    collect: () => collectStewardship(journal, {
      assertActive: active, now: adapters?.now && (() => adapters.now!()), deadlineMs: adapters?.deadlineMs,
      connection: connection && { clientId: connection.clientId, get: provider(turn, (ids, fields) => connection.get(ids, fields)) },
    }, { operationId: operationId ?? turn.maintenance.id("collect") }),
    sweep: sweep(source, turn, active, log, review, now),
    monitor: monitor(source, services, turn, active, log),
    coverage: {
      active,
      tvRoot: () => services.getSettings().tv.managedRoot,
      cursor: () => source.getJsonState<string>(coverageKey) ?? "",
      saveCursor: next => turn.transaction(() => source.setJsonState(coverageKey, next)),
      crossSeed: {
        tvLayoutCoverageCandidates: source.crossSeed.tvLayoutCoverageCandidates,
        registrationOwner: source.crossSeed.registrationOwner,
        recordTvLayoutCoverage: write(turn, source.crossSeed.recordTvLayoutCoverage),
      },
    },
  };
}

function stewardship(db: Database, jobs: JobStore, services: Providers, turn: StewardshipTurn): {
  dependencies: Parameters<typeof processStewardshipCollection>[0];
  input: Parameters<typeof processStewardshipCollection>[1];
} {
  const source = stewardshipCommands(db, jobs);
  const key = source.jobDedupeKey(turn.job.id) ?? "";
  const { operationId } = z.strictObject({ operationId: z.string().uuid().optional() }).parse(JSON.parse(turn.job.payload_json ?? "{}"));
  const wake = key.startsWith("retirement:");
  const prefix = "retirement:" + operationId + ":";
  if (wake && (!operationId || !key.startsWith(prefix) || key.length === prefix.length)) throw Error("Invalid retirement wake");
  const adapters = services.stewardshipAdapters;
  const active = () => { turn.active(); if (!wake) adapters?.assertActive?.(); };
  active();
  const overrides = adapters?.retirement ?? {};
  const now = () => overrides.now?.() ?? Date.now();
  const review = retirementReview(source, turn, active, overrides, now);
  const retirement: Parameters<typeof processStewardshipCollection>[0]["retirement"] = {
    ...bindItemRetirement(db, jobs, services.itemServices, active), now,
    reserve: name => turn.maintenance.reserve(name, 2),
    managed: review && {
      clientId: review.daemon.clientId,
      find: locator => findBinding(review.inventory, locator),
      eligible: (binding, at) => review.service.reviewOrphan(binding, at).eligible,
      retire: operation => review.service.execute({ active, key: turn.maintenance.key }, { id: turn.job.id }, operation),
    },
  };
  if (wake) return { dependencies: { retirement }, input: { id: operationId!, workId: key.slice(prefix.length), stage: turn.stage } };
  return { dependencies: { retirement, collection: collection(source, services, turn, active, operationId, review, now) }, input: undefined };
}

export function bindings(db: Database, providers: Providers) {
  return [
    bind("torrent_stewardship_collect", processStewardshipCollection, (turn, jobs) => stewardship(db, jobs, providers, turn)),
    bind("retention_cleanup", runRetentionCleanup, (turn, jobs) => ({
      dependencies: cleanup(db, jobs, providers, turn),
      input: { id: turn.job.id, ...z.strictObject({ evictionId: z.string().uuid().optional() }).parse(JSON.parse(turn.job.payload_json ?? "{}")) },
    })),
    bind("torrent_metrics_collect", collectTransferMetrics, (turn, jobs) => ({
      dependencies: transferSamples(db, jobs, turn.active, providers.transferMetricsAdapters), input: undefined,
    })),
  ] as const;
}
