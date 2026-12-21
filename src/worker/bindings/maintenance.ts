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
import { viewReads } from "./library";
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
import { bind, methods, provider, write, writes } from "../binding";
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

export function itemStorage({contentRoot, downloadRoot}: ItemServices["storage"]) {
  return {contentRoot, downloadRoot};
}

function publisher(turn: CleanupTurn, services: ItemServices): NonNullable<Cleanup["holdings"]["publisher"]> {
  const { client, retirement, storage } = services;
  return {
    storage: itemStorage(storage),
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
  const {active, job: {id: job}} = turn;
  const reservations = () => removals.forJob(job);
  const state = methods(config, "getJsonState");
  const mountPin = (root: string) => readMountPin(state, root);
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
      ...methods(turn.maintenance, "disk", "proof"),
      restoreFence: effect => turn.transaction(() => { effect(); }),
      ...writes(turn, retention, "observe"),
      finish: (id, result) => turn.transaction(() => removals.finish(owned(id), result)),
    },
    films: {
      active, testing: id => !!tests.get("movie", id),
      reserveFilm(plan) { retention.queueEviction(plan, () => job); },
      cursor: () => config.getJsonState("retention-pressure-cursor"),
      advanceCursor: next => turn.transaction(() => config.setJsonState("retention-pressure-cursor", next)),
      repo: {
        readSettings: readMovie, mountPin,
        contentLoss: methods(loss, "fileIds"),
        movies: methods(films, "targets", "target", "movie", "version", "publications", "activeRequestCount", "hasTargets"),
        retentionInventory: retentionInventory(db),
        retention: {
          ...methods(retention, "get", "lastRequestAt", "retiredFileIds", "seedDownloads"),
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
        tv: methods(series, "target", "hasTargets", "episodeClaims", "publicationViewRows"),
        retention: methods(retention, "get"),
        tvRetention: {
          ...methods(seasons, "inventory", "selected", "demandChanged", "eviction"),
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
      bookEntries: root => bookViewEntries(viewReads(books, files), root),
      testingBook: id => !!tests.get("book", id),
      publisher: providers.itemServices && publisher(turn, providers.itemServices),
      reserveHolding(plan, selections, verify) {
        retention.reserveRemoval(plan, { namespace: "item", id: plan.item }, plan.intentRevision - 1,
          () => job, { selections, verify });
      },
      cursor: family => config.getJsonState(cursorKey(family)),
      advanceCursor: (family, next) => turn.transaction(() => config.setJsonState(cursorKey(family), next)),
      retention: {
        ...methods(retention, "get", "holding", "publishedVersions", "removalFence"),
        ...writes(turn, retention, "observe"),
        removals: { read: (id, schema, key) => removals.read(owned(id), schema, key) },
        journal: {...methods(journal, "bookBusy", "selection", "editions"), ...writes(turn, journal, "restore")},
      },
      versionFiles: itemJobs.versionFiles.bind(itemJobs),
      usage: itemJobs.store.usage.bind(itemJobs.store),
    },
  };
}

type Collection = NonNullable<Parameters<typeof processStewardshipCollection>[0]["collection"]>;
type StewardshipTurn = Turn<"torrent_stewardship_collect">;
type SeedCheck = Parameters<typeof checkOptimisticSeed>[0];

// A stewardship pass can visit all installed works. A lifecycle request can
// only reconcile its own work and a previously dispatched removal for it.
export function bindItemRetirement(db: Database, jobs: JobStore, services: ItemServices | undefined,
  active: () => void, scope: {workId: string; id: string; family: string} | "stewardship"): ItemRetirement {
  const guard = jobs.writeFence(db);
  const ordered = orderedJobs(db, jobs), store = ordered.retirement;
  const holds = registrationJournal(db, guard);
  function checked(work: string) {
    if (scope !== "stewardship") {
      active();
      if (work !== scope.workId) throw Error("Retirement work changed");
    }
    return work;
  }
  const items: ItemRetirement = {
    active,
    workFamily: work => store.workFamily(checked(work)),
    reviews: work => store.reviews(checked(work)),
    busy: ref => holds.review(ref).status !== "idle",
    available: () => holds.pending().length < 5,
  };
  if (!services?.retirement) return items;
  const { storage, ownershipTag, client, families } = services;
  const daemon = guardedDaemon(services.retirement, active);
  const inventory = {
    assertOperationActive: active,
    repo: {
      itemJobs: { ...methods(ordered, "registrationFiles"), retirement: methods(store, "seedOnly", "removal") },
      crossSeed: methods(crossSeed(db, guard), "registrationOwner", "optimisticRegistration", "ownsOptimisticRegistration"),
      reuseTorrent: reuse(db, jobs).reuseTorrent,
    },
  };
  const layout = {
    client: { id: client.id }, ownershipTag,
    storage: itemStorage(storage),
  };
  return {
    ...items,
    sealed: {
      registered: family => (scope === "stewardship" || scope.family === family) &&
        families.filter(f => f.family === family).length === 1,
      unfinished: () => store.unfinished().filter(row => scope === "stewardship" || row.workId === scope.workId),
      retire(workId, transfer, operationId) {
        checked(workId);
        if (scope !== "stewardship" && operationId !== scope.id && !store.unfinished().some(row =>
          row.workId === workId && row.operationId === operationId && row.transfer.id === transfer.id))
          throw Error("Unknown retirement command");
        active();
        const { binding, ...evidence } = sealedRegistration(inventory, layout, workId, transfer, operationId);
        return retireDaemonRecord(daemon, binding, { ...evidence, active });
      },
    },
  };
}

function retirementReview(db: Database, jobs: JobStore, turn: StewardshipTurn, active: () => void,
  overrides: TorrentRetirementAdapters, now: () => number) {
  let client = overrides.daemon;
  if (client === undefined) try { client = privateRetirementDaemon(); } catch { return; }
  if (!client) return;
  const daemon = guardedDaemon(client, active);
  const guard = jobs.writeFence(db);
  const config = settings(db, guard);
  const state = methods(config, "getJsonState");
  const holds = registrationJournal(db, guard);
  const inventory = {
    transaction: turn.transaction,
    readTorrentRetirementConsumers: readTorrentRetirementConsumers(db),
    ...methods(jobs, "getJobStatus"),
    readStewardshipInventory: readStewardshipInventory(db),
    reuseTorrent: reuse(db, jobs).reuseTorrent,
    readSettings(): PackStorage | null {
      const settings = config.readSettings();
      if (!settings) return null;
      const roots = storageRoots(settings);
      return {
        libraryRoot: roots.libraryRoot, movies: roots.movies,
        tv: { managedRoot: roots.tv.managedRoot, plexViewPath: settings.tv.plexViewPath },
        playback: packPlayback({ url: settings.movies.plexUrl, token: settings.movies.plexToken, sectionId: settings.tv.plexSectionId }),
      };
    },
    evidence: (key: string) => readRetirementEvidence(state, key),
    history: (binding: Parameters<typeof savedObservation>[1]) => savedObservation(state, binding),
    mountPin: (root: string) => readMountPin(state, root),
    bookTorrents: methods(bookTorrents(db, guard), "get"),
    movies: methods(filmStore(db, guard), "torrent"),
    testRequests: methods(testRequests(db, jobs), "historicalLinks"),
    tv: methods(seriesStore(db, guard), "packRetirementNomination", "target", "publicationAcquisitionId",
      "requestById", "wantedEpisodeIds", "entry", "activeEpisodes", "version", "acquisition", "downloadBindings", "versionDownloads"),
    retention: methods(retentionStore(db, guard), "get"),
    crossSeed: methods(crossSeed(db, guard), "registrationOwner"),
    registrations: {
      ...methods(holds, "state", "review", "intent", "pendingIntents", "bindingOperation"),
      ...writes(turn, holds, "claim", "finish", "plan", "advance"),
    },
  };
  const service = new TorrentRetirement(inventory, {
    daemon, now,
    fence: overrides.fence && methods(overrides.fence, "inspect", "assert", "claim", "finish"),
    packLibrary: overrides.packLibrary && { verify: provider(turn, (entry, files) => overrides.packLibrary!.verify(entry, files)) },
    readIdentityDigest: overrides.readIdentityDigest && (() => overrides.readIdentityDigest!()),
    afterCheckpoint: overrides.afterCheckpoint && provider(turn, stage => overrides.afterCheckpoint!(stage)),
  });
  return { daemon, service, inventory };
}

function collection(db: Database, jobs: JobStore, services: Providers, turn: StewardshipTurn,
  active: () => void, operationId: string | undefined, review: ReturnType<typeof retirementReview>, now: () => number): Collection {
  const adapters = services.stewardshipAdapters;
  const log = (message: string) => services.onLog?.(message);
  const guard = jobs.writeFence(db);
  const config = settings(db, guard);
  const records = crossSeed(db, guard);
  const items = orderedJobs(db, jobs);
  const announces = trackerAnnounces(db, guard);
  const pending = announces.pendingProvider();
  const inventory = review?.inventory.readStewardshipInventory ?? readStewardshipInventory(db);
  function position(key: string) {
    return {
      cursor: () => config.getJsonState<string>(key) ?? "",
      saveCursor: (next: string) => turn.transaction(() => config.setJsonState(key, next)),
    };
  }
  const journal = collectionJournal({
    transaction: turn.transaction,
    readStewardshipInventory: inventory,
    ...methods(config, "getJsonState"),
    ...writes(turn, config, "setJsonState"),
    setStewardshipBindingProof: write(turn, setStewardshipBindingProof(db, jobs)),
    readSettings() {
      const settings = config.readSettings();
      return settings && storageRoots(settings);
    },
  });
  const tests = testRequests(db, jobs);
  const work = position("retirement-work-cursor");
  const sweep: Collection["sweep"] = {
    log, saveCursor: work.saveCursor,
    page: () => items.retirement.page(work.cursor()),
    tests: {
      ...methods(tests, "pending", "inventory"),
      ...writes(turn, tests, "release", "finish"),
      transaction: effect => turn.transaction(() => { effect(); }),
      withdraw: (test, rows) => turn.transaction(() => tests.withdraw({
        transaction: turn.transaction,
        catalog: methods(catalog(db, jobs), "deleteBook"),
        retention: methods(retentionStore(db, guard), "get", "evict"),
        movies: methods(filmStore(db, guard), "target", "withdrawRequest"),
        tv: methods(seriesStore(db, guard), "target", "withdrawRequest"),
        createJob: input => {
          const expected = test.kind === "book" ? "reconcile" : test.kind + "_reconcile";
          if (input.type !== expected) throw Error("Unrelated withdrawal job");
          return jobs.createJob({ type: input.type, payload: test.kind === "book" ? { bookViewOnly: true } : {} });
        },
      }, test, rows)),
    },
    candidates: review && {
      pending: () => review.service.pending(),
      retired: ref => review.inventory.registrations.review(ref).status === "retired",
      seedFloor: binding => observedSeedFloor(review.inventory, binding),
      async observe(binding) {
        await verifyStewardshipDirectory(review.inventory, binding);
        active();
        return daemonRemovalProof(binding, await review.daemon.read(binding), now());
      },
      pack: () => nextPackRetirementCandidate({
        transaction: turn.transaction,
        readStewardshipInventory: inventory,
        ...methods(config, "getJsonState", "setJsonState"),
        tv: methods(review.inventory.tv, "packRetirementNomination"),
      }, review.daemon.clientId),
      bindings: batch => stewardshipBindingPage(review.inventory, batch.source, batch.offset, 50, review.daemon.clientId).bindings,
    },
  };

  const inspection: Omit<SeedCheck, "receipt" | "client"> = {
    active, log,
    roots: () => storageRoots(services.getSettings()),
    itemDownloads: services.itemServices?.storage.downloadRoot,
    ...methods(jobs, "getJobStatus"),
    reuseTorrent: review?.inventory.reuseTorrent ?? reuse(db, jobs).reuseTorrent,
    ...methods(items, "registrationFiles"),
    releaseHealth: methods(releaseHealth(db, guard), "isOfferBlocked", "isContentFileBlocked", "isLibraryFileBlocked"),
    crossSeed: {
      ...methods(records, "optimisticRegistration", "receipt", "ownsOptimisticRegistration", "isIncompatible"),
      ...writes(turn, records, "completeOptimisticRemoval", "markIncompatible"),
    },
  };
  const monitor: SeedMonitor = {
    active, ...position("cross-seed:optimistic-monitor-cursor"),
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
    sweep, monitor,
    coverage: {
      active,
      tvRoot: () => services.getSettings().tv.managedRoot,
      ...position("cross-seed:tv-layout-coverage-cursor"),
      crossSeed: {
        ...methods(records, "tvLayoutCoverageCandidates", "registrationOwner"),
        ...writes(turn, records, "recordTvLayoutCoverage"),
      },
    },
  };
}

function stewardship(db: Database, jobs: JobStore, services: Providers, turn: StewardshipTurn): {
  dependencies: Parameters<typeof processStewardshipCollection>[0];
  input: Parameters<typeof processStewardshipCollection>[1];
} {
  const key = jobs.jobDedupeKey(turn.job.id) ?? "";
  const { operationId } = z.strictObject({ operationId: z.string().uuid().optional() }).parse(JSON.parse(turn.job.payload_json ?? "{}"));
  const wake = key.startsWith("retirement:");
  const prefix = "retirement:" + operationId + ":";
  if (wake && (!operationId || !key.startsWith(prefix) || key.length === prefix.length)) throw Error("Invalid retirement wake");
  const adapters = services.stewardshipAdapters;
  const active = () => { turn.active(); if (!wake) adapters?.assertActive?.(); };
  active();
  const overrides = adapters?.retirement ?? {};
  const now = () => overrides.now?.() ?? Date.now();
  const review = retirementReview(db, jobs, turn, active, overrides, now);
  const retirement: Parameters<typeof processStewardshipCollection>[0]["retirement"] = {
    ...bindItemRetirement(db, jobs, services.itemServices, active, "stewardship"), now,
    reserve: name => turn.maintenance.reserve(name, 2),
    managed: review && {
      clientId: review.daemon.clientId,
      find: locator => findBinding(review.inventory, locator),
      eligible: (binding, at) => review.service.reviewOrphan(binding, at).eligible,
      retire: operation => review.service.execute({ active, key: turn.maintenance.key }, { id: turn.job.id }, operation),
    },
  };
  if (wake) return { dependencies: { retirement }, input: { id: operationId!, workId: key.slice(prefix.length), stage: turn.stage } };
  return { dependencies: { retirement, collection: collection(db, jobs, services, turn, active, operationId, review, now) }, input: undefined };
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
