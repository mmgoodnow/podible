import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { SettingsStore } from "../../db/settings-store";
import type { JobStore } from "../../db/job-store";
import type { RegistrationJournal } from "@podible/lifecycle/registration";
import type { RetirementStore } from "@podible/lifecycle/retirement";
import { formatJobs } from "@podible/application/formats";
import { managedClient, readTransmissionIdentity } from "../../media/managed-transmission";
import { TransmissionRpc } from "../../media/transmission-client";
import { storageRoots } from "../../media/managed-roots";
import { trackerRotationRoots } from "../../media/tracker-rotation";
import type { TrackerAnnounceState } from "../../media/tracker-announce-state";
import { processStewardshipCollection } from "../../media/torrent-stewardship-worker";
import {
  boundedStewardshipFetch, savedObservation, collectStewardship, collectionJournal, findBinding,
  observedSeedFloor, stewardshipBindingPage, verifyStewardshipDirectory, type StewardshipAdapters,
} from "../../media/torrent-stewardship";
import type { CrossSeedRepo } from "../../media/cross-seed-state";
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
import type { TestRequests } from "../../media/test-requests";
import { bookViewEntries, type BookStorageRepo } from "../../library/book-storage";
import type { ItemServices } from "../../media/item-family";
import { readMountPin, recoveryDigest } from "../../media/recovery-filesystem";
import { runRetentionCleanup } from "../../media/retention-execution";
import type { RetentionRepo } from "../../media/retention-repo";
import { freshWatch, type RetentionAdapters } from "../../media/retention-policy";
import { movieHistory, type MovieSnapshot } from "../../media/retention-service";
import { observeSeedRecords, seedReader } from "../../media/retention-seeds";
import { readPlexWatchHistory } from "../../media/plex-watch-history";
import { readSeasonPlayback, type SeasonSnapshot, type TvRetentionAdapters } from "../../media/tv-retention";
import { configuredTvCatalog } from "../../tv/catalog";
import { collectTransferMetrics, type TransferMetricsAdapters } from "../../media/transfer-metrics-collect";
import { transferSamples } from "../metrics-operation";
import { bind, methods, provider, writes, type Turn } from "../binding";

type Cleanup = Parameters<typeof runRetentionCleanup>[0];
type CleanupTurn = Turn<"retention_cleanup">;
type CleanupSource = Pick<SettingsStore, "readSettings" | "getJsonState" | "setJsonState"> & BookStorageRepo &
  Cleanup["films"]["repo"] & Cleanup["seasons"]["repo"] & {
    retention: Cleanup["holdings"]["retention"] & Pick<RetentionRepo, "queueEviction" | "reserveRemoval"> & {
      unfinishedOn: Cleanup["journal"]["unfinishedOn"];
      removals: { forJob(job: number): ReturnType<Cleanup["journal"]["reservations"]>; finish: Cleanup["journal"]["finish"] };
    };
    transferMetrics: { pressureEvidence: Cleanup["journal"]["evidence"] };
    itemJobs: { versionFiles: Cleanup["holdings"]["versionFiles"]; store: { usage: Cleanup["holdings"]["usage"] } };
    testRequests: Pick<TestRequests, "get">;
  };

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
    families: services.families.map(f => f.family),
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

function cleanup(source: CleanupSource, providers: Providers, turn: CleanupTurn): Cleanup {
  const movies = providers.retentionAdapters ?? {}, tv = providers.tvRetentionAdapters ?? {};
  const { retention, itemJobs } = source, { removals, journal } = retention;
  const seasons = tv.repository ?? source.tvRetention;
  const job = turn.job.id, active = () => turn.active();
  const reservations = () => removals.forJob(job);
  const mountPin = (root: string) => readMountPin(source, root);
  function owned(id: string) {
    const rows = reservations();
    if (rows.length !== 1 || rows[0]?.id !== id) throw Error("Eviction does not belong to this job");
    return id;
  }
  const readMovie = (): MovieSnapshot | null => {
    const settings = source.readSettings();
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
    const settings = source.readSettings();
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
  const cursorKey = (family?: string) => family ? "pressure-family:" + family : "book-pressure-cursor";
  return {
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
        const settings = source.readSettings();
        if (!settings) return null;
        const digest = recoveryDigest(settings);
        return { minimumFreeBytes: settings.retention.minimumFreeBytes, unchanged: () => recoveryDigest(source.readSettings()) === digest };
      },
      unfinishedOn: device => retention.unfinishedOn(device),
      evidence: () => source.transferMetrics.pressureEvidence(),
      disk: (key, read) => turn.maintenance.disk(key, read),
      proof: (key, read) => turn.maintenance.proof(key, read),
      restoreFence: effect => turn.transaction(() => { effect(); }),
      ...writes(turn, retention, "observe"),
      finish: (id, result) => turn.transaction(() => removals.finish(owned(id), result)),
    },
    films: {
      active, testing: id => !!source.testRequests.get("movie", id),
      reserveFilm(plan) { retention.queueEviction(plan, () => job); },
      cursor: () => source.getJsonState("retention-pressure-cursor"),
      advanceCursor: next => turn.transaction(() => source.setJsonState("retention-pressure-cursor", next)),
      repo: {
        readSettings: readMovie, mountPin,
        contentLoss: methods(source.contentLoss, "fileIds"),
        movies: methods(source.movies, "targets", "target", "movie", "version", "publications", "activeRequestCount", "hasTargets"),
        retentionInventory: (id, root) => source.retentionInventory(id, root),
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
      active, testing: id => !!source.testRequests.get("tv", id),
      pressureId: () => turn.maintenance.id("pressure"),
      cursor: () => source.getJsonState("tv-retention-pressure-cursor"),
      advanceCursor: next => turn.transaction(() => source.setJsonState("tv-retention-pressure-cursor", next)),
      repo: {
        readSettings: readSeason, mountPin,
        tv: methods(source.tv, "target", "hasTargets", "episodeClaims", "publicationViewRows"),
        retention: methods(retention, "get"),
        tvRetention: {
          ...methods(seasons, "inventory", "selected", "demandChanged", "eviction"),
          pressureCandidates: (id, number) => source.tvRetention.pressureCandidates(id, number),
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
        catalog: methods(source.catalog, "listAllBooks"), assets: methods(source.assets, "listAssetsByBook", "getAssetFiles"),
      }, root),
      testingBook: id => !!source.testRequests.get("book", id),
      publisher: providers.itemServices && publisher(turn, providers.itemServices),
      reserveHolding(plan, selections, verify) {
        retention.reserveRemoval(plan, { namespace: "item", id: plan.item }, plan.intentRevision - 1,
          () => job, { selections, verify });
      },
      cursor: family => source.getJsonState(cursorKey(family)),
      advanceCursor: (family, next) => turn.transaction(() => source.setJsonState(cursorKey(family), next)),
      retention: {
        ...methods(retention, "get", "holding", "publishedVersions", "removalFence"),
        ...writes(turn, retention, "observe"),
        removals: { read: (id, schema, key) => removals.read(owned(id), schema, key) },
        journal: { ...methods(journal, "bookBusy", "selection", "editions"), ...writes(turn, journal, "restore") },
      },
      ...methods(itemJobs, "versionFiles"),
      ...methods(itemJobs.store, "usage"),
    },
  };
}

type Collection = NonNullable<Parameters<typeof processStewardshipCollection>[0]["collection"]>;
type StewardshipTurn = Turn<"torrent_stewardship_collect">;
type ItemSource = Parameters<typeof sealedRegistration>[0]["repo"] & {
  registrations: Pick<RegistrationJournal, "review" | "pending">;
  itemJobs: { retirement: Pick<RetirementStore, "workFamily" | "reviews" | "unfinished"> };
};
type SeedCheck = Parameters<typeof checkOptimisticSeed>[0];
type StewardshipSource = Pick<SettingsStore, "readSettings"> & ItemSource & Pick<JobStore, "jobDedupeKey"> &
  Parameters<typeof collectionJournal>[0] & Parameters<typeof nextPackRetirementCandidate>[0] &
  ConstructorParameters<typeof TorrentRetirement>[0] & Parameters<TestRequests["withdraw"]>[0] & {
    trackerAnnounces: Pick<TrackerAnnounceState, "pendingProvider" | "defer" | "reconcile">;
    testRequests: Pick<TestRequests, "pending" | "inventory" | "release" | "finish" | "withdraw">;
    itemJobs: { retirement: Pick<RetirementStore, "page"> };
    crossSeed: Pick<CrossSeedRepo, "optimisticRegistrations" | "seedReceipt"> & SeedCheck["crossSeed"] & Collection["coverage"]["crossSeed"];
    releaseHealth: SeedCheck["releaseHealth"];
  };

export function bindItemRetirement(source: ItemSource, services: ItemServices | undefined, check: () => void): ItemRetirement {
  const { itemJobs, registrations } = source, store = itemJobs.retirement;
  const active = () => check();
  const items = {
    active,
    ...methods(store, "workFamily", "reviews"),
    busy: (ref: Parameters<RegistrationJournal["review"]>[0]) => registrations.review(ref).status !== "idle",
    available: () => registrations.pending().length < 5,
  };
  if (!services?.retirement) return items;
  const { storage, ownershipTag, client, families } = services;
  const daemon = guardedDaemon(services.retirement, active);
  const inventory = {
    assertOperationActive: active,
    repo: {
      itemJobs: { ...methods(itemJobs, "registrationFiles"), retirement: methods(store, "seedOnly", "removal") },
      crossSeed: methods(source.crossSeed, "registrationOwner", "optimisticRegistration", "ownsOptimisticRegistration"),
      ...methods(source, "reuseTorrent"),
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
      ...methods(store, "unfinished"),
      retire(workId, transfer, operationId) {
        active();
        const { binding, ...evidence } = sealedRegistration(inventory, layout, workId, transfer, operationId);
        return retireDaemonRecord(daemon, binding, { ...evidence, active });
      },
    },
  };
}

function retirementReview(source: StewardshipSource, turn: StewardshipTurn, active: () => void,
  overrides: TorrentRetirementAdapters, now: () => number) {
  let client = overrides.daemon;
  if (client === undefined) try { client = privateRetirementDaemon(); } catch { return; }
  if (!client) return;
  const daemon = guardedDaemon(client, active);
  const { registrations, tv } = source;
  const inventory = {
    transaction: turn.transaction.bind(turn),
    ...methods(source, "readTorrentRetirementConsumers", "getJobStatus", "readStewardshipInventory", "reuseTorrent"),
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
    bookTorrents: methods(source.bookTorrents, "get"),
    movies: methods(source.movies, "torrent"),
    testRequests: methods(source.testRequests, "historicalLinks"),
    tv: methods(tv, "packRetirementNomination", "target", "publicationAcquisitionId", "requestById", "wantedEpisodeIds",
      "entry", "activeEpisodes", "version", "acquisition", "downloadBindings", "versionDownloads"),
    retention: methods(source.retention, "get"),
    crossSeed: methods(source.crossSeed, "registrationOwner"),
    registrations: {
      ...methods(registrations, "state", "review", "intent", "pendingIntents", "bindingOperation"),
      ...writes(turn, registrations, "claim", "finish", "plan", "advance"),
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

function sweep(source: StewardshipSource, turn: StewardshipTurn, active: () => void, log: (message: string) => void,
  review: ReturnType<typeof retirementReview>, now: () => number): Collection["sweep"] {
  const tests = source.testRequests;
  const key = "retirement-work-cursor";
  return {
    log,
    page: () => source.itemJobs.retirement.page(source.getJsonState<string>(key) ?? ""),
    saveCursor: next => turn.transaction(() => source.setJsonState(key, next)),
    tests: {
      ...methods(tests, "pending", "inventory"),
      ...writes(turn, tests, "release", "finish"),
      transaction: effect => turn.transaction(() => { effect(); }),
      withdraw: (test, rows) => turn.transaction(() => tests.withdraw({
        transaction: turn.transaction.bind(turn),
        catalog: methods(source.catalog, "deleteBook"),
        retention: methods(source.retention, "get", "evict"),
        movies: methods(source.movies, "target", "withdrawRequest"),
        tv: methods(source.tv, "target", "withdrawRequest"),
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
        ...methods(source, "readStewardshipInventory", "getJsonState", "setJsonState"),
        tv: methods(source.tv, "packRetirementNomination"),
      }, review.daemon.clientId),
      bindings: batch => stewardshipBindingPage(review.inventory, batch.source, batch.offset, 50, review.daemon.clientId).bindings,
    },
  };
}

function monitor(source: StewardshipSource, services: Providers, turn: StewardshipTurn,
  active: () => void, log: (message: string) => void): SeedMonitor {
  const key = "cross-seed:optimistic-monitor-cursor", records = source.crossSeed;
  const inspection: Omit<SeedCheck, "receipt" | "client"> = {
    active, log,
    roots: () => storageRoots(services.getSettings()),
    itemDownloads: services.itemServices?.storage.downloadRoot,
    ...methods(source, "getJobStatus", "reuseTorrent"),
    ...methods(source.itemJobs, "registrationFiles"),
    releaseHealth: methods(source.releaseHealth, "isOfferBlocked", "isContentFileBlocked", "isLibraryFileBlocked"),
    crossSeed: {
      ...methods(records, "optimisticRegistration", "receipt",
        "ownsOptimisticRegistration", "isIncompatible"),
      ...writes(turn, records, "completeOptimisticRemoval", "markIncompatible"),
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

function collection(source: StewardshipSource, services: Providers, turn: StewardshipTurn,
  active: () => void, operationId: string | undefined, review: ReturnType<typeof retirementReview>, now: () => number): Collection {
  const adapters = services.stewardshipAdapters;
  const log = (message: string) => services.onLog?.(message);
  const announces = source.trackerAnnounces, pending = announces.pendingProvider();
  const coverageKey = "cross-seed:tv-layout-coverage-cursor";
  const journal = collectionJournal({
    transaction: turn.transaction.bind(turn),
    ...methods(source, "readStewardshipInventory", "getJsonState"),
    ...writes(turn, source, "setJsonState", "setStewardshipBindingProof"),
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
        ...methods(source.crossSeed, "tvLayoutCoverageCandidates", "registrationOwner"),
        ...writes(turn, source.crossSeed, "recordTvLayoutCoverage"),
      },
    },
  };
}

function stewardship(source: StewardshipSource, services: Providers, turn: StewardshipTurn): {
  dependencies: Parameters<typeof processStewardshipCollection>[0];
  input: Parameters<typeof processStewardshipCollection>[1];
} {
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
    ...bindItemRetirement(source, services.itemServices, active), now,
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

type Sources = CleanupSource & Parameters<typeof transferSamples>[0] & StewardshipSource;
export function bindings(source: Sources, providers: Providers) {
  return [
    bind("torrent_stewardship_collect", processStewardshipCollection, turn => stewardship(source, providers, turn)),
    bind("retention_cleanup", runRetentionCleanup, turn => ({
      dependencies: cleanup(source, providers, turn),
      input: { id: turn.job.id, ...z.strictObject({ evictionId: z.string().uuid().optional() }).parse(JSON.parse(turn.job.payload_json ?? "{}")) },
    })),
    bind("torrent_metrics_collect", collectTransferMetrics, turn => ({
      dependencies: transferSamples(source, turn, providers.transferMetricsAdapters), input: undefined,
    })),
  ] as const;
}
