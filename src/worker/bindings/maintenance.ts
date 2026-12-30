import { orderedStorage } from "../../runtime/persistence/engine-ordered-output";
import type { InstalledCatalog } from "../../runtime/lifecycle-catalog";
import type { TransferScan } from "../../runtime/persistence/engine-observation";
import { providers as transferProviders } from "../lifecycle/providers";
import { engineRetirement, withdrawnRegistration } from "../../runtime/persistence/engine-retirement";
import type { Database } from "bun:sqlite";
import { settings } from "../../runtime/persistence/accounts";
import { assets, bookTorrents, catalog, testRequests } from "../../runtime/persistence/books";
import { itemJobs as orderedJobs, operations } from "../../runtime/persistence/operations";
import { contentLoss, registrations as registrationJournal, retention as retentionStore, tvRetention } from "../../runtime/persistence/lifecycle";
import { readStewardshipInventory, readNextDisplaced, readDisplacement, readTorrentRetirementConsumers, retentionInventory, setStewardshipBindingProof } from "../../runtime/persistence/queries";
import { crossSeed, releaseHealth, reuse, trackerAnnounces, transferMetrics } from "../../runtime/persistence/transfers";
import { movies as filmStore, tv as seriesStore } from "../../runtime/persistence/video";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { LibraryStore } from "../../db/library-store";
import { familyIdentity, formatJobs, libraryFormats } from "@podible/application/formats";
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
import { reuseView, type SeedClientAdapters } from "../../media/transfer-observation";
import { TorrentRetirement, type TorrentRetirementAdapters } from "../../media/torrent-retirement";
import { readRetirementEvidence } from "../../media/torrent-retirement-evidence";
import type { ItemRetirement } from "../../media/torrent-retirement-worker";
import { sealedRegistration } from "../../media/torrent-retirement-sealed";
import { guardedDaemon, retireDaemonRecord, scopedSeedClient } from "../../media/transfer-controls";
import {
  privateRetirementDaemon, daemonRemovalProof,
} from "../../media/torrent-retirement-transmission";
import { packPlayback, type PackStorage } from "../../tv/retirement-proof";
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
import { bind, methods, provider, write, writes } from "../binding";
import type { Turn } from "../turn";

type Cleanup = Parameters<typeof runRetentionCleanup>[0];
type CleanupTurn = Turn<"retention_cleanup">;
type ObserveTransfers=(turn:StewardshipTurn,scan:TransferScan)=>Promise<void>;
type Providers = {
  getSettings(): AppSettings;
  onLog?: (message: string) => void;
  itemServices?: ItemServices;
  retentionAdapters?: RetentionAdapters;
  tvRetentionAdapters?: TvRetentionAdapters;
  stewardshipAdapters?: StewardshipAdapters & { optimistic?: SeedClientAdapters };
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

function cleanup(db: Database, repository: LibraryStore, providers: Providers, turn: CleanupTurn, catalogs:readonly InstalledCatalog[]): Cleanup {
  const movies = providers.retentionAdapters ?? {}, tv = providers.tvRetentionAdapters ?? {};
  const guard = repository.writeFence(db);
  const retention = retentionStore(db, guard), { removals, journal } = retention;
  const itemJobs = orderedJobs(db, repository), config = settings(db, guard);
  const films = filmStore(db, guard), series = seriesStore(db, guard), policy = tvRetention(db, guard);
  const books = catalog(db, repository), files = assets(db, repository), tests = testRequests(db, repository);
  const metrics = transferMetrics(db, repository), loss = contentLoss(db, repository);
  const seasons = tv.repository ?? policy;
  const {active, receipt} = turn;
  const reservations = () => removals.forJob(receipt);
  const state = methods(config, "getJsonState");
  const mountPin = (root: string) => readMountPin(state, root);
  function owned(id: string) {
    const rows = reservations();
    if (rows.length !== 1 || rows[0]?.id !== id) throw Error("Eviction does not belong to this operation");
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
    registrations: [...registrations.map(entry => familyIdentity(familyByStorage(entry.storageFamily,registrations))), ...catalogs.map(c=>c.identity)],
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
      reserveFilm(plan) { retention.queueEviction(plan, () => receipt); },
      cursor: () => config.getJsonState("retention-pressure-cursor"),
      advanceCursor: next => turn.transaction(() => config.setJsonState("retention-pressure-cursor", next)),
      repo: {
        readSettings: readMovie, mountPin,
        contentLoss: methods(loss, "fileIds"),
        movies: methods(films, "targets", "target", "movie", "publicationViewRows", "activeRequestCount", "hasTargets"),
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
          queue: plan => turn.transaction(() => seasons.queue(plan, () => receipt)),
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
      ...(catalogs.length && {recordings:{
        families:catalogs.map(c=>({family:c.identity.family,
          items:c.entries.flatMap(e=>e.work.items.length===1 ? [e.work.items[0]!.id] : [])})),
        verify:provider(turn,orderedStorage(db,catalogs).verify),
      }}),
      reserveHolding(plan, selections, verify) {
        retention.reserveRemoval(plan, { namespace: "item", id: plan.item }, plan.intentRevision - 1,
          () => receipt, { selections, verify });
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
type SeedCheck = Parameters<typeof reuseView>[0];

// A stewardship pass can visit all installed works. A lifecycle request can
// only reconcile its own work and a previously dispatched removal for it.
export function bindItemRetirement(db: Database, repository: LibraryStore, services: ItemServices | undefined,
  active: () => void, scope: {workId: string; id: string; family: string} | "stewardship"): ItemRetirement {
  const guard = repository.writeFence(db);
  const ordered = orderedJobs(db, repository), store = ordered.retirement;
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
      reuseTorrent: reuse(db, repository).reuseTorrent,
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

function retirementReview(db: Database, repository: LibraryStore, turn: StewardshipTurn, active: () => void,
  overrides: TorrentRetirementAdapters, now: () => number, catalogs:readonly InstalledCatalog[]) {
  let client = overrides.daemon;
  if (client === undefined) try { client = privateRetirementDaemon(); } catch { return; }
  if (!client) return;
  const daemon = guardedDaemon(client, active);
  const guard = repository.writeFence(db);
  const config = settings(db, guard);
  const state = methods(config, "getJsonState");
  const holds = registrationJournal(db, guard);
  const library=bookTorrents(db,guard);
  const registered=orderedStorage(db,catalogs);
  const inventory = {
    transaction: turn.transaction,
    readTorrentRetirementConsumers: readTorrentRetirementConsumers(db),
    withdrawnRegistration: withdrawnRegistration(db),
    displacement: readDisplacement(db),
    ...methods(repository, "getJobStatus"),
    readStewardshipInventory: readStewardshipInventory(db),
    reuseTorrent: reuse(db, repository).reuseTorrent,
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
    bookTorrents: { stewardship:(client:string,hash:string)=>
      library.stewardship(client,hash) ?? registered.lookup(client,hash) ?? null },
    movies: methods(filmStore(db, guard), "torrent"),
    testRequests: methods(testRequests(db, repository), "historicalLinks"),
    tv: methods(seriesStore(db, guard), "target", "publicationAcquisitionId",
      "requestById", "wantedEpisodeIds", "entry", "activeEpisodes", "version", "acquisition", "downloadBindings", "versionDownloads", "publicationViewRows"),
    retention: methods(retentionStore(db, guard), "get"),
    crossSeed: methods(crossSeed(db, guard), "registrationOwner"),
    registrations: {
      ...methods(holds, "state", "review", "intent", "pendingIntents", "bindingOperation"),
      ...writes(turn, holds, "claim", "finish", "plan", "advance"),
    },
  };
  const service = new TorrentRetirement({...inventory,engineRetirement:engineRetirement(db,inventory)}, {
    daemon, now,
    fence: overrides.fence && methods(overrides.fence, "inspect", "assert", "claim", "finish"),
    movieLibrary: overrides.movieLibrary && { verify: provider(turn, (entry, files) => overrides.movieLibrary!.verify(entry, files)) },
    packLibrary: overrides.packLibrary && { verify: provider(turn, (entry, files) => overrides.packLibrary!.verify(entry, files)) },
    readIdentityDigest: overrides.readIdentityDigest && (() => overrides.readIdentityDigest!()),
    afterCheckpoint: overrides.afterCheckpoint && provider(turn, stage => overrides.afterCheckpoint!(stage)),
  });
  return { daemon, service, inventory };
}

function collection(db: Database, repository: LibraryStore, services: Providers & {observe:ObserveTransfers}, turn: StewardshipTurn,
  active: () => void, operationId: string | undefined, review: ReturnType<typeof retirementReview>, now: () => number): Collection {
  const adapters = services.stewardshipAdapters;
  const log = (message: string) => services.onLog?.(message);
  const guard = repository.writeFence(db);
  const config = settings(db, guard);
  const records = crossSeed(db, guard);
  const items = orderedJobs(db, repository);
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
    setStewardshipBindingProof: write(turn, setStewardshipBindingProof(db, repository)),
    readSettings() {
      const settings = config.readSettings();
      return settings && storageRoots(settings);
    },
  });
  const tests = testRequests(db, repository);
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
        catalog: methods(catalog(db, repository), "deleteBook"),
        retention: methods(retentionStore(db, guard), "get", "evict"),
        movies: methods(filmStore(db, guard), "target", "withdrawRequest"),
        tv: methods(seriesStore(db, guard), "target", "withdrawRequest"),
        schedule: input => {
          const expected = test.kind === "book" ? "reconcile" : test.kind + "_reconcile";
          if (input.type !== expected) throw Error("Unrelated withdrawal operation");
          return repository.schedule({ type: input.type, payload: test.kind === "book" ? { bookViewOnly: true } : {} });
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
      replacement: () => turn.transaction(() => {
        const key = "retirement-displacement-cursor";
        const cursor = config.getJsonState<number>(key);
        const next = readNextDisplaced(db)(review.daemon.clientId, Number.isSafeInteger(cursor) ? cursor! : 0);
        config.setJsonState(key, next?.cursor ?? 0);
        return next && { source:next.root==="books" ? "books" as const : "screen" as const, clientId:next.clientId, infoHash:next.infoHash, replacement:next.replacement };
      }),
      bindings: batch => stewardshipBindingPage(review.inventory, batch.source, batch.offset, 50, review.daemon.clientId).bindings,
    },
  };

  const inspection: Omit<SeedCheck, "receipt" | "client"> = {
    active,
    roots: () => storageRoots(services.getSettings()),
    itemDownloads: services.itemServices?.storage.downloadRoot,
    ...methods(repository, "getJobStatus"),
    reuseTorrent: review?.inventory.reuseTorrent ?? reuse(db, repository).reuseTorrent,
    ...methods(items, "registrationFiles"),
    releaseHealth: methods(releaseHealth(db, guard), "isOfferBlocked", "isContentFileBlocked", "isLibraryFileBlocked"),
    crossSeed: {
      ...methods(records, "optimisticRegistration", "receipt", "assertSeedBindings", "ownsOptimisticRegistration", "isIncompatible"),
      ...writes(turn, records, "completeOptimisticRemoval", "markIncompatible"),
    },
  };
  const observeTransfers=()=>services.observe(turn,{
    active,log,...position("transfer-observation-cursor"),
    connect(root) {
      const format=libraryFormats.find(key=>formatJobs[key].rootId===root);
      if (!format) throw Error("Unknown transfer root");
      return transferProviders(services.getSettings(),format);
    },
    async reuse(operationId) {
      const registration=records.optimisticRegistration(operationId);
      if (!registration) return;
      const {ref,location}=registration;
      return reuseView({
        ...inspection,
        client: provider({ active }, async (scope, downloads, rootId) => {
          const client = scope
            ? await (services.stewardshipAdapters?.optimistic?.client?.(scope) ?? managedClient(formatJobs[scope.media].rootId, downloads))
            : rootId ? managedClient(rootId,downloads) : services.itemServices?.client;
          if (!client) throw Error("Seed client not configured");
          return scopedSeedClient(client, { ref, location }, active, "monitor");
        }),
        receipt() {
          const receipt = records.seedReceipt(operationId);
          if (!receipt) return null;
          const { jobId, command } = receipt;
          const status = jobId === undefined && operations(db).get("reuse:"+operationId)?.status;
          const running = status==="running" || status==="ready" || status==="waiting";
          return { jobId, running, source: "scope" in command ? { scope: command.scope } :
            "listing" in command ? {rootId:formatJobs[command.sourceFormat].rootId} : { transferId: command.offer.transfer.id } };
        },
      },operationId);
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
    sweep, observeTransfers,
  };
}

function stewardship(db: Database, repository: LibraryStore, services: Providers & {observe:ObserveTransfers}, turn: StewardshipTurn, catalogs:readonly InstalledCatalog[]): {
  dependencies: Parameters<typeof processStewardshipCollection>[0];
  input: Parameters<typeof processStewardshipCollection>[1];
} {
  const key = turn.dedupe_key ?? "";
  const { operationId } = z.strictObject({ operationId: z.string().uuid().optional() }).parse(JSON.parse(turn.input_json ?? "{}"));
  const wake = key.startsWith("retirement:");
  const prefix = "retirement:" + operationId + ":";
  if (wake && (!operationId || !key.startsWith(prefix) || key.length === prefix.length)) throw Error("Invalid retirement wake");
  const adapters = services.stewardshipAdapters;
  const active = () => { turn.active(); if (!wake) adapters?.assertActive?.(); };
  active();
  const overrides = adapters?.retirement ?? {};
  const now = () => overrides.now?.() ?? Date.now();
  const review = retirementReview(db, repository, turn, active, overrides, now, catalogs);
  const retirement: Parameters<typeof processStewardshipCollection>[0]["retirement"] = {
    ...bindItemRetirement(db, repository, services.itemServices, active, "stewardship"), now,
    reserve: name => turn.maintenance.reserve(name, 2),
    managed: review && {
      clientId: review.daemon.clientId,
      find: locator => findBinding(review.inventory, locator),
      eligible: (binding, at) => review.service.reviewOrphan(binding, at).eligible,
      retire: operation => review.service.execute({ active, key: turn.maintenance.key }, { id: turn.receipt }, operation),
    },
  };
  if (wake) return { dependencies: { retirement }, input: { id: operationId!, workId: key.slice(prefix.length), stage: turn.stage } };
  return { dependencies: { retirement, collection: collection(db, repository, services, turn, active, operationId, review, now) }, input: undefined };
}

export function bindings(db: Database, providers: Providers, observe:ObserveTransfers=async()=>{
  throw Error("Transfer observation requires a scheduled worker");
},catalogs:readonly InstalledCatalog[]=[]) {
  return [
    bind("torrent_stewardship_collect", processStewardshipCollection, (turn, repository) => stewardship(db, repository, {...providers,observe}, turn,catalogs)),
    bind("retention_cleanup", runRetentionCleanup, (turn, repository) => ({
      dependencies: cleanup(db, repository, providers, turn,catalogs),
      input: { id: turn.receipt, ...z.strictObject({ evictionId: z.string().uuid().optional() }).parse(JSON.parse(turn.input_json ?? "{}")) },
    })),
  ] as const;
}
