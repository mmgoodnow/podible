import type { Database } from "bun:sqlite";
import { settings } from "../../runtime/persistence/accounts";
import { bookReleases } from "../../runtime/persistence/books";
import { itemJobs, operations } from "../../runtime/persistence/jobs";
import { registrations, retention, rankings, selections, contentLoss } from "../../runtime/persistence/lifecycle";
import { crossSeed, registrationCache, releaseHealth, releaseInbox, trackerAnnounces } from "../../runtime/persistence/transfers";
import { acquisitionLatency } from "../../runtime/persistence/queries";
import { movies, tv } from "../../runtime/persistence/video";
import { createHash } from "node:crypto";
import type { ModelProvider } from "@openai/agents-core";
import type { AppSettings } from "@podible/application/settings-schema";
import { videoAcquisitionCommand, type VideoAttempt } from "@podible/application/video-attempt";
import type { JobStore } from "../../db/job-store";
import type { TorrentClient, TorrentRef } from "../../media/torrent-client";
import { torrentLocation } from "@podible/lifecycle/registration";
import { downloadAddId } from "../../media/torrent-use";
import type { ViewRoots } from "../../media/publication";
import { scopedDownloadClient, type Download } from "../../media/transfer-manager";
import { scopedDownloadControls, scopedInterruptControls } from "../../media/transfer-controls";
import { recordPublicationLatency, recordViewLatency } from "../../media/acquisition-latency";
import { assertVideoStorage, prepareVideoStorage } from "../../media/video-storage";
import { registrationReference } from "../../media/offers";
import { refreshFeedOffers } from "../../media/feed-offers";
import { downloadDescriptor } from "../../media/release-retrieval";
import { managedTransmission, managedTvTransmission } from "../../media/managed-transmission";
import { approvedCopies } from "../../media/reuse-dispatch";
import { rememberSelectedCopies } from "../../media/selected-copies";
import { PlexMovieLibrary } from "../../media/plex-library";
import { movieRoots } from "../../movies/acquisition-input";
import { addIntent, movieInspection, transferIntent } from "../../movies/acquisition-state";
import type { MovieServices } from "../../movies/operations";
import { movieViewEntries, publishMovieVersion, type MovieLibrary } from "../../movies/publication";
import { configuredMovieServices } from "../../movies/runtime";
import type { MovieRepo } from "../../movies/repo";
import { assertTvRegistration, queueTvPackFallback, queueTvSeasons } from "../../tv/acquisition-input";
import { configuredTvCatalog } from "../../tv/catalog";
import { tvIntakeSchema } from "../../tv/decision";
import { inspectionSchema, tvAttachment, tvRegistration, type TvInspectionStore } from "../../tv/inspection";
import { PlexTvLibrary } from "../../tv/plex";
import { tvRoots, tvViewEntries, publishTvVersion, type TvLibrary } from "../../tv/publication";
import type { TvRepo } from "../../tv/repo";
import { configuredTvServices, type TvServices } from "../../tv/runtime";
import { readTvSeasonPromotion } from "../../tv/season-promotion";
import { tvSeasonPackPromotionTargets } from "../../tv/season-promotion-pilot";
import { reusableTvSources } from "../../tv/source-reuse";
import { bind, evidence, provider, write } from "../binding";
import type { PolicyFor } from "../family-policy";
import type { BaseTurn, Turn } from "../turn";
import { registerGroup } from "../download-plan";
import type { CompletedVideo } from "../media-completion";
import { acquisitionProgress } from "../transfer-wait";
import type { MovieTask, Review, TvTask } from "../video-attempt";
import { reconcileMovies, reconcileTv } from "../video-maintenance";
import { movieInputs, tvInputs } from "../video-plan";
import type { WithdrawnVideo } from "../video-settlement";

function viewState(db: Database, jobs: JobStore) {
  const store = settings(db, jobs.writeFence(db));
  return { getJsonState: store.getJsonState.bind(store), setJsonState: store.setJsonState.bind(store) };
}

function videoCommands(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  const items = itemJobs(db, jobs).store;
  const journal = registrations(db, guard);
  const ops = operations(db, guard);
  const selected = selections(db, guard);
  const plans = rankings(db, guard);
  const announces = trackerAnnounces(db, guard);
  const inbox = releaseInbox(db, guard);
  const cache = registrationCache(db, jobs);
  const releases = bookReleases(db, guard);
  const policy = retention(db, guard);
  const loss = contentLoss(db, jobs);
  const seeds = crossSeed(db, guard);
  const health = releaseHealth(db, guard);
  return {
    candidateHistory: jobs.candidateHistory.bind(jobs),
    jobExecutionGeneration: jobs.jobExecutionGeneration.bind(jobs), getJobStatuses: jobs.getJobStatuses.bind(jobs),
    admit: jobs.admit.bind(jobs), linkContinuation: jobs.linkContinuation.bind(jobs),
    registrations: {
      admit: journal.admit.bind(journal), release: journal.release.bind(journal),
      assertWritable: journal.assertWritable.bind(journal), settleAdd: journal.settleAdd.bind(journal),
    },
    operations: {
      enqueue: ops.enqueue.bind(ops),
    },
    selections: {
      remember: selected.remember.bind(selected),
    },
    rankings: {
      read: plans.read.bind(plans), save: plans.save.bind(plans),
    },
    trackerAnnounces: {
      currentMetainfo: announces.currentMetainfo.bind(announces),
    },
    releaseInbox: {
      entries: inbox.entries.bind(inbox), recordPick: inbox.recordPick.bind(inbox),
    },
    registrationCache: {
      namespace: cache.namespace, get: cache.get.bind(cache), blockedUntil: cache.blockedUntil.bind(cache),
      put: cache.put.bind(cache), defer: cache.defer.bind(cache), registration: cache.registration.bind(cache),
      pinned: cache.pinned.bind(cache), resolve: cache.resolve.bind(cache),
    },
    bookReleases: {
      get: releases.get.bind(releases),
    },
    retention: {
      get: policy.get.bind(policy), retiredFileIds: policy.retiredFileIds.bind(policy),
    },
    contentLoss: {
      retryDownloads: loss.retryDownloads.bind(loss),
    },
    crossSeed: {
      saveTvProof: seeds.saveTvProof.bind(seeds),
    },
    releaseHealth: {
      isOfferBlocked: health.isOfferBlocked.bind(health), assertEligible: health.assertEligible.bind(health),
      currentMovieNuke: health.currentMovieNuke.bind(health),
      importedMovieSources: health.importedMovieSources.bind(health),
      bindMovieVersionSource: health.bindMovieVersionSource.bind(health),
      isContentFileBlocked: health.isContentFileBlocked.bind(health),
    },
    ...viewState(db, jobs),
    ...acquisitionLatency(db, jobs),
    publication: items.publication.bind(items),
  };
}
type VideoCommands = ReturnType<typeof videoCommands>;
type ViewState = ReturnType<typeof viewState>;

export type VideoProviders = {
  getSettings():AppSettings;
  movieServices?:MovieServices;
  tvServices?:TvServices;
  modelProvider?:ModelProvider;
  afterBatch?:TvInspectionStore["afterBatch"];
  onPlexChange?(section:string, wake:()=>void):()=>void;
  connectPublisher?():void;
  onAcquisitionChange?():void;
  downloadNetworkAvailable?():Promise<boolean>;
};
type Providers = VideoProviders;
type VideoTurn = Turn<"movie_acquire" | "tv_acquire">;
type Media = "movie" | "tv";

function movieConfigurationIdentity(settings: AppSettings, clientId: string): string {
  return createHash("sha256")
    .update(
      JSON.stringify([
        settings.movies.managedRoot,
        clientId,
        settings.movies.plexUrl,
        settings.movies.plexSectionId,
        settings.movies.plexViewPath,
      ]),
    )
    .digest("hex");
}

function tvConfigurationIdentity(current: AppSettings, clientId: string,
  promotion: { fingerprint: string } | null, phase?: "add") {
  // The byte limit governs new sends, not the identity of an in-flight add.
  // Keep the full fingerprint for selection, attached transfers and publication.
  const tv = phase === "add" ? { ...current.tv, maximumReleaseBytes: null } : current.tv;
  return createHash("sha256").update(JSON.stringify([
    tv, current.movies.plexUrl, clientId,
    ...(promotion ? [current.movies.plexToken, current.movies.tmdbAccessToken] : []),
    ...(promotion ? [promotion.fingerprint] : []),
  ])).digest("hex");
}

function storage(source:ViewState, turn:BaseTurn, roots:()=>ViewRoots) {
  const state = {getJsonState: source.getJsonState, setJsonState: write(turn, source.setJsonState)};
  return {
    prepareStorage:provider(turn, () => prepareVideoStorage(state,roots().contentRoot)),
    assertStorage:provider(turn, () => assertVideoStorage(state,roots().contentRoot)),
  };
}

function filmLibrary(turn:BaseTurn, library:()=>MovieLibrary):MovieLibrary {
  return {
    scan:provider(turn, paths => library().scan(paths)),
    verify:provider(turn, (movie, paths) => library().verify(movie, paths)),
  };
}
function seriesLibrary(turn:BaseTurn, library:()=>TvLibrary):TvLibrary {
  return {
    scan:provider(turn, () => library().scan()),
    verify:provider(turn, (entry, files) => library().verify(entry,files)),
  };
}

function movieView(repo:MovieRepo) {
  return {movie: repo.movie.bind(repo),
  target: repo.target.bind(repo),
  version: repo.version.bind(repo),
  publications: repo.publications.bind(repo), targets:() => repo.targets({forPublication:true})};
}

function maintenance(source: ViewState, hasTargets: () => boolean, providers:Providers, turn:BaseTurn, media:Media) {
  // Empty libraries need neither configured roots nor a Plex connection.
  let current:AppSettings | undefined;
  const settings = () => current ??= providers.getSettings();
  const roots = () => {
    const {managedRoot,plexViewPath} = media === "movie" ? settings().movies : settings().tv;
    return (media === "movie" ? movieRoots : tvRoots)(managedRoot,plexViewPath);
  };
  const plex = () => ({
    url:settings().movies.plexUrl, token:settings().movies.plexToken,
    sectionId:(media === "movie" ? settings().movies : settings().tv).plexSectionId,
  });
  return {plex, task:{
    hasTargets, active:turn.active, roots, ...storage(source,turn,roots),
  }};
}

function movieRecovery(db: Database, jobs: JobStore, providers:Providers, turn:BaseTurn):Parameters<typeof reconcileMovies>[0] {
  const repo = movies(db, jobs.writeFence(db));
  const {plex,task} = maintenance(viewState(db, jobs), repo.hasTargets.bind(repo), providers, turn, "movie");
  let library:MovieLibrary | undefined;
  return {
    ...task,
    catalog:{...movieView(repo), publicationRecovery: repo.publicationRecovery.bind(repo), transaction:turn.transaction,
      abortPublication: write(turn, repo.abortPublication.bind(repo)),
      clearPublication: write(turn, repo.clearPublication.bind(repo)),
      stagePublication: write(turn, repo.stagePublication.bind(repo)),
      event: write(turn, repo.event.bind(repo))},
    library:filmLibrary(turn, () => library ??= providers.movieServices?.library ?? new PlexMovieLibrary(plex())),
  };
}

function tvRecovery(db: Database, jobs: JobStore, providers:Providers, turn:BaseTurn):Parameters<typeof reconcileTv>[0] {
  const repo = tv(db, jobs.writeFence(db));
  const {plex,task} = maintenance(viewState(db, jobs), repo.hasTargets.bind(repo), providers, turn, "tv");
  let library:TvLibrary | undefined;
  return {
    ...task,
    catalog:{publicationRecovery: repo.publicationRecovery.bind(repo),
    publicationViewRows: repo.publicationViewRows.bind(repo),
    entry: repo.entry.bind(repo),
    target: repo.target.bind(repo),
    version: repo.version.bind(repo),
    publications: repo.publications.bind(repo),
    stagedVersion: repo.stagedVersion.bind(repo),
    activeEpisodes: repo.activeEpisodes.bind(repo), transaction:turn.transaction,
      abortPublication: write(turn, repo.abortPublication.bind(repo)),
      clearPublication: write(turn, repo.clearPublication.bind(repo)),
      stagePublication: write(turn, repo.stagePublication.bind(repo)),
      event: write(turn, repo.event.bind(repo))},
    library:seriesLibrary(turn, () => library ??= providers.tvServices?.library ?? new PlexTvLibrary(plex())),
  };
}

function input(turn:VideoTurn) {
  const {acquisitionId} = videoAcquisitionCommand.parse(JSON.parse(turn.job.payload_json ?? "{}"));
  return {id:turn.job.id, acquisitionId};
}

function completed(source:VideoCommands, turn:VideoTurn, roots:()=>ViewRoots,
  selected:CompletedVideo["selected"], files:CompletedVideo["files"], view:CompletedVideo["view"]):CompletedVideo {
  return {active:turn.active, transaction:turn.transaction, roots, selected, files, view,
    assertStorage:storage(source,turn,roots).assertStorage};
}

function settlement(source:VideoCommands, turn:VideoTurn, repo:MovieRepo | TvRepo,
  pin:NonNullable<MovieTask["inspections"]["adding"] | TvInspectionStore["adding"]>,
  client:TorrentClient, roots:()=>ViewRoots, root:string, owner:string, validate:()=>void):WithdrawnVideo {
  const {acquisitionId,cache,location,offer,clientId} = pin;
  const {infoHash} = cache;
  const withdrawn = () => {
    const row = repo.acquisition(acquisitionId);
    return !!row?.finished_at && row.job_id === turn.job.id;
  };
  const record = () => source.registrationCache.pinned(cache,offer.provider).metadata;
  return {
    active:turn.active, withdrawn, validate, owner, root,
    pin:{acquisitionId, clientId, location:{...location}, infoHash, advertised:"infoHash" in offer ? offer.infoHash : undefined},
    client:{id:client.id, inspect:provider(turn,(ref,files) => {
      if (ref.clientId!==clientId || ref.nativeId!==infoHash) throw Error("Interrupted registration changed identity");
      return client.inspect({clientId,nativeId:infoHash},files);
    })},
    records:{torrent:(client,hash)=>client===clientId && hash===infoHash ? repo.torrent(clientId,infoHash) : null}, assertStorage:storage(source,turn,roots).assertStorage,
    metadata() {
      const {infoHash,files} = record();
      return {infoHash,files};
    },
    bind:seen => turn.transaction(() => {
      if (!withdrawn() || seen.clientId !== clientId || seen.nativeId !== infoHash)
        throw Error("Interrupted registration does not match the withdrawn acquisition");
      validate();
      return repo.bindDownload(acquisitionId,seen,location,offer.key);
    }),
  };
}

function downloadClient(source:VideoCommands, downloads: MovieRepo["downloads"] | TvRepo["downloads"], turn:VideoTurn, client:TorrentClient, media:Media,
  acquisition:VideoAttempt<Media>):MovieTask["providers"]["client"] {
  const rootId = media === "movie" ? "movies" : "tv";
  const owner = media === "movie" ? "Podible Movies" : "Podible TV";
  function linked({clientId,nativeId}:TorrentRef) {
    const row = downloads(acquisition.target_id,acquisition.id)
      .find(row=>row.client_id===clientId && row.native_id===nativeId);
    if (!row || row.ownership_tag !== owner)
      throw Error("Transfer no longer matches its saved binding");
    return torrentLocation(JSON.parse(row.location_json));
  }
  const scope = {active:turn.active,owned:linked};
  return Object.freeze({
    ...scopedDownloadClient(client,{
      active:turn.active,
      approve({ref,location,operationId,token}) {
        if (location.rootId !== rootId) throw Error("Registration root changed");
        const identity = {clientId:ref.clientId,infoHash:ref.nativeId};
        const operation = downloadAddId(identity,owner,acquisition.id,location.relativePath);
        if (operationId !== operation || !source.registrations.assertWritable(identity,token).users
            .some(user=>user.token===token && user.operationId===operation))
          throw Error("Missing registration hold for this acquisition");
      },
    }),
    files:provider(turn, (ref:TorrentRef) => client.files(ref)),
    ...scopedDownloadControls(client,scope),
    ...scopedInterruptControls(client,scope),
  });
}

function providerCache(source:VideoCommands, turn:VideoTurn) {
  const cache = source.registrationCache;
  return {
    transaction:turn.transaction, getJsonState: source.getJsonState, setJsonState: write(turn, source.setJsonState),
    registrationCache:{namespace:cache.namespace, get: cache.get, blockedUntil: cache.blockedUntil, defer: write(turn, cache.defer),
    put: write(turn, cache.put)},
  };
}

function commonProviders(source:VideoCommands, downloads: MovieRepo["downloads"] | TvRepo["downloads"], turn:VideoTurn, services:MovieServices | TvServices, media:Media,
  acquisition:VideoAttempt<Media>, adding:MovieTask["inspections"]["adding"] | TvInspectionStore["adding"]):
  Omit<MovieTask["providers"], "search" | "decider"> {
  const {stallMs, plexAttempts, plexRetryMs} = services.timing ?? {};
  return {
    client:downloadClient(source,downloads,turn,services.client,media,acquisition),
    timing:{stallMs,plexAttempts,plexRetryMs},
    probe:provider(turn, file => services.probe(file)),
    descriptor:(release,rediscover)=>downloadDescriptor({
      assertOperationActive:turn.active, deferProvider:ms=>turn.waits.deferProvider(ms),
      repo:{releaseInbox:{ entries: source.releaseInbox.entries }, registrationCache:{
        resolve(ref,provider) {
          if (!adding || adding.offer.provider!==provider || adding.cache.infoHash!==ref.infoHash ||
              adding.cache.keyDigest!==ref.keyDigest || adding.cache.row!==ref.row) throw Error("Registration metadata changed");
          return source.registrationCache.resolve(ref,provider);
        },
      }},
    },media,release,provider(turn,offer=>services.fetchMetainfo(offer)),rediscover),
  };
}

// Use the guarded transaction for the hold, assignment and settlement. The task
// receives no journal, so it cannot inspect or release another producer's hold.
function registration(source:VideoCommands, turn:VideoTurn, acquisitionId:number, owner:string, client:Download["client"]):Review["register"] {
  const journal = {
    transaction:turn.transaction,
    registrations:{
      admit: source.registrations.admit,
      release: source.registrations.release,
      assertWritable: source.registrations.assertWritable,
      settleAdd: source.registrations.settleAdd,
    },
  };
  return group => registerGroup(journal,{
    ...group,
    async prepare(...args) {
      const step = await group.prepare(...args);
      if ("history" in step || step.client !== client || step.acquisitionId !== acquisitionId || step.layout.owner !== owner)
        throw Error("Registration does not belong to this acquisition");
      return step;
    },
  });
}

function review(source:VideoCommands, stagedVersion: Review["stagedVersion"], providers:Providers, turn:VideoTurn, media:Media,
  acquisition:VideoAttempt<Media>, roots:ViewRoots, config:Review["settings"], client:Download["client"]):Omit<Review,"publish"> {
  const {id:acquisitionId,target_id:targetId,created_at:queuedAt,reason} = acquisition;
  const scope = {media,targetId};
  const attempt = media + ":" + acquisitionId;
  const {managedRoot,maximumReleaseBytes,plexSectionId} = config;
  const {transferWait,publicationWait} = turn.waits;
  const inbox = {releaseInbox:{ entries: source.releaseInbox.entries }};
  const copyWriter = {selections:{ remember: source.selections.remember }, bookReleases:{ get: source.bookReleases.get }};
  const samples = {transaction:turn.transaction,getJsonState: source.getJsonState,
  setJsonState: source.setJsonState,
  readAcquisitionEventTime: source.readAcquisitionEventTime,
  claimAcquisitionLatency: source.claimAcquisitionLatency};
  return {
    settings:{managedRoot,maximumReleaseBytes,plexSectionId}, roots:{...roots},
    generation:turn.generation, assertOperationActive:turn.active,
    ...storage(source,turn,()=>roots),
    onAcquisitionChange:providers.onAcquisitionChange && (()=>providers.onAcquisitionChange!()),
    downloadNetworkAvailable:providers.downloadNetworkAvailable && provider(turn,()=>providers.downloadNetworkAvailable!()),
    deferProvider:ms=>turn.waits.deferProvider(ms),
    transferWait:{
      location: transferWait.location.bind(transferWait),
      recovery: transferWait.recovery.bind(transferWait),
    },
    publicationWait:{assertSeal: publicationWait.assertSeal.bind(publicationWait),
    verify: publicationWait.verify.bind(publicationWait), pending:publicationWait.pending, sealed:publicationWait.sealed},
    publication:()=>source.publication(attempt,media + ":" + targetId),
    stagedVersion,
    listen(wake) {
      turn.active();
      providers.connectPublisher?.();
      const stop = providers.onPlexChange?.(plexSectionId,wake);
      return stop && (()=>stop());
    },
    viewLatency:ms=>recordViewLatency(samples,media,ms),
    publicationLatency:({completeAt,publishingEvent,publicationEvent})=>recordPublicationLatency(samples,{
      media,acquisitionId,queuedAt,completeAt,publishingEvent,publicationEvent,
    }),
    rememberCopies(offer,copies) {
      turn.transaction(()=>{ rememberSelectedCopies(copyWriter,scope,acquisitionId,offer,copies); });
    },
    approveCopies(selectedKey,promotion) {
      const id = turn.transaction(()=>approvedCopies({...copyWriter,operations:{ enqueue: source.operations.enqueue }},
        {scope,acquisitionId,selectedKey},promotion).id);
      turn.copyReady(id);
    },
    history:()=>source.candidateHistory(turn.job.id,attempt),
    recordPick:inboxId=>turn.transaction(()=>{source.releaseInbox.recordPick(inboxId,media,targetId,reason);}),
    refreshOffers:offers=>refreshFeedOffers(inbox,media,offers),
    registrationReference:(offer,bytes,hash)=>turn.transaction(()=>registrationReference({
      registrationCache:{ registration: source.registrationCache.registration },
    },offer,bytes,hash)),
    currentMetainfo:(provider,bytes)=>source.trackerAnnounces.currentMetainfo(provider,bytes),
    register:registration(source,turn,acquisitionId,media === "movie" ? "Podible Movies" : "Podible TV",client),
    repo:{
      transaction:turn.transaction,
      releaseHealth:{
        isOfferBlocked: source.releaseHealth.isOfferBlocked,
        assertEligible: source.releaseHealth.assertEligible,
      },
      rankings:{
        read(id) {
          const plan = source.rankings.read(id);
          if (plan && (typeof plan !== "object" || !("acquisitionId" in plan) || plan.acquisitionId !== attempt))
            throw Error("Ranking belongs to a different acquisition");
          return plan;
        },
        save(plan) {
          if (plan.acquisitionId !== attempt) throw Error("Ranking belongs to a different acquisition");
          // The ranking store requires the existing selection transaction.
          return source.rankings.save(plan);
        },
      },
    },
  };
}

function scopeId(id:number, expected:number) {
  if (id !== expected) throw new Error("Write outside this video acquisition");
  return expected;
}

function records(turn:VideoTurn, repo:MovieRepo | TvRepo, acquisition:VideoAttempt<Media>) {
  const {id,target_id:target} = acquisition;
  const linked = (download:number) => {
    if (!repo.downloads(target,id).some(row=>row.id === download))
      throw Error("Transfer no longer matches its saved binding");
    return download;
  };
  return {
    torrent: repo.torrent.bind(repo),
    versionDownloads: repo.versionDownloads.bind(repo),
    canInterruptDownload: repo.canInterruptDownload.bind(repo),
    downloads:(requested:number, owner?:number)=>repo.downloads(scopeId(requested,target),owner === undefined ? undefined : scopeId(owner,id)),
    bindDownload:(owner:number,...args:ParametersAfterId<MovieRepo["bindDownload"]>)=>
      turn.transaction(()=>repo.bindDownload(scopeId(owner,id),...args)),
    observeDownload:(download:number,seen:Parameters<MovieRepo["observeDownload"]>[1])=>
      turn.transaction(()=>repo.observeDownload(linked(download),seen)),
    finishAcquisition:(owner:number)=>turn.transaction(()=>repo.finishAcquisition(scopeId(owner,id))),
    decision:(owner:number,value:unknown)=>turn.transaction(()=>repo.decision(scopeId(owner,id),value)),
  };
}
type ParametersAfterId<F> = F extends (id:number, ...args:infer A)=>unknown ? A : never;

function movieTask(db: Database, jobs: JobStore, providers:Providers, turn:Turn<"movie_acquire">,
  job:ReturnType<typeof input>, family:PolicyFor<"movie">):Parameters<typeof movieInputs>[0] {
  const source = videoCommands(db, jobs);
  const repo = movies(db, jobs.writeFence(db));
  const settings = providers.getSettings();
  const {managedRoot,plexViewPath} = settings.movies;
  const roots = ()=>movieRoots(managedRoot,plexViewPath);
  const id = job.acquisitionId;
  if (turn.stage === "settle-add") {
    const pin = addIntent.parse(JSON.parse(turn.state_json ?? "null"));
    const client = providers.movieServices?.client ?? managedTransmission(managedRoot);
    return settlement(source,turn,repo,pin,client,roots,managedRoot,"Podible Movies",()=>{
      if (pin.acquisitionId !== id || pin.jobId !== turn.job.id || pin.targetId !== repo.acquisition(id)?.target_id ||
          pin.configuration !== movieConfigurationIdentity(providers.getSettings(),client.id)) throw Error("Movie registration no longer matches its request");
    });
  }
  const acquisition = repo.acquisition(id);
  if (!acquisition || acquisition.job_id !== turn.job.id) throw Error("Invalid acquisition identity");
  if (acquisition.finished_at) return completed(source,turn,roots,
    ()=>repo.publishedItems(acquisition), version=>repo.version(version)?.files ?? [],
    ()=>movieViewEntries(movieView(repo),roots()));
  const services = providers.movieServices ?? configuredMovieServices(settings,providers.modelProvider,providerCache(source,turn));
  const configuration = ()=>movieConfigurationIdentity(providers.getSettings(),services.client.id);
  const inspections = acquisitionProgress(turn.journal,turn.waits,{registration:addIntent,attachment:transferIntent,inspection:movieInspection});
  const target = acquisition.target_id;
  const candidates = {namespace:"movie-target" as const,id:String(target)};
  const common = commonProviders(source,repo.downloads.bind(repo),turn,services,"movie",acquisition,inspections.adding);
  return {
    ...review(source, () => repo.publications().find(row => row.target_id === target)?.version_id,
      providers,turn,"movie",acquisition,roots(),settings.movies,common.client),
    family,configuration,
    publish:({versionId,batch,assertActive,verification,onWithdrawn,onReconcile})=>publishMovieVersion({
      targetId:target, publisherId:id, roots:roots(), pendingIsExpected:true,
      versionId,batch,assertActive,verification,onWithdrawn,onReconcile,
      library:filmLibrary(turn,()=>services.library),
      repo:{...movieView(repo), transaction:turn.transaction,
        stagePublication: write(turn, repo.stagePublication.bind(repo)),
        selectVersion: write(turn, repo.selectVersion.bind(repo)),
        clearPublication: write(turn, repo.clearPublication.bind(repo)),
        event: write(turn, repo.event.bind(repo))},
    }),
    catalog:{
      movie: repo.movie.bind(repo), target: repo.target.bind(repo), version: repo.version.bind(repo), ...records(turn,repo,acquisition),
      demand: repo.demand.bind(repo),
      publishedVersionsForMovie: repo.publishedVersionsForMovie.bind(repo),
      importedVersion: repo.importedVersion.bind(repo),
      acquisition:owner=>repo.acquisition(scopeId(owner,id)),
      recordVersion:(owner,facts,files)=>turn.transaction(()=>repo.recordVersion(scopeId(owner,id),facts,files)),
      event:(requested,owner,...args)=>turn.transaction(()=>repo.event(scopeId(requested,target),scopeId(owner!,id),...args)),
    },
    inspections,
    providers:{
      ...common,
      search:provider(turn,movie=>services.search(movie)),
      decider:{
        select:provider(turn,input=>services.decider.select(input)),
        inspect:provider(turn,input=>services.decider.inspect(input)),
      },
    },
    candidates:{
      retryKeys:()=>source.contentLoss.retryDownloads(candidates).map(row=>row.offer_key),
      retiredDownloads:()=>source.releaseHealth.importedMovieSources(target,source.retention.retiredFileIds(target)),
      nukedVersion:()=>source.releaseHealth.currentMovieNuke(target)?.versionId,
    },
    bindVersionSource:(version,download,key)=>turn.transaction(()=>{
      if (repo.importedVersion(id)!==version) throw Error("Movie version belongs to another import attempt");
      source.releaseHealth.bindMovieVersionSource(version,download,key);
    }),
  };
}

function tvProgress(turn:VideoTurn, providers:Providers):TvInspectionStore {
  const progress = acquisitionProgress(turn.journal,turn.waits,{
    registration:tvRegistration, attachment:tvAttachment, inspection:inspectionSchema,
  });
  return Object.assign(progress,{
    prefill(downloadId:number,state:Parameters<TvInspectionStore["prefill"]>[1]) {
      const attachment = progress.attachment;
      if (!attachment || attachment.downloadId !== downloadId || attachment.shared)
        throw Error("Season pack prefill requires a private attachment");
      progress.bind({...attachment,...state});
    },
    afterBatch:providers.afterBatch && provider(turn,(phase:"probes"|"adopt")=>providers.afterBatch!(phase)),
  });
}

function tvTask(db: Database, jobs: JobStore, providers:Providers, turn:Turn<"tv_acquire">,
  job:ReturnType<typeof input>, family:PolicyFor<"tv">):Parameters<typeof tvInputs>[0] {
  const source = videoCommands(db, jobs);
  const repo = tv(db, jobs.writeFence(db));
  const settings = providers.getSettings();
  const {managedRoot,plexViewPath,plexSectionId} = settings.tv;
  const roots = ()=>tvRoots(managedRoot,plexViewPath);
  const id = job.acquisitionId;
  if (turn.stage === "settle-add") {
    const pin = tvRegistration.parse(JSON.parse(turn.state_json ?? "null"));
    const client = providers.tvServices?.client ?? managedTvTransmission(managedRoot);
    const configuration:TvTask["configuration"] = (promotion,phase)=>
      tvConfigurationIdentity(providers.getSettings(),client.id,promotion,phase);
    return settlement(source,turn,repo,pin,client,roots,managedRoot,"Podible TV",()=>{
      if (pin.acquisitionId !== id) throw Error("Missing TV registration");
      assertTvRegistration({ acquisition: repo.acquisition.bind(repo), target: repo.target.bind(repo) },configuration,pin);
    });
  }
  const acquisition = repo.acquisition(id);
  if (!acquisition || acquisition.job_id !== turn.job.id) throw Error("Invalid acquisition identity");
  if (acquisition.finished_at) return completed(source,turn,roots,
    ()=>repo.publishedItems(acquisition), version=>repo.version(version)?.files ?? [],
    ()=>tvViewEntries({ publicationViewRows: repo.publicationViewRows.bind(repo) },roots()));
  const services = providers.tvServices ?? configuredTvServices(settings,providers.modelProvider,providerCache(source,turn));
  const configuration:TvTask["configuration"] = (promotion,phase)=>
    tvConfigurationIdentity(providers.getSettings(),services.client.id,promotion,phase);
  const inspections = tvProgress(turn,providers);
  const {target_id:target,request_id:requestId} = acquisition;
  if (!requestId) throw Error("Unknown TV acquisition execution");
  const targetKey = {namespace:"tv-target" as const,id:String(target)};
  const {searchGroup} = tvIntakeSchema.parse(JSON.parse(acquisition.decision_json ?? "{}"));
  const searchKey = (wave:string) => {
    if (!searchGroup) throw Error("Missing TV search group");
    return "tv-search:" + searchGroup + ":" + wave;
  };
  const common = commonProviders(source,repo.downloads.bind(repo),turn,services,"tv",acquisition,inspections.adding);
  return {
    ...review(source, () => repo.publications().find(row => row.target_id === target)?.version_id,
      providers,turn,"tv",acquisition,roots(),settings.tv,common.client),
    family,configuration,
    destination:()=>createHash("sha256").update(JSON.stringify([
      roots(),settings.movies.plexUrl,plexSectionId,services.client.id,target,requestId,
    ])).digest("hex"),
    publish:({versionId,batch,assertActive,verification,onWithdrawn,onReconcile,guard,wanted})=>publishTvVersion({
      targetId:target, roots:roots(), pendingIsExpected:true,
      versionId,batch,assertActive,verification,onWithdrawn,onReconcile,guard,wanted,
      library:seriesLibrary(turn,()=>services.library),
      repo:{transaction:turn.transaction,
        publicationViewRows: repo.publicationViewRows.bind(repo),
        entry: repo.entry.bind(repo),
        target: repo.target.bind(repo),
        version: repo.version.bind(repo),
        publications: repo.publications.bind(repo),
        stagedVersion: repo.stagedVersion.bind(repo),
        activeEpisodes: repo.activeEpisodes.bind(repo),
        stagePublication: write(turn, repo.stagePublication.bind(repo)),
        promotePublication: write(turn, repo.promotePublication.bind(repo)),
        abortPublication: write(turn, repo.abortPublication.bind(repo)),
        clearPublication: write(turn, repo.clearPublication.bind(repo)),
        event: write(turn, repo.event.bind(repo))},
    }),
    catalog:{
      ...records(turn,repo,acquisition), transaction:turn.transaction,
      entry: repo.entry.bind(repo),
      target: repo.target.bind(repo),
      requestById: repo.requestById.bind(repo),
      episode: repo.episode.bind(repo),
      version: repo.version.bind(repo),
      activeEpisodes: repo.activeEpisodes.bind(repo),
      missingEpisodes: repo.missingEpisodes.bind(repo),
      requestedEpisodeIds: repo.requestedEpisodeIds.bind(repo),
      batchDemand: repo.batchDemand.bind(repo),
      episodeRejections: repo.episodeRejections.bind(repo),
      acquisition:owner=>repo.acquisition(scopeId(owner,id)),
      acquisitionDownloads:owner=>repo.acquisitionDownloads(scopeId(owner,id)),
      event:(requested,owner,...args)=>turn.transaction(()=>repo.event(scopeId(requested,target),scopeId(owner!,id),...args)),
      recordVersion:(owner,facts,files)=>turn.transaction(()=>repo.recordVersion(scopeId(owner,id),facts,files)),
      recordEpisodeRejection:(owner,...args)=>turn.transaction(()=>repo.recordEpisodeRejection(scopeId(owner,id),...args)),
      recordPackEvidence:(download,evidence)=>turn.transaction(()=>{
        if (!repo.acquisitionDownloads(id).some(row=>row.id===download)) throw Error("TV transfer changed");
        repo.recordPackEvidence(download,evidence);
      }),
    },
    inspections,
    providers:{
      ...common,
      search:provider(turn,(entry,episodes)=>services.search(entry,undefined,episodes)),
      decider(entry,mode) {
        const decisions = services.decider(entry,mode);
        return {
          select:provider(turn,input=>decisions.select(input)),
          inspect:provider(turn,input=>decisions.inspect(input)),
          matchPack:decisions.matchPack && provider(turn,input=>decisions.matchPack!(input)),
        };
      },
    },
    promotion:{
      promotionAllowed:()=>tvSeasonPackPromotionTargets({ getJsonState: source.getJsonState }).has(target),
      seasonScope:season=>readTvSeasonPromotion({
        tv:{
          target: repo.target.bind(repo),
          requestById: repo.requestById.bind(repo),
          entry: repo.entry.bind(repo),
          wantedEpisodeIds: repo.wantedEpisodeIds.bind(repo),
          activeEpisodes: repo.activeEpisodes.bind(repo),
        },
        retention:{ get: source.retention.get },
      },target,requestId,season),
      resolve:provider(turn, tmdbId=>(services.seasonCatalog ?? configuredTvCatalog(settings,{fresh:true})).resolve(tmdbId)),
    },
    evicted:()=>source.retention.get(targetKey)?.desiredPresence === "evicted",
    sources:{
      reusableSources:ids=>reusableTvSources({
        tv:{ versionSources: repo.versionSources.bind(repo) }, releaseHealth:{ isOfferBlocked: source.releaseHealth.isOfferBlocked },
        jobExecutionGeneration: source.jobExecutionGeneration, getJsonState: source.getJsonState,
      },target,id,ids),
      retryHashes:()=>source.contentLoss.retryDownloads(targetKey).map(row=>row.native_id),
    },
    livePacks() {
      const rows = repo.siblingPackEvidence(target,id).map(row=>({
        id:row.torrent_id,evidence:row.source_json,jobs:JSON.parse(row.job_ids_json) as number[],
      }));
      const statuses = source.getJobStatuses(rows.flatMap(row=>row.jobs));
      return rows.flatMap(row=>{
        const jobs = row.jobs.filter(job=>["queued","running"].includes(statuses.get(job) ?? ""));
        return jobs.length ? [{...row,jobs}] : [];
      });
    },
    searchCache:{
      fingerprint:entry=>createHash("sha256").update(JSON.stringify([providers.getSettings(),entry.key,entry.title])).digest("hex"),
      read:wave=>source.getJsonState(searchKey(wave)),
      save:(wave,page)=>turn.transaction(()=>{ source.setJsonState(searchKey(wave),page); }),
    },
    continueBatch:(owner,ids,excluded)=>turn.transaction(()=>{
      if (repo.requestById(owner)?.target_id !== target) throw Error("TV continuation belongs to another target");
      const admission = {tv:{ acquisition: repo.acquisition.bind(repo) }, admit: source.admit};
      const next = excluded ? [queueTvPackFallback(admission,owner,ids,excluded)] : queueTvSeasons(admission,owner,"recovery",ids);
      return next.flatMap(({shared,acquisition:{job_id:child}})=>shared || child===null ? [] :
        [()=>turn.transaction(()=>{source.linkContinuation(turn.job.id,child);})]);
    }),
    saveProof:(prefix,proof)=>turn.transaction(()=>{ source.crossSeed.saveTvProof(id,turn.job.id,prefix,proof); }),
    isContentFileBlocked:file=>source.releaseHealth.isContentFileBlocked(file),
  };
}

export function movieEvidence(db:Database, providers:Providers, family:PolicyFor<"movie">, turn:VideoTurn, jobs:JobStore) {
  const job = input(turn);
  return evidence(movieInputs, {dependencies:movieTask(db,jobs,providers,turn,job,family),input:job});
}

export function tvEvidence(db:Database, providers:Providers, family:PolicyFor<"tv">, turn:VideoTurn, jobs:JobStore) {
  const job = input(turn);
  return evidence(tvInputs, {dependencies:tvTask(db,jobs,providers,turn,job,family),input:job});
}

export function reconciliationBindings(db: Database, providers:Providers) {
  return [
    bind("movie_reconcile",reconcileMovies, (turn, jobs) => ({dependencies:movieRecovery(db,jobs,providers,turn),input:undefined})),
    bind("tv_reconcile",reconcileTv, (turn, jobs) => ({dependencies:tvRecovery(db,jobs,providers,turn),input:undefined})),
  ] as const;
}
