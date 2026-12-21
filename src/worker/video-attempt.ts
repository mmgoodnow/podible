import { acquisitionSubject, continueItems, settlement } from "@podible/engine/acquisition";
import type { SelectionGrant } from "./acquisition-types";
import type { VideoProbe } from "@podible/video/facts";
import { videoQualityPolicySchema } from "@podible/video/quality";
import type { VideoAttempt } from "@podible/application/video-attempt";
import type { PolicyFor } from "./family-policy";
import type { PublicationGuard, PublicationRequest, ViewRoots } from "../media/publication";
import type { ReleaseOffer, ReleaseSearch } from "../media/offers";
import type { ReleaseHealthRepo } from "../media/release-health";
import type { downloadDescriptor } from "../media/release-retrieval";
import type { TorrentClient } from "../media/torrent-client";
import type { Download } from "../media/transfer-manager";
import type { RegistrationCacheRef } from "../db/registration-cache";
import type { SyncTransactionCallback } from "../db-transaction";
import type { MovieRepo } from "../movies/repo";
import type { TvRepo } from "../tv/repo";
import { movieCandidates, movieRequest } from "../movies/acquisition-input";
import type { MovieDecider } from "../movies/operations";
import type { Movie } from "../movies/types";
import { recoveryProbes, tvPromotionChecks, tvRequest, tvSnapshot, type StalledPack } from "../tv/acquisition-input";
import type { TvInspectionStore } from "../tv/inspection";
import type { TvEntry, TvEpisode } from "../tv/types";
import type { TvDecider } from "../tv/agents";
import type { acquisitionProgress, TransferWait } from "./transfer-wait";
import type { PublicationWait } from "./publication-wait";
import type { addIntent, transferIntent, MovieInspection } from "../movies/acquisition-state";
import { pendingProjection } from "./media-completion";

export type MovieProgress = ReturnType<typeof acquisitionProgress<
  ReturnType<typeof addIntent.parse>, ReturnType<typeof transferIntent.parse>, MovieInspection>>;
export type VideoJob = {id:number; acquisitionId:number};

type VideoProviders = {
  client: Download["client"] & Pick<TorrentClient,
    "files" | "resume" | "resumeWhenStable" | "quiesce" | "sealDownload" | "recheck">;
  descriptor(release:Parameters<typeof downloadDescriptor>[2], rediscover?:()=>Promise<ReleaseSearch>):ReturnType<typeof downloadDescriptor>;
  probe(file:string):Promise<VideoProbe>;
  timing?: {stallMs?:number; plexAttempts?:number; plexRetryMs?:number};
};

export type Review = SelectionGrant & {
  register:import("./download-plan").RegisterGroup;
  settings: {managedRoot:string; maximumReleaseBytes?:number|null; plexSectionId:string};
  roots: ViewRoots;
  generation: number | null;
  assertOperationActive():void;
  prepareStorage(): Promise<void>;
  assertStorage(): Promise<void>;
  onAcquisitionChange?(): void;
  downloadNetworkAvailable?(): Promise<boolean>;
  deferProvider(ms:number):never;
  transferWait:TransferWait;
  publicationWait:PublicationWait;
  publication():string | null | undefined;
  stagedVersion():number|undefined;
  publish(input:Required<Pick<PublicationRequest, "versionId" | "batch" | "assertActive" |
    "verification" | "onWithdrawn" | "onReconcile">> & {
    guard?:PublicationGuard;
    wanted?():number[]|undefined;
  }):Promise<boolean>;
  listen(wake:()=>void): (()=>void)|undefined;
  viewLatency(ms:number):void;
  publicationLatency(input:{completeAt?:string|null; publishingEvent:string; publicationEvent:string}):void;
  rememberCopies(offer:ReleaseOffer, copies:ReleaseOffer[]):void;
  approveCopies(key:string, promotion?:{
    rankingId():string|undefined;
    readRanking(key:string,id:string):{offer:ReleaseOffer; review:{matchingOffers?:ReleaseOffer[]}};
  }):void;
  recordPick(inboxId:number|undefined):void;
  registrationReference(offer:ReleaseOffer, metainfo:Uint8Array, hash:string):RegistrationCacheRef|null;
  refreshOffers(offers:ReleaseOffer[]):ReleaseOffer[];
  currentMetainfo(provider:string, bytes:Uint8Array):Uint8Array;
  repo: {
    transaction<T>(write:SyncTransactionCallback<T>):T;
    releaseHealth:Pick<ReleaseHealthRepo,"isOfferBlocked" | "assertEligible">;
  };
};

export interface MovieTask extends Review {
  family:PolicyFor<"movie">;
  catalog: Pick<MovieRepo, "target" | "movie" | "demand" | "version" | "downloads" |
    "acquisition" | "decision" | "event" | "finishAcquisition" | "recordVersion" | "importedVersion" |
    "torrent" | "observeDownload" | "bindDownload" | "canInterruptDownload" | "versionDownloads" |
    "publishedVersionsForMovie">;
  providers: VideoProviders & {
    search(movie:Movie):Promise<ReleaseSearch>;
    decider:MovieDecider;
  };
  inspections:MovieProgress;
  configuration():string;
  candidates:Parameters<typeof movieCandidates>[1];
  bindVersionSource(version:number, download:number, key:string):void;
}

type SearchPage = {fingerprint:string; capturedAt:number; value:ReleaseSearch};

export interface TvTask extends Review {
  family:PolicyFor<"tv">;
  catalog: Pick<TvRepo, "target" | "entry" | "episode" | "requestById" | "version" | "downloads" |
    "missingEpisodes" | "activeEpisodes" | "batchDemand" | "requestedEpisodeIds" | "episodeRejections" |
    "acquisition" | "decision" | "event" | "finishAcquisition" | "recordVersion" | "recordEpisodeRejection" |
    "torrent" | "observeDownload" | "bindDownload" | "canInterruptDownload" | "versionDownloads" |
    "acquisitionDownloads" | "recordPackEvidence" | "transaction">;
  providers: VideoProviders & {
    search(entry:TvEntry, episodes?:TvEpisode[]):Promise<ReleaseSearch>;
    decider(entry:TvEntry, mode?:"feed-only"):TvDecider;
  };
  inspections:TvInspectionStore;
  configuration:Parameters<typeof tvRequest>[2];
  destination():string;
  evicted():boolean;
  promotion:Parameters<typeof tvPromotionChecks>[0];
  sources:Parameters<typeof tvSnapshot>[1];
  livePacks():{id:number; evidence:string; jobs:number[]}[];
  searchCache: {
    fingerprint(entry:Pick<TvEntry,"key"|"title">):string;
    read(wave:string): SearchPage|null;
    save(wave:string,page:SearchPage):void;
  };
  continueBatch(owner:number,ids:number[],excluded?:StalledPack[]):Array<() => void>;
  saveProof(prefix:string,source:import("../tv/source-reuse").TvSource):void;
  isContentFileBlocked(id:string):boolean;
}

function videoExecution<Stage extends string>(ctx: Review, media:"movie"|"tv",
  acquisition: VideoAttempt<"movie"|"tv">,
  repo: { event(target: number, owner: number, key: string, stage: Stage, message: string): void },
  validate: () => void,
) {
  const active = () => {
    ctx.assertOperationActive();
    validate();
  };
  const emit = (key: string, stage: Stage, message: string) => {
    active();
    const prefix = media === "movie" ? "acquisition" : "tv-acquisition";
    repo.event(acquisition.target_id, acquisition.id, `${prefix}:${acquisition.id}:${key}`, stage, message);
    ctx.onAcquisitionChange?.();
  };
  const startReview = async (prior: { priorKeys: string[]; priorHashes: string[] }, manualKey?: string) => {
    active();
    await ctx.prepareStorage();
    await ctx.assertStorage();
    active();
    const history = ctx.history();
    history.exclude(prior.priorKeys.filter(key => key !== manualKey), manualKey ? [] : prior.priorHashes);
    return history;
  };
  active();
  return { active, emit, startReview };
}

export async function prepareMovie(ctx:MovieTask, job:VideoJob) {
  const {catalog:repo, providers:services, settings, roots} = ctx;
  const acquisition = repo.acquisition(job.acquisitionId);
  if (!acquisition || acquisition.job_id !== job.id || acquisition.finished_at) throw Error("Invalid acquisition identity");
  const {verifying, recordedVersion} = pendingProjection("movie", acquisition.id, ctx.publication(), ctx.publicationWait.pending);
  const { target, movie, assertDemand } = movieRequest(repo, acquisition);
  const identity = ctx.configuration;
  const configuration = identity();
  const { active, emit, startReview } = videoExecution(ctx, "movie", acquisition, repo, () => {
    if (identity() !== configuration)
      throw new Error("Movie storage/client configuration changed; start a new acquisition");
    assertDemand();
  });
  if (verifying && (verifying.configuration !== configuration ||
      verifying.items.length !== 1 || verifying.items[0] !== target.id))
    throw new Error("Pending movie publication changed identity");
  const candidates = movieCandidates(repo, ctx.candidates, acquisition, target, job.id);
  const { initial, manual, current, replacingNukedCurrent } = candidates;
  const assertChoice = () => {
    active();
    candidates.assertChoice();
  };
  const policy = videoQualityPolicySchema.parse(initial.policy);
  const scope = ctx.scope();
  if (scope.items[0]?.active !== (initial.currentVersionId === null ? null : "movie:" + initial.currentVersionId))
    throw Error("Movie selection changed during review");
  const subject = acquisitionSubject(ctx.family,movie.id,{targetId:target.id,policyKey:target.policy_key},scope,active);
  const history = await startReview(initial, manual.manualOffer?.key);
  return {
    subject,
    ctx, job, services, repo, acquisition, target, movie, settings, roots, configuration,
    active, assertChoice, manual, recordedVersion, initial, policy, current, replacingNukedCurrent, emit,
    history,
  };
}

export type MovieRun = NonNullable<Awaited<ReturnType<typeof prepareMovie>>>;

export async function prepareTv(ctx:TvTask, job:VideoJob) {
  const {catalog:repo, providers:services, settings, roots, inspections} = ctx;
  const acquisition = repo.acquisition(job.acquisitionId);
  if (!acquisition || acquisition.job_id !== job.id || acquisition.finished_at) throw Error("Invalid acquisition identity");
  const {verifying, recordedVersion} = pendingProjection("tv", acquisition.id, ctx.publication(), ctx.publicationWait.pending);
  const request = tvRequest(repo, acquisition, ctx.configuration, ctx.evicted);
  const { target, entry, requestId, intake, promotion, scope, missing } = request;
  const resumeInspection = inspections.resume;
  const pending = inspections.attachment;
  const adding = inspections.adding;
  const resumed = resumeInspection ?? pending ?? adding;
  // A sibling batch increments the series revision when it publishes. Pin
  // policy and request identity, then recheck the exact episodes below.
  const expected = verifying?.promotion ?? scope();
  const registration = scope("add");
  // A changed approval must reach the promotion guard to undo staged links,
  // but only on the original filesystem and server. Never pin credentials.
  const destination = promotion ? ctx.destination() : expected;
  if (verifying && (verifying.configuration !== destination || !!verifying.promotion !== !!promotion))
    throw new Error("Pending TV publication changed identity");
  if (resumed && (resumed.acquisitionId !== acquisition.id ||
      (resumed.configuration !== expected && (!adding || resumed.configuration !== registration)) ||
      (promotion && resumed.revision !== target.revision)))
    throw new Error("TV configuration or request changed while inspecting");
  const { active, emit, startReview } = videoExecution(ctx, "tv", acquisition, repo, () => {
    // Promotion checks intent separately. Scope changes must not prevent view rollback on the original roots.
    if (promotion) return;
    if (scope() !== expected) throw new Error("TV configuration changed during acquisition");
    request.assertDemand();
  });
  const { promotionAllowed, promotionScope, promotionSelection, verifyRoster } =
    tvPromotionChecks(ctx.promotion, repo, request, expected);
  const retain = settlement({
    transaction:write=>ctx.repo.transaction(write),
    record:(_,reason)=>emit(promotion ? "promotion-retained" : "waiting","retained",reason!),
    close:()=>repo.finishAcquisition(acquisition.id),
  });
  const snapshot = await tvSnapshot(repo, ctx.sources, acquisition, request, active, resumed, verifying, recordedVersion);
  if (resumed && JSON.stringify(snapshot.episodeIds) !== JSON.stringify(resumed.episodeIds))
    throw new Error("TV episode scope changed during inspection");
  if (resumed && !intake.batchEpisodeIds) {
    // A converted transfer may predate admission by batch. Only the checked
    // checkpoint, never the entire season request, authorizes this coverage.
    intake.batchEpisodeIds = snapshot.episodeIds;
    repo.decision(acquisition.id,intake);
  }
  const episodes = snapshot.episodeIds.map(id => repo.episode(id, entry.id)!);
  // Multiple episodes from one season would still produce a season-wide ID
  // query. Probe distinct episode coordinates, while selecting for the group.
  const packProbes = intake.stalledPacks ? recoveryProbes(episodes) : [];
  const policy = videoQualityPolicySchema.parse(snapshot.policy);
  if (!episodes.length && !promotion) {
    retain("exhausted",missing().length ? "Waiting for requested episodes to air and arrive in indexer feeds" : "All requested episodes are already available");
    return null;
  }
  const demand = ctx.scope();
  const episodeKey = (id:number) => `tv:${target.id}:${id}`;
  const order = new Map(snapshot.episodeIds.map((id, index) => [episodeKey(id), index]));
  demand.items.sort((a,b) => order.get(a.id)! - order.get(b.id)!);
  const subject = acquisitionSubject(ctx.family,entry.id,{
    targetId:target.id,policyKey:target.policy_key,episodeIds:snapshot.episodeIds,
  },demand,active);
  const history = await startReview(snapshot);
  if (promotion && !recordedVersion) {
    const selection = promotionSelection();
    // A resumed transfer passed admission. Publication still checks the
    // live roster and selection before changing what is available.
    if (!selection || (!resumed && !await verifyRoster(selection)) || !promotionScope()) {
      retain("exhausted","Complete authoritative TV season scope could not be verified; existing episodes retained");
      return null;
    }
  }
  for (const row of [...intake.unsupported ?? [],...intake.stalledPacks ?? []])
    history.exclude([row.key],[row.hash]);
  const continuation = {
    request:requestId,owners:() => repo.batchDemand(acquisition),
    enqueue:ctx.continueBatch,
    link:(linkChild:()=>void) => linkChild(),
  };
  const recover = (ids:number[],excluded?:StalledPack[]) => continueItems(continuation,ids,excluded);
  let retained:string|undefined;
  return {
    episodeKey, subject,
    ctx, job, services, inspections, acquisition, repo, target, entry, requestId, intake,
    promotion, settings, roots, expected, registration, destination, resumeInspection, pending, adding, resumed, active,
    emit, promotionAllowed, promotionScope, promotionSelection, verifyRoster,
    get retained() { return retained; },
    stopPromotion(reason:string) { retained = reason; return "done" as const; },
    snapshot, episodes, packProbes, policy, history, missing, recover, recordedVersion,
  };
}

export type TvRun = NonNullable<Awaited<ReturnType<typeof prepareTv>>>;
