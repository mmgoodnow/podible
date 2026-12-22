import { acquisitionSubject, continueItems } from "@podible/engine/acquisition";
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
import type { addIntent, MovieInspection } from "../movies/acquisition-state";
import { pendingProjection } from "./media-completion";

export type MovieProgress = ReturnType<typeof acquisitionProgress<
  ReturnType<typeof addIntent.parse>, MovieInspection["transfer"], MovieInspection>>;
export type VideoJob = {id:number; acquisitionId:number};

type VideoProviders = {
  client: Download["client"] & Pick<TorrentClient,
    "files" | "resume" | "resumeWhenStable" | "quiesce" | "sealDownload" | "recheck">;
  descriptor(release:Parameters<typeof downloadDescriptor>[2], rediscover?:()=>Promise<ReleaseSearch>):ReturnType<typeof downloadDescriptor>;
  probe(file:string):Promise<VideoProbe>;
  timing?: {stallMs?:number; plexAttempts?:number; plexRetryMs?:number};
};

export type Review = SelectionGrant & {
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

type VideoRecords = "target" | "version" | "downloads" | "acquisition" | "decision" | "event" |
  "finishAcquisition" | "recordVersion" | "torrent" | "observeDownload" | "bindDownload" |
  "canInterruptDownload" | "versionDownloads";

export interface MovieTask extends Review {
  family:PolicyFor<"movie">;
  catalog: Pick<MovieRepo, VideoRecords | "movie" | "demand" | "importedVersion" | "publishedVersionsForMovie">;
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
  catalog: Pick<TvRepo, VideoRecords | "entry" | "episode" | "requestById" | "missingEpisodes" | "activeEpisodes" |
    "batchDemand" | "requestedEpisodeIds" | "episodeRejections" | "recordEpisodeRejection" |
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

function videoSnapshot<A extends VideoAttempt<"movie" | "tv">, Stage extends string>(
  media: "movie" | "tv", job: VideoJob, ctx: Review & { catalog: {
    acquisition(id: number): A | null;
    event(target: number, owner: number, key: string, stage: Stage, message: string): void;
  } },
) {
  const { catalog, settings, roots } = ctx;
  const acquisition = catalog.acquisition(job.acquisitionId);
  if (!acquisition || acquisition.id !== job.acquisitionId || acquisition.job_id !== job.id || acquisition.finished_at)
    throw Error("Invalid acquisition identity");
  const { verifying, recordedVersion } = pendingProjection(media, acquisition.id, ctx.publication(), ctx.publicationWait.pending);
  const { id, target_id } = acquisition;
  const prefix = media === "movie" ? "acquisition" : "tv-acquisition";

  function guard(validate: () => void) {
    const active = () => {
      ctx.assertOperationActive();
      validate();
    };
    const commit = (key: string, stage: Stage, message: string, finish?: () => void) => {
      ctx.repo.transaction(() => {
        active();
        catalog.event(target_id, id, `${prefix}:${id}:${key}`, stage, message);
        finish?.();
      });
      ctx.onAcquisitionChange?.();
    };
    active();
    return { active, commit, emit: (key: string, stage: Stage, message: string) => commit(key, stage, message) };
  }
  return { verifying, guard, base: { job, settings, roots, acquisition, recordedVersion } };
}

async function review(ctx: Review, active: () => void, prior: { priorKeys: string[]; priorHashes: string[] }, manualKey?: string) {
  active();
  await ctx.prepareStorage();
  await ctx.assertStorage();
  active();
  const history = ctx.history();
  history.exclude(prior.priorKeys.filter(key => key !== manualKey), manualKey ? [] : prior.priorHashes);
  return history;
}

export async function prepareMovie(ctx: MovieTask, job: VideoJob) {
  const { catalog: repo, providers: services } = ctx;
  const { base, verifying, guard } = videoSnapshot("movie", job, ctx);
  const { acquisition } = base;
  const { target, movie, assertDemand } = movieRequest(repo, acquisition);
  const identity = ctx.configuration;
  const configuration = identity();
  const { active, emit } = guard(() => {
    if (identity() !== configuration)
      throw new Error("Movie storage/client configuration changed; start a new acquisition");
    assertDemand();
  });
  if (verifying && (verifying.configuration !== configuration ||
      verifying.items.length !== 1 || verifying.items[0] !== target.id))
    throw new Error("Pending movie publication changed identity");

  const candidates = movieCandidates(repo, ctx.candidates, acquisition, target, job.id);
  const { initial, manual } = candidates;
  const policy = videoQualityPolicySchema.parse(initial.policy);
  const scope = ctx.scope();
  if (scope.items[0]?.active !== (initial.currentVersionId === null ? null : "movie:" + initial.currentVersionId))
    throw Error("Movie selection changed during review");
  const subject = acquisitionSubject(ctx.family, movie.id, { targetId: target.id, policyKey: target.policy_key }, scope, active);
  const history = await review(ctx, active, initial, manual.manualOffer?.key);
  return {
    ...base, ctx, services, repo, target, movie, configuration, active, emit, subject, policy, history,
    ...candidates,
    assertChoice() {
      active();
      candidates.assertChoice();
    },
  };
}

export type MovieRun = Awaited<ReturnType<typeof prepareMovie>>;

export async function prepareTv(ctx: TvTask, job: VideoJob) {
  const { catalog: repo, providers: services, inspections } = ctx;
  const { base, verifying, guard } = videoSnapshot("tv", job, ctx);
  const { acquisition, recordedVersion } = base;
  const request = tvRequest(repo, acquisition, ctx.configuration, ctx.evicted);
  const { target, entry, requestId, intake, promotion, scope, missing } = request;
  const { resume: resumeInspection, attachment: pending, adding } = inspections;
  const resumed = resumeInspection ?? pending ?? adding;

  // Sibling batches can advance the series revision. Only promotion pins it.
  const expected = verifying?.promotion ?? scope();
  const registration = scope("add");
  const destination = promotion ? ctx.destination() : expected;
  if (verifying && (verifying.configuration !== destination || !!verifying.promotion !== !!promotion))
    throw new Error("Pending TV publication changed identity");
  if (resumed && (resumed.acquisitionId !== acquisition.id ||
      (resumed.configuration !== expected && (!adding || resumed.configuration !== registration)) ||
      (promotion && resumed.revision !== target.revision)))
    throw new Error("TV configuration or request changed while inspecting");
  const { active, emit, commit } = guard(() => {
    // The promotion guard must still be able to roll back on the original roots after withdrawal.
    if (promotion) return;
    if (scope() !== expected) throw new Error("TV configuration changed during acquisition");
    request.assertDemand();
  });
  const checks = tvPromotionChecks(ctx.promotion, repo, request, expected);
  const snapshot = await tvSnapshot(repo, ctx.sources, acquisition, request, active, resumed, verifying, recordedVersion);
  const { episodeIds } = snapshot;
  if (resumed && JSON.stringify(episodeIds) !== JSON.stringify(resumed.episodeIds))
    throw new Error("TV episode scope changed during inspection");
  if (resumed && !intake.batchEpisodeIds) {
    // Only the verified checkpoint can supply coverage for a transfer predating batch admission.
    active();
    intake.batchEpisodeIds = episodeIds;
    repo.decision(acquisition.id, intake);
  }
  const retain = (reason: string) => {
    commit(promotion ? "promotion-retained" : "waiting", "retained", reason, () => repo.finishAcquisition(acquisition.id));
    return null;
  };
  const policy = videoQualityPolicySchema.parse(snapshot.policy);
  if (!episodeIds.length && !promotion)
    return retain(missing().length ? "Waiting for requested episodes to air and arrive in indexer feeds" :
      "All requested episodes are already available");

  const episodes = episodeIds.map(id => repo.episode(id, entry.id)!);
  const episodeKey = (id: number) => `tv:${target.id}:${id}`;
  const demand = ctx.scope();
  const order = new Map(episodeIds.map((id, index) => [episodeKey(id), index]));
  demand.items.sort((a, b) => order.get(a.id)! - order.get(b.id)!);
  const subject = acquisitionSubject(ctx.family, entry.id, {
    targetId: target.id, policyKey: target.policy_key, episodeIds,
  }, demand, active);
  const history = await review(ctx, active, snapshot);
  if (promotion && !recordedVersion) {
    const selection = checks.promotionSelection();
    if (!selection || (!resumed && !await checks.verifyRoster(selection)) || !checks.promotionScope())
      return retain("Complete authoritative TV season scope could not be verified; existing episodes retained");
  }
  for (const row of [...intake.unsupported ?? [], ...intake.stalledPacks ?? []])
    history.exclude([row.key], [row.hash]);
  if (snapshot.consumedSources)
    emit("sources-consumed", "retained",
      `Skipped ${snapshot.consumedSources} verified source(s): no unused playable members for missing requested episodes`);

  let retained: string | undefined;
  return {
    ...base, ctx, services, repo, inspections, target, entry, requestId, intake, promotion, expected, registration,
    destination, resumeInspection, pending, adding, resumed, active, emit, ...checks,
    subject, episodeKey, snapshot, episodes, policy, history, missing,
    packProbes: intake.stalledPacks ? recoveryProbes(episodes) : [],
    get retained() { return retained; },
    stopPromotion(reason: string) { retained = reason; return "done" as const; },
    recover(ids: number[], excluded?: StalledPack[]) {
      continueItems({
        request: requestId, owners: () => repo.batchDemand(acquisition),
        enqueue: ctx.continueBatch, link: linkChild => linkChild(),
      }, ids, excluded);
    },
  };
}

export type TvRun = NonNullable<Awaited<ReturnType<typeof prepareTv>>>;
