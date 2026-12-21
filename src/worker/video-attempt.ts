import type { Stores } from "../runtime/capabilities";
import type { WorkerTask } from "./context";
import { createHash } from "node:crypto";
import { acquisitionSubject, continueItems, settlement } from "@podible/engine/acquisition";
import { videoQualityPolicySchema } from "@podible/video/quality";
import type { JobRow } from "../app-types";
import { movieFamily, tvFamily } from "../media/formats";
import type { ViewRoots } from "../media/publication";
import { videoAcquisitionCommand, type VideoAttempt } from "@podible/application/video-attempt";
import { assertVideoStorage, prepareVideoStorage } from "../media/video-storage";
import { movieCandidates, movieConfigurationIdentity, movieRequest, movieRoots } from "../movies/acquisition-input";
import type { MovieServices } from "../movies/operations";
import { movieViewEntries } from "../movies/publication";
import {
  queueTvPackFallback, queueTvSeasons, recoveryProbes, tvPromotionChecks, tvRequest, tvSnapshot, type StalledPack,
} from "../tv/acquisition-input";
import type { TvInspectionStore } from "../tv/inspection";
import { tvRoots, tvViewEntries } from "../tv/publication";
import type { TvServices } from "../tv/runtime";
import { pendingProjection, recoverPublishedView } from "./media-completion";

type View = Parameters<typeof recoverPublishedView<ViewRoots>>[1];
type Media = "movie" | "tv";

// A restart after promotion reconciles the published files. It must never
// take a new snapshot or return to discovery, even if new demand arrived.
async function openVideoAttempt<A extends VideoAttempt<Media>>(
  ctx: Parameters<typeof recoverPublishedView>[0] & Parameters<typeof pendingProjection>[0], job: JobRow, media: Media, repo: {
    acquisition(id: number): A | null;
    publishedItems(attempt: A): ReturnType<View["selected"]>;
    version(id: number): { files: ReturnType<View["files"]> } | null;
  }, view: View["view"],
) {
  const settings = ctx.getSettings();
  const roots = () => media === "movie"
    ? movieRoots(settings.movies.managedRoot, settings.movies.plexViewPath)
    : tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath);
  const { acquisitionId } = videoAcquisitionCommand.parse(JSON.parse(job.payload_json ?? "{}"));
  const acquisition = repo.acquisition(acquisitionId);
  if (!acquisition || acquisition.job_id !== job.id) throw Error("Invalid acquisition identity");
  if (acquisition.finished_at) {
    await recoverPublishedView(ctx, {
      roots, view, selected: () => repo.publishedItems(acquisition), files: id => repo.version(id)?.files ?? [],
    });
    return null;
  }
  return { settings, acquisition, roots: roots(), ...pendingProjection(ctx, media, acquisition.target_id, acquisition.id) };
}

function videoExecution<Stage extends string>(ctx: WorkerTask<"candidateHistory" | "getJsonState" | "setJsonState">, job: JobRow, media: Media,
  attempt: { acquisition: VideoAttempt<Media>; roots: ViewRoots },
  repo: { event(target: number, owner: number, key: string, stage: Stage, message: string): void },
  validate: () => void,
) {
  const { acquisition, roots } = attempt;
  const active = () => {
    ctx.assertOperationActive?.();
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
    await prepareVideoStorage(ctx.repo, roots.contentRoot);
    await assertVideoStorage(ctx.repo, roots.contentRoot);
    active();
    const history = ctx.repo.candidateHistory(job.id, media + ":" + acquisition.id);
    history.exclude(prior.priorKeys.filter(key => key !== manualKey), manualKey ? [] : prior.priorHashes);
    return history;
  };
  active();
  return { active, emit, startReview };
}

type VideoTask = Parameters<typeof openVideoAttempt>[0] & Parameters<typeof videoExecution>[0]
  & Stores<"releaseHealth" | "registrationCache" | "registrations" | "rankings" | "jobExecutionGeneration"
    | "releaseInbox" | "trackerAnnounces" | "retention" | "contentLoss" | "bookReleases" | "selections"
    | "claimAcquisitionLatency" | "readAcquisitionEventTime">
  & { repo: Parameters<typeof import("../media/reuse-dispatch").approvedCopies>[0] };

export async function prepareMovie(ctx: VideoTask & Stores<"movies">, job: JobRow, services: MovieServices) {
  const repo = ctx.repo.movies;
  const attempt = await openVideoAttempt(ctx, job, "movie", repo, roots => movieViewEntries(repo, roots));
  if (!attempt) return null;
  const { settings, acquisition, roots, verifying, recordedVersion } = attempt;
  const { target, movie, assertDemand } = movieRequest(repo, acquisition);
  const identity = () => movieConfigurationIdentity(ctx.getSettings(), services.client.id);
  const configuration = identity();
  const { active, emit, startReview } = videoExecution(ctx, job, "movie", attempt, repo, () => {
    if (identity() !== configuration)
      throw new Error("Movie storage/client configuration changed; start a new acquisition");
    assertDemand();
  });
  if (verifying && (verifying.configuration !== configuration ||
      verifying.items.length !== 1 || verifying.items[0] !== target.id))
    throw new Error("Pending movie publication changed identity");
  const candidates = movieCandidates(ctx.repo, acquisition, target, job.id);
  const { initial, manual, current, replacingNukedCurrent } = candidates;
  const assertChoice = () => {
    active();
    candidates.assertChoice();
  };
  const policy = videoQualityPolicySchema.parse(initial.policy);
  const subject = acquisitionSubject(movieFamily,movie.id,target.id,current ? "upgrade" : "initial",active);
  if (initial.currentVersionId !== null) subject.scope.items[0]!.active = String(initial.currentVersionId);
  const history = await startReview(initial, manual.manualOffer?.key);
  return {
    subject,
    ctx, job, services, repo, acquisition, target, movie, settings, roots, configuration,
    active, assertChoice, manual, recordedVersion, initial, policy, current, replacingNukedCurrent, emit,
    history,
  };
}

export type MovieRun = NonNullable<Awaited<ReturnType<typeof prepareMovie>>>;

export async function prepareTv(ctx: VideoTask & Stores<"tv" | "getJobStatuses" | "crossSeed" | "admit" | "linkContinuation">, job: JobRow, services: TvServices, inspections: TvInspectionStore) {
  const repo = ctx.repo.tv;
  const attempt = await openVideoAttempt(ctx, job, "tv", repo, roots => tvViewEntries(repo, roots));
  if (!attempt) return null;
  const { settings, acquisition, roots, verifying, recordedVersion } = attempt;
  const request = tvRequest(ctx.repo, acquisition, services, () => ctx.getSettings());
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
  const destination = promotion ? createHash("sha256").update(JSON.stringify([
    roots, settings.movies.plexUrl, settings.tv.plexSectionId, services.client.id, target.id, requestId,
  ])).digest("hex") : expected;
  if (verifying && (verifying.configuration !== destination || !!verifying.promotion !== !!promotion))
    throw new Error("Pending TV publication changed identity");
  if (resumed && (resumed.acquisitionId !== acquisition.id ||
      (resumed.configuration !== expected && (!adding || resumed.configuration !== registration)) ||
      (promotion && resumed.revision !== target.revision)))
    throw new Error("TV configuration or request changed while inspecting");
  const { active, emit, startReview } = videoExecution(ctx, job, "tv", attempt, repo, () => {
    // Promotion checks intent separately. Scope changes must not prevent view rollback on the original roots.
    if (promotion) return;
    if (scope() !== expected) throw new Error("TV configuration changed during acquisition");
    request.assertDemand();
  });
  const { promotionAllowed, promotionScope, promotionSelection, verifyRoster } =
    tvPromotionChecks(ctx.repo, request, expected, services, settings);
  const retain = settlement({
    transaction:write=>ctx.repo.transaction(write),
    record:(_,reason)=>emit(promotion ? "promotion-retained" : "waiting","retained",reason!),
    close:()=>repo.finishAcquisition(acquisition.id),
  });
  const snapshot = await tvSnapshot(ctx.repo, acquisition, request, active, resumed, verifying, recordedVersion);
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
    enqueue:(owner:number,ids:number[],excluded?:StalledPack[]) => (excluded
      ? [queueTvPackFallback(ctx.repo,owner,ids,excluded)] : queueTvSeasons(ctx.repo,owner,"recovery",ids))
      .flatMap(({shared,acquisition})=>shared || acquisition.job_id === null ? [] : [acquisition.job_id]),
    link:(child:number) => ctx.repo.linkContinuation(job.id,child),
  };
  const recover = (ids:number[],excluded?:StalledPack[]) => continueItems(continuation,ids,excluded);
  let retained:string|undefined;
  return {
    episodeKey:(id:number)=>`tv:${target.id}:${id}`,
    subject:acquisitionSubject(tvFamily,entry.id,{targetId:target.id,episodeIds:snapshot.episodeIds},promotion ? "upgrade" : "initial",active),
    ctx, job, services, inspections, acquisition, repo, target, entry, requestId, intake,
    promotion, settings, roots, expected, registration, destination, resumeInspection, pending, adding, resumed, active,
    emit, promotionAllowed, promotionScope, promotionSelection, verifyRoster,
    get retained() { return retained; },
    stopPromotion(reason:string) { retained = reason; return "done" as const; },
    snapshot, episodes, packProbes, policy, history, missing, recover, recordedVersion,
  };
}

export type TvRun = NonNullable<Awaited<ReturnType<typeof prepareTv>>>;
