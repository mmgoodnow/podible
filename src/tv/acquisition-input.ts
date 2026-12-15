import type { TvInspectionStore } from "./inspection";
import { formatJobs } from "../media/formats";
import { videoAcquisitionCommand } from "../media/video-attempt";
import { createHash, randomUUID } from "node:crypto";
import type { JobRow } from "../app-types";
import type { BooksRepo } from "../repo";
import { durableStep, type WorkerContext } from "../worker/context";
import { assertVideoStorage, prepareVideoStorage } from "../media/video-storage";
import { videoQualityPolicySchema } from "@podible/video/quality";
import { reconcileTvView, tvRoots } from "./publication";
import { pendingProjection, recoverPublishedView } from "../worker/media-completion";
import { type TvServices } from "./runtime";
import type { TvEpisode } from "./types";
import { tvIntakeSchema } from "./decision";
import { reusableTvSources } from "./source-reuse";
import { configuredTvCatalog, TvCatalogError } from "./catalog";
import { tvSeasonPackPromotionTargets } from "./season-promotion-pilot";
import { matchesTvSeasonRoster, readTvSeasonPromotion, readTvSeasonSelection, tvSeasonPromotionSchema, type TvSeasonSelection } from "./season-promotion";
import { episodeBatches, tvSeasonPackHint } from "@podible/tv/episodes";

export function queueTvAcquisition(repo: BooksRepo, requestId: number, reason: "initial" | "recovery" | "upgrade" = "initial", batchEpisodeIds?: number[]) {
  const request = repo.tv.requestById(requestId);
  if (!request || request.withdrawn_at) throw new Error("Unknown active TV request");
  return repo.tv.startAcquisition(request.target_id, reason, (acquisitionId) => repo.createJob({
    type: formatJobs.tv.acquire, payload: { acquisitionId }, idempotencyKey: `tv-acquire:${acquisitionId}`, maxAttempts: 5,
  }).id, requestId, batchEpisodeIds, actions => repo.resumeWriters(actions));
}
type StalledPack = { key: string; hash: string };
export function queueTvPackFallback(repo: BooksRepo, requestId: number, ids: number[], stalledPacks: StalledPack[]) {
  const work = queueTvAcquisition(repo, requestId, "recovery", ids);
  if (!work.shared) repo.tv.decision(work.acquisition.id, { ...JSON.parse(work.acquisition.decision_json!), stalledPacks });
  return work;
}
/** Explicit requests/retries fan out once. A failed season waits for RSS, not a title-search timer. */
export function queueTvSeasons(repo: BooksRepo, requestId: number, reason: "initial" | "recovery" = "initial", episodeIds?: number[]) {
  return repo.transaction(() => {
    const request = repo.tv.requestById(requestId);
    if (!request || request.withdrawn_at) throw new Error("Unknown active TV request");
    const missing = repo.tv.missingEpisodes(requestId).filter(ep => (!episodeIds || episodeIds.includes(ep.id)) && ep.airDate && Date.parse(ep.airDate) <= Date.now());
    const requested = missing.map(ep => ep.id);
    const { joined, needed } = repo.tv.allocate(request.target_id, requestId, requested, actions => repo.resumeWriters(actions));
    const queued: ReturnType<typeof queueTvAcquisition>[] = joined.map(acquisition => ({ acquisition, shared:true }));
    const uncovered = new Set(needed);
    const searchGroup = randomUUID();
    for (const batch of episodeBatches(missing.filter(ep => uncovered.has(ep.id)))) {
      const ids = batch.map(ep => ep.id);
      const work=queueTvAcquisition(repo, requestId, reason, ids);
      if(!work.shared) repo.tv.decision(work.acquisition.id,{...JSON.parse(work.acquisition.decision_json!),searchGroup});
      queued.push(work);
    }
    return queued;
  });
}
/** Bound execution, not request intent. Remaining episodes continue after publication. */
export function tvAcquisitionBatch(episodes: TvEpisode[]): TvEpisode[] {
  return episodeBatches(episodes)[0] ?? [];
}
export function recoveryProbes<T>(episodes: T[]) {
  return [...new Set([episodes[0], episodes.at(-1), episodes[Math.floor(episodes.length / 2)]].filter(ep => ep !== undefined))];
}

function registrationIdentity(ctx: Pick<WorkerContext,"repo"|"getSettings">, services: TvServices, requestId: number,
  target: { id: number; entry_id: number }, promotion: { fingerprint: string } | null, checkpointed: boolean) {
  const configuration = () => {
    const current = ctx.getSettings();
    return createHash("sha256").update(JSON.stringify([
      current.tv, current.movies.plexUrl, services.client.id,
      ...(promotion ? [current.movies.plexToken, current.movies.tmdbAccessToken] : []),
      ...(checkpointed && promotion ? [promotion.fingerprint] : []),
    ])).digest("hex");
  };
  const scope = () => createHash("sha256").update(JSON.stringify([
    configuration(), requestId, target.entry_id, ctx.repo.tv.target(target.id)?.policy_json,
  ])).digest("hex");
  return { configuration, scope };
}

export function assertTvRegistration(ctx: Pick<WorkerContext,"repo"|"getSettings">, services: TvServices,
  pin: NonNullable<TvInspectionStore["adding"]>) {
  const acquisition = ctx.repo.tv.acquisition(pin.acquisitionId);
  const target = acquisition && ctx.repo.tv.target(acquisition.target_id);
  if (!acquisition?.request_id || !target) throw new Error("Missing TV registration");
  const intake = tvIntakeSchema.parse(JSON.parse(acquisition.decision_json ?? "{}"));
  const promotion = intake.seasonPromotion === undefined ? null : tvSeasonPromotionSchema.parse(intake.seasonPromotion);
  const { configuration, scope } = registrationIdentity(ctx,services,acquisition.request_id,target,promotion,true);
  if (pin.configuration !== scope() && pin.configuration !== configuration())
    throw new Error("TV configuration changed during registration");
}

export async function prepareTv(ctx: WorkerContext, job: JobRow, services: TvServices,
  inspections?: TvInspectionStore) {
  const { acquisitionId } = videoAcquisitionCommand.parse(JSON.parse(job.payload_json ?? "{}"));
  const acquisition = ctx.repo.tv.acquisition(acquisitionId);
  if (!acquisition?.request_id || acquisition.job_id !== job.id) throw new Error("Unknown TV acquisition execution");
  const repo = ctx.repo.tv;
  const target = repo.target(acquisition.target_id)!;
  const entry = repo.entry(target.entry_id)!;
  const requestId = acquisition.request_id;
  const missing = () => {
    const batch = repo.batchDemand(acquisition);
    return repo.missingEpisodes(requestId).filter(ep => !batch || batch.get(ep.id)?.length);
  };
  // Keep the original acquisition identity stable across a restart. When
  // splitting remaining work, each new batch needs a live requesting claim.
  const recover = (ids: number[], stalled?: StalledPack[]) => {
    const batch = repo.batchDemand(acquisition);
    const groups = new Map<number,number[]>();
    for (const id of ids) {
      const owner = batch ? batch.get(id)?.[0] : requestId;
      if (owner === undefined) continue;
      const members = groups.get(owner) ?? [];
      members.push(id);
      groups.set(owner,members);
    }
    for (const [owner,members] of groups) {
      const queued = stalled ? [queueTvPackFallback(ctx.repo,owner,members,stalled)]
        : queueTvSeasons(ctx.repo,owner,"recovery",members);
      for (const child of queued) {
        if (!child.shared && child.acquisition.job_id !== null) ctx.repo.linkContinuation(job.id,child.acquisition.job_id);
      }
    }
  };
  const intake = tvIntakeSchema.parse(JSON.parse(acquisition.decision_json ?? "{}"));
  const promotion = intake.seasonPromotion === undefined ? null : tvSeasonPromotionSchema.parse(intake.seasonPromotion);
  if (promotion && (acquisition.reason !== "upgrade" || !intake.feedOffers?.length ||
      intake.feedOffers.some(offer => !offer.inboxId || tvSeasonPackHint(offer.title) !== promotion.season) ||
      JSON.stringify(intake.batchEpisodeIds) !== JSON.stringify(promotion.episodeIds)))
    throw new Error("Invalid feed season promotion intent");
  const settings = ctx.getSettings();
  const configuredRoots = () => tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath);
  if (acquisition.finished_at) {
    const versionId = repo.attemptVersionId(acquisition.id);
    if (versionId) {
      const roots = configuredRoots();
      await recoverPublishedView(ctx, {
        versionId, contentRoot: roots.contentRoot,
        selected() {
          const files = repo.version(versionId)?.files ?? [];
          return repo.activeEpisodes(target.id).filter(row => row.version_id === versionId).map(row => ({
            itemId: "tv:" + target.id + ":" + row.episode_id,
            files: files.filter(file => file.episodeIds.includes(row.episode_id)),
          }));
        },
        reconcile: active => reconcileTvView(repo, roots, active),
      });
    }
    return null;
  }
  const roots = promotion ? await durableStep(ctx, "tv:promotion-roots", configuredRoots) : configuredRoots();
  const { configuration, scope } = registrationIdentity(ctx,services,requestId,target,promotion,!!inspections);

  const resumeInspection = inspections?.resume;
  const pending = inspections?.attachment;
  const adding = inspections?.adding;
  const resumed = resumeInspection ?? pending ?? adding;
  const verifying = pendingProjection(ctx);
  // A sibling batch increments the series revision when it publishes. Pin
  // policy and request identity, then recheck the exact episodes below.
  const legacy = (resumed?.configuration ?? verifying?.promotion ?? verifying?.configuration) === configuration();
  const expected = verifying?.promotion ?? (legacy ? configuration() : scope());
  // A changed approval must reach the promotion guard to undo staged links,
  // but only on the original filesystem and server. Never pin credentials.
  const destination = promotion ? createHash("sha256").update(JSON.stringify([
    roots, settings.movies.plexUrl, settings.tv.plexSectionId, services.client.id, target.id, requestId,
  ])).digest("hex") : expected;
  const recordedVersion = repo.attemptVersionId(acquisition.id);
  if (verifying && (verifying.acquisitionId !== acquisition.id || verifying.configuration !== destination ||
      !!verifying.promotion !== !!promotion ||
      verifying.versionId !== recordedVersion))
    throw new Error("Pending TV publication changed identity");
  if (resumed && (resumed.acquisitionId !== acquisition.id || resumed.configuration !== expected ||
      ((legacy || promotion) && resumed.revision !== target.revision)))
    throw new Error("TV configuration or request changed while inspecting");
  const active = () => {
    ctx.assertOperationActive?.();
    ctx.execution?.assertActive();
    // Promotion checks intent separately. Scope changes must not prevent view rollback on the original roots.
    if (promotion) return;
    if ((legacy ? configuration() : scope()) !== expected) throw new Error("TV configuration changed during acquisition");
    const retention = ctx.repo.retention.get({ namespace: "tv-target", id: String(target.id) });
    if (retention?.desiredPresence === "evicted") throw new Error("TV target is intentionally evicted");
    const batch = repo.batchDemand(acquisition);
    if (batch ? ![...batch.values()].some(claims => claims.length) : repo.requestById(requestId)?.withdrawn_at !== null)
      throw new Error("TV request was withdrawn");
  };
  const emit = (key: string, stage: Parameters<typeof repo.event>[3], message: string) => {
    active(); repo.event(target.id, acquisition.id, `tv-acquisition:${acquisition.id}:${key}`, stage, message);
    ctx.onAcquisitionChange?.();
  };
  const promotionAllowed = () => tvSeasonPackPromotionTargets(ctx.repo).has(target.id);
  const promotionScope = () => {
    if (!promotion || !promotionAllowed() || (legacy ? configuration() : scope()) !== expected) return null;
    const current = readTvSeasonPromotion(ctx.repo, target.id, requestId, promotion.season);
    return current?.intent.fingerprint === promotion.fingerprint ? current : null;
  };
  const promotionSelection = () => {
    const scope = promotionScope();
    return scope ? readTvSeasonSelection(ctx.repo, target.id, scope) : null;
  };
  const stopPromotion = (message: string) => {
    ctx.repo.transaction(() => {
      ctx.execution?.assertActive();
      repo.event(target.id, acquisition.id, `tv-acquisition:${acquisition.id}:promotion-retained`, "retained", message);
      repo.finishAcquisition(acquisition.id);
    });
    ctx.onAcquisitionChange?.();
    return "done" as const;
  };
  const verifyRoster = async (selection: Pick<TvSeasonSelection, "entry" | "episodes" | "intent">) => {
    try {
      return await matchesTvSeasonRoster(services.seasonCatalog ?? configuredTvCatalog(settings, { fresh: true }),
        selection.entry, selection.episodes, selection.intent.season);
    } catch (error) {
      if (error instanceof TvCatalogError && error.kind !== "unavailable") return false;
      throw error;
    }
  };
  const sharedSearch = async (wave: string, scoped = false, queryEpisodes = episodes) => {
    const key=intake.searchGroup && !scoped ? `tv-search:${intake.searchGroup}:${wave}` : null;
    const fingerprint=createHash("sha256").update(JSON.stringify([ctx.getSettings(),entry.key,entry.title])).digest("hex");
    const saved=key ? ctx.repo.getJsonState<{fingerprint:string;capturedAt:number;value:Awaited<ReturnType<TvServices["search"]>>}>(key) : null;
    if(saved?.fingerprint===fingerprint && !saved.value.deferred?.length &&
        Date.now()-saved.capturedAt>=0 && Date.now()-saved.capturedAt<30*60_000) return saved.value;
    const value=await services.search(entry, undefined, key ? undefined : queryEpisodes);
    active();
    if(key && !value.deferred?.length) ctx.repo.setJsonState(key,{fingerprint,capturedAt:Date.now(),value});
    return value;
  };
  active();
  const snapshot = await durableStep(ctx, "tv:target-snapshot", async () => {
    // Preserve the reservation while the publisher recomputes which files
    // are still wanted. Do not discover alternatives for a staged version.
    if (verifying) return { episodeIds: verifying.items, priorKeys: [], priorHashes: [],
      policy: JSON.parse(target.policy_json), batchAdoption:true, lossRecoveryHashes: [], reuseSources: [], consumedSources:0 };
    // Already accepted transfers must retain their exact inspection scope.
    // Filter demand at publication instead of changing registration evidence.
    const episodeIds = promotion?.episodeIds ?? ctx.repo.transaction(() => {
      active();
      const candidates = resumed ? repo.missingEpisodes(requestId) : missing();
      if (resumed) {
        // Promotion can commit before the worker acknowledges the batch.
        // Only this attempt's own selection can satisfy its saved snapshot.
        const selected = repo.activeEpisodes(target.id);
        const own = repo.attemptVersionId(acquisition.id);
        if (own) for (const row of selected) {
          if (row.version_id === own && resumed.episodeIds.includes(row.episode_id))
            candidates.push(repo.episode(row.episode_id,entry.id)!);
        }
      }
      const ids = tvAcquisitionBatch(candidates.filter(episode =>
        (!resumed || resumed.episodeIds.includes(episode.id)) && (!intake.batchEpisodeIds || intake.batchEpisodeIds.includes(episode.id))
        && episode.airDate && Date.parse(episode.airDate) <= Date.now())).map(episode => episode.id);
      if (!resumed && ids.length && (!intake.batchEpisodeIds || ids.length < intake.batchEpisodeIds.length) && repo.sharesBatches()) {
        intake.batchEpisodeIds = ids;
        repo.decision(acquisition.id,intake);
      }
      return ids;
    });
    const reuse = promotion ? { sources: [], consumed: 0 } : await reusableTvSources(ctx.repo, target.id, acquisition.id, episodeIds);
    const retry = promotion ? [] : ctx.repo.contentLoss.retryDownloads({ namespace: "tv-target", id: String(target.id) });
    const rejected = repo.episodeRejections(target.id, episodeIds).filter(row => !retry.some(d => d.native_id === row.native_id));
    return { episodeIds, priorKeys: rejected.map(row => row.offer_key), policy: JSON.parse(target.policy_json),
      priorHashes: rejected.map(row => row.native_id), batchAdoption: true,
      lossRecoveryHashes: retry.map(d => d.native_id),
      reuseSources: reuse.sources.filter(item => !rejected.some(row => row.native_id === item.source.ref.nativeId)), consumedSources: reuse.consumed };
  });
  if (resumed && JSON.stringify(snapshot.episodeIds) !== JSON.stringify(resumed.episodeIds))
    throw new Error("TV episode scope changed during inspection");
  if (resumed && !intake.batchEpisodeIds && repo.sharesBatches()) {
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
    emit("waiting", "retained", missing().length ? "Waiting for requested episodes to air and arrive in indexer feeds" : "All requested episodes are already available");
    repo.finishAcquisition(acquisition.id); return null;
  }
  await durableStep(ctx, "tv:storage", () => { active(); return prepareVideoStorage(ctx.repo, roots.contentRoot); });
  await assertVideoStorage(ctx.repo, roots.contentRoot);
  const history = ctx.repo.candidateHistory(job.id,"tv:"+acquisition.id);
  if (promotion && !recordedVersion) {
    const selection = promotionSelection();
    // A resumed transfer passed admission. Publication still checks the
    // live roster and selection before changing what is available.
    if (!selection || (!resumed && !await durableStep(ctx, "tv:promotion-roster", () => verifyRoster(selection))) || !promotionScope()) {
      stopPromotion("Complete authoritative TV season scope could not be verified; existing episodes retained");
      return null;
    }
  }
  history.exclude(snapshot.priorKeys,snapshot.priorHashes);
  for (const row of [...intake.unsupported ?? [],...intake.stalledPacks ?? []])
    history.exclude([row.key],[row.hash]);
  return {
    ctx, job, services, inspections, acquisition, repo, target, entry, requestId, intake,
    promotion, settings, roots, expected, destination, resumeInspection, pending, adding, resumed, active,
    emit, promotionAllowed, promotionScope, promotionSelection, stopPromotion, verifyRoster,
    sharedSearch, snapshot, episodes, packProbes, policy, history, missing, recover, recordedVersion,
  };
}

export type TvRun = NonNullable<Awaited<ReturnType<typeof prepareTv>>>;
