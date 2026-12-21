import { createHash } from "node:crypto";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Access } from "../runtime/store-ports";
import type { TvInspectionStore } from "./inspection";
import type { TvServices } from "./runtime";
import type { TvAcquisition, TvEpisode } from "./types";
import { tvIntakeSchema } from "./decision";
import { reusableTvSources } from "./source-reuse";
import { configuredTvCatalog, TvCatalogError } from "./catalog";
import { tvSeasonPackPromotionTargets } from "./season-promotion-pilot";
import { matchesTvSeasonRoster, readTvSeasonPromotion, readTvSeasonSelection, tvSeasonPromotionSchema, type TvSeasonSelection } from "./season-promotion";
import { episodeBatches, tvSeasonPackHint } from "@podible/tv/episodes";

type TvAdmission = Access<"tv" | "admit">;

function tvJobs(repo:TvAdmission, requestId:number, reason:"initial"|"recovery"|"upgrade",
  episodes?:number[],seasons=false,decision?:object) {
  const receipt = repo.admit({kind:"tv",requestId,reason,episodes,seasons,decision});
  const rows = seasons ? receipt.all : receipt.primary ? [receipt.primary] : [];
  return rows.map(({shared,acquisition})=>({shared,acquisition:repo.tv.acquisition(acquisition.key!)!}));
}

export function queueTvAcquisition(repo: TvAdmission, requestId: number, reason: "initial" | "recovery" | "upgrade" = "initial", batchEpisodeIds?: number[]) {
  return tvJobs(repo,requestId,reason,batchEpisodeIds)[0]!;
}
export type StalledPack = { key: string; hash: string };
export function queueTvPackFallback(repo: TvAdmission, requestId: number, ids: number[], stalledPacks: StalledPack[]) {
  return tvJobs(repo,requestId,"recovery",ids,false,{stalledPacks})[0]!;
}
export function queueTvSeasons(repo: TvAdmission, requestId: number, reason: "initial" | "recovery" = "initial", episodeIds?: number[]) {
  return tvJobs(repo,requestId,reason,episodeIds,true);
}
/** Bound execution, not request intent. Remaining episodes continue after publication. */
export function tvAcquisitionBatch(episodes: TvEpisode[]): TvEpisode[] {
  return episodeBatches(episodes)[0] ?? [];
}
export function recoveryProbes<T>(episodes: T[]) {
  return [...new Set([episodes[0], episodes.at(-1), episodes[Math.floor(episodes.length / 2)]].filter(ep => ep !== undefined))];
}

function registrationIdentity(repo: Access<"tv">["tv"], current: AppSettings, clientId: string, requestId: number,
  target: { id: number; entry_id: number }, promotion: { fingerprint: string } | null, phase?: "add") {
  // The byte limit governs new sends, not the identity of an in-flight add.
  // Keep the full fingerprint for selection, attached transfers and publication.
  const tv = phase === "add" ? { ...current.tv, maximumReleaseBytes: null } : current.tv;
  const configuration = createHash("sha256").update(JSON.stringify([
    tv, current.movies.plexUrl, clientId,
    ...(promotion ? [current.movies.plexToken, current.movies.tmdbAccessToken] : []),
    ...(promotion ? [promotion.fingerprint] : []),
  ])).digest("hex");
  return createHash("sha256").update(JSON.stringify([
    configuration, requestId, target.entry_id, repo.target(target.id)?.policy_json,
  ])).digest("hex");
}

export function assertTvRegistration(repo: Access<"tv">["tv"], settings: AppSettings, clientId: string,
  pin: NonNullable<TvInspectionStore["adding"]>) {
  const acquisition = repo.acquisition(pin.acquisitionId);
  const target = acquisition && repo.target(acquisition.target_id);
  if (!acquisition?.request_id || !target) throw new Error("Missing TV registration");
  const intake = tvIntakeSchema.parse(JSON.parse(acquisition.decision_json ?? "{}"));
  const promotion = intake.seasonPromotion === undefined ? null : tvSeasonPromotionSchema.parse(intake.seasonPromotion);
  // Existing checkpoints may still carry the full configuration.
  if (pin.configuration !== registrationIdentity(repo, settings, clientId, acquisition.request_id, target, promotion, "add") &&
      pin.configuration !== registrationIdentity(repo, settings, clientId, acquisition.request_id, target, promotion))
    throw new Error("TV configuration changed during registration");
}

export function tvRequest(books: Access<"tv" | "retention">, acquisition: TvAcquisition, services: TvServices, settings: () => AppSettings) {
  const repo = books.tv;
  if (!acquisition.request_id) throw Error("Unknown TV acquisition execution");
  const target = repo.target(acquisition.target_id)!;
  const entry = repo.entry(target.entry_id)!;
  const requestId = acquisition.request_id;
  const missing = () => {
    const batch = repo.batchDemand(acquisition);
    return repo.missingEpisodes(requestId).filter(ep => !batch || batch.get(ep.id)?.length);
  };
  const intake = tvIntakeSchema.parse(JSON.parse(acquisition.decision_json ?? "{}"));
  const promotion = intake.seasonPromotion === undefined ? null : tvSeasonPromotionSchema.parse(intake.seasonPromotion);
  if (promotion && (acquisition.reason !== "upgrade" || !intake.feedOffers?.length ||
      intake.feedOffers.some(offer => !offer.inboxId || tvSeasonPackHint(offer.title) !== promotion.season) ||
      JSON.stringify(intake.batchEpisodeIds) !== JSON.stringify(promotion.episodeIds)))
    throw new Error("Invalid feed season promotion intent");
  const scope = (phase?: "add") => registrationIdentity(repo, settings(), services.client.id, requestId, target, promotion, phase);
  const assertDemand = () => {
    const retention = books.retention.get({ namespace: "tv-target", id: String(target.id) });
    if (retention?.desiredPresence === "evicted") throw new Error("TV target is intentionally evicted");
    const batch = repo.batchDemand(acquisition);
    if (batch ? ![...batch.values()].some(claims => claims.length) : repo.requestById(requestId)?.withdrawn_at !== null)
      throw new Error("TV request was withdrawn");
  };
  return { target, entry, requestId, missing, intake, promotion, scope, assertDemand };
}

export function tvPromotionChecks(books: Access<"tv" | "retention" | "getJsonState">, request: ReturnType<typeof tvRequest>,
  expected: string, services: TvServices, settings: AppSettings) {
  const {target, requestId, promotion, scope} = request;
  const promotionAllowed = () => tvSeasonPackPromotionTargets(books).has(target.id);
  const promotionScope = () => {
    if (!promotion || !promotionAllowed() || scope() !== expected) return null;
    const current = readTvSeasonPromotion(books, target.id, requestId, promotion.season);
    return current?.intent.fingerprint === promotion.fingerprint ? current : null;
  };
  const promotionSelection = () => {
    const scope = promotionScope();
    return scope ? readTvSeasonSelection(books, target.id, scope) : null;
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
  return { promotionAllowed, promotionScope, promotionSelection, verifyRoster };
}

export async function tvSnapshot(books: Parameters<typeof reusableTvSources>[0] & Access<"tv" | "transaction" | "contentLoss">, acquisition: TvAcquisition, request: ReturnType<typeof tvRequest>,
  active: () => void, resumed: { episodeIds: number[] } | undefined, verifying: { items: number[] } | undefined,
  recordedVersion: number | undefined) {
  const repo = books.tv;
  const {target, entry, requestId, missing, intake, promotion} = request;
  // Preserve the reservation while the publisher recomputes which files
  // are still wanted. Do not discover alternatives for a staged version.
  if (verifying) return { episodeIds: verifying.items, priorKeys: [], priorHashes: [],
    policy: JSON.parse(target.policy_json), batchAdoption:true, lossRecoveryHashes: [], reuseSources: [], consumedSources:0 };
  // Already accepted transfers must retain their exact inspection scope.
  // Filter demand at publication instead of changing registration evidence.
  const episodeIds = promotion?.episodeIds ?? books.transaction(() => {
    active();
    const candidates = resumed ? repo.missingEpisodes(requestId) : missing();
    if (resumed) {
      // Promotion can commit before the worker acknowledges the batch.
      // Only this attempt's own selection can satisfy its saved snapshot.
      const selected = repo.activeEpisodes(target.id);
      if (recordedVersion) for (const row of selected) {
        if (row.version_id === recordedVersion && resumed.episodeIds.includes(row.episode_id))
          candidates.push(repo.episode(row.episode_id,entry.id)!);
      }
    }
    const ids = tvAcquisitionBatch(candidates.filter(episode =>
      (!resumed || resumed.episodeIds.includes(episode.id)) && (!intake.batchEpisodeIds || intake.batchEpisodeIds.includes(episode.id))
      && episode.airDate && Date.parse(episode.airDate) <= Date.now())).map(episode => episode.id);
    if (!resumed && ids.length && (!intake.batchEpisodeIds || ids.length < intake.batchEpisodeIds.length)) {
      intake.batchEpisodeIds = ids;
      repo.decision(acquisition.id,intake);
    }
    return ids;
  });
  const reuse = promotion ? { sources: [], consumed: 0 } : await reusableTvSources(books, target.id, acquisition.id, episodeIds);
  const retry = promotion ? [] : books.contentLoss.retryDownloads({ namespace: "tv-target", id: String(target.id) });
  const rejected = repo.episodeRejections(target.id, episodeIds).filter(row => !retry.some(d => d.native_id === row.native_id));
  return { episodeIds, priorKeys: rejected.map(row => row.offer_key), policy: JSON.parse(target.policy_json),
    priorHashes: rejected.map(row => row.native_id), batchAdoption: true,
    lossRecoveryHashes: retry.map(d => d.native_id),
    reuseSources: reuse.sources.filter(item => !rejected.some(row => row.native_id === item.source.ref.nativeId)), consumedSources: reuse.consumed };
}
