import type { TvRepo } from "./repo";
import type { JobStore } from "../db/job-store";
import type { TvEpisode } from "./types";
import { episodeBatches } from "@podible/tv/episodes";

type TvAdmission = {tv: Pick<TvRepo, "acquisition">; admit: JobStore["admit"]};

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
