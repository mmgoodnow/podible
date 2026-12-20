import { searchInventory } from "../media/indexer-discovery";
import type { AppSettings } from "@podible/application/settings-schema";
import { videoSearchResult, type ReleaseSearch } from "../media/offers";
import type { TvEntry, TvEpisode } from "./types";
import type { BooksRepo } from "../repo";
import type { ModelProvider } from "@openai/agents-core";
import { planIndexerQuery, tvSearchEvidence } from "../media/indexer-query-plan";
import { recordIndexerTraffic } from "../media/indexer-traffic";

/** TV shares discovery, rate limits and normalized release payloads with the other media. */
export async function searchTvReleases(settings: AppSettings, entry: Pick<TvEntry, "title"> & Partial<TvEntry>, query?: string,
  runtime: { repo?: BooksRepo; modelProvider?: ModelProvider; episodes?: TvEpisode[] } = {}): Promise<ReleaseSearch> {
  const { evidence, options } = tvSearchEvidence(entry, runtime.episodes);
  const plan = query?.trim() ? { primaryQuery: query.trim(), alternateQuery: null } : await planIndexerQuery(settings, evidence, runtime.modelProvider);
  const result = await searchInventory(settings, "tv", plan.primaryQuery, { limit: 100, ...(query?.trim() ? {} : options),
    alternateQuery: plan.alternateQuery,
    onRequest: mode => { if (runtime.repo) recordIndexerTraffic(runtime.repo, "acquisition", mode === "id" ? "search_id" : "search_text"); } });
  return videoSearchResult(result, result.sourceCount);
}
