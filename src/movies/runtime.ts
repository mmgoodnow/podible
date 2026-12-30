import { createHash } from "node:crypto";
import type { AppSettings } from "@podible/application/settings-schema";
import type { ModelProvider } from "@openai/agents-core";
import { TmdbCatalog } from "./catalog";
import type { MovieCatalog } from "./catalog";
import { SeerrClient } from "./seerr";
import { videoSearchResult } from "../media/offers";
import { searchInventory } from "../media/indexer-discovery";
import type { Movie } from "./types";
import { movieQueryEvidence, movieSearchIds, planIndexerQuery } from "../media/indexer-query-plan";
import { recordIndexerTraffic } from "../media/indexer-traffic";

let catalog: { token: string; value: MovieCatalog } | undefined;
export function movieCatalog(settings: AppSettings) {
  const key = createHash("sha256")
    .update(
      JSON.stringify([settings.movies.tmdbAccessToken, settings.movies.seerr]),
    )
    .digest("hex");
  if (catalog?.token !== key)
    catalog = {
      token: key,
      value:
        settings.movies.tmdbAccessToken || !settings.movies.seerr.url
          ? new TmdbCatalog(settings.movies.tmdbAccessToken)
          : new SeerrClient(settings.movies.seerr),
    };
  return catalog!.value;
}
export async function searchMovieReleases(repo: Parameters<typeof recordIndexerTraffic>[0], settings: AppSettings, movie: Movie, query?: string, modelProvider?: ModelProvider) {
  const onRequest = (mode: "id" | "text") => recordIndexerTraffic(repo, "acquisition", mode === "id" ? "search_id" : "search_text");
  const plan = query?.trim() ? {primaryQuery:query.trim(), alternateQuery:null}
    : await planIndexerQuery(settings, movieQueryEvidence(movie), modelProvider);
  const batch = await searchInventory(settings,"movie",plan.primaryQuery,{
    limit:100, ids:query?.trim() ? undefined : movieSearchIds(movie), alternateQuery:plan.alternateQuery, onRequest,
  });
  return videoSearchResult(batch,batch.sourceCount);
}
