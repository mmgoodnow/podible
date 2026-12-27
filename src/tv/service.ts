import type { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { LibraryStore } from "../db/library-store";
import { withdrawMediaRequest } from "../media/request-lifecycle";
import { ensurePresentIntent } from "../media/retention-service";
import type { TestRequests } from "../media/test-requests";
import type { TvRetentionRepo } from "../media/tv-retention-repo";
import { admitTvDemand } from "./admission";
import { canonicalTvSeasons, type TvCatalog } from "./catalog";
import { nativeTvRequestKey, type TvRepo } from "./repo";
import { selectedEpisodeKeys, tvRequestSelectionSchema } from "./native";
export { nativeTvRequestScope, nativeTvRequestSeasonNumbers, tvRequestSelectionSchema } from "./native";

type SelectionSources = Parameters<typeof ensurePresentIntent>[0] & Pick<LibraryStore, "admit"> & {
  getSettings(): AppSettings;
  tv: Pick<TvRepo, "entries" | "publishedEpisodeKeys" | "requestedEpisodeKeys" | "requests" | "requestById"
    | "requestedEpisodes" | "wantedEpisodeIds" | "target" | "entry" | "recordSelection" | "claimGeneration" | "missingEpisodes">;
  tvRetention: Pick<TvRetentionRepo, "restoreDemand">;
  testRequests: Pick<TestRequests, "mark" | "adopt">;
};

export async function requestTvSelection(repo: SelectionSources, catalog: Pick<TvCatalog, "resolve">, userId: number,
  input: z.input<typeof tvRequestSelectionSchema>, options: { testOnly?: boolean } = {}) {
  const selection = tvRequestSelectionSchema.parse(input);
  const scope = { ...selection, seasonNumbers: selection.seasonNumbers ?? [], specialEpisodeKeys: selection.specialEpisodeKeys ?? [] };
  const resolved = canonicalTvSeasons(await catalog.resolve(scope.tmdbId), scope.tmdbId);
  const wanted = selectedEpisodeKeys(scope, resolved.seasons);
  const { tv } = repo, { entry } = resolved;
  const requestKey = nativeTvRequestKey(scope.tmdbId, scope.seasonNumbers, scope.specialEpisodeKeys);
  const target = (id: number) => ({ namespace: "tv-target", id: String(id) });
  return repo.transaction(() => admitTvDemand({
    source: "viewer", scope, catalog: resolved, wanted, testOnly: options.testOnly,
    exists: () => tv.entries().some(e => e.key === entry.key || e.tmdbId === entry.tmdbId || (entry.tvdbId && e.tvdbId === entry.tvdbId)),
    published: () => tv.publishedEpisodeKeys(wanted),
    previous: () => tv.requests(userId).filter(r => r.request_key === requestKey).map(request => {
      const prior = tv.target(request.target_id)!;
      const { key, tvdbId } = tv.entry(prior.entry_id)!;
      return { id: request.id, withdrawn: !!request.withdrawn_at, key, tvdbId, policy: JSON.parse(prior.policy_json),
        episodeKeys: tv.requestedEpisodes(request.id).map(ep => ep.key) };
    }),
    specialsRequested: except => tv.requestedEpisodeKeys(scope.specialEpisodeKeys, except).size > 0,
    policy: () => repo.getSettings().movies.qualityPolicy,
    record: selection => tv.recordSelection({ ...selection, userId, requestKey }),
    withdrawn: id => !!tv.requestById(id)!.withdrawn_at,
    presence: id => repo.retention.get(target(id))?.desiredPresence,
    wantedCount: id => tv.wantedEpisodeIds(id).length,
    restore: (id, episodes) => { repo.tvRetention.restoreDemand(id, episodes); },
    ensurePresent: id => { ensurePresentIntent(repo, target(id), "User explicitly requested TV episodes"); },
    markOrAdopt(targetId, requestId) {
      if (options.testOnly) repo.testRequests.mark("tv", targetId, requestId, userId);
      else repo.testRequests.adopt("tv", targetId);
    },
    missing: id => tv.missingEpisodes(id),
    generation: request => tv.claimGeneration(request),
    admitInitial: (requestId, commandId) => { repo.admit({ kind: "tv", requestId, reason: "initial", seasons: true, commandId }); },
  })[0]!);
}

export function withdrawTvRequest(repo: Parameters<typeof withdrawMediaRequest>[0], requestId: number) {
  return withdrawMediaRequest(repo, "tv", requestId);
}
