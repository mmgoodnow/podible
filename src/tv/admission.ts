import { createHash } from "node:crypto";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import { ensurePresentIntent } from "../media/retention-service";
import { seerrDemand } from "../media/seerr";
import type { TestRequests } from "../media/test-requests";
import type { TvRetentionRepo } from "../media/tv-retention-repo";
import type { AnimeCatalogProjection } from "./anime";
import { TvCatalogError, type canonicalTvSeasons } from "./catalog";
import { nativeTvRequestKey, type TvRepo, type TvSelection } from "./repo";
import type { TvEpisode } from "./types";
import type { SeerrTvRequest } from "./upstream";

type AdmissionStore = Parameters<typeof ensurePresentIntent>[0] & {
  tv: Pick<TvRepo, "entries" | "publishedEpisodeKeys" | "requestedEpisodeKeys" | "requests" | "requestById"
    | "requestedEpisodes" | "wantedEpisodeIds" | "target" | "entry" | "origins" | "recordSelection" | "claimGeneration" | "missingEpisodes">;
  tvRetention: Pick<TvRetentionRepo, "restoreDemand">;
  getSettings(): Pick<AppSettings, "movies">;
  admit(command: { kind: "tv"; requestId: number; reason: "initial"; seasons: true; commandId?: string }): unknown;
};
type Viewer = {
  source: "viewer";
  repo: AdmissionStore & { testRequests: Pick<TestRequests, "mark" | "adopt"> };
  userId: number;
  testOnly?: boolean;
  scope: { tmdbId: number; seasonNumbers: number[]; specialEpisodeKeys: string[] };
  catalog: ReturnType<typeof canonicalTvSeasons>;
  wanted: Set<string>;
};
type Seerr = {
  source: "seerr";
  repo: AdmissionStore & { identity: Parameters<typeof seerrDemand>[0] };
  instance: string;
  request: SeerrTvRequest;
  projection: Pick<AnimeCatalogProjection, "entries" | "warnings">;
  wanted: Set<string>;
  backfill: boolean;
  assertActive(): void;
  clearMappingIssue(): void;
};

const savedRequestVariantSchema = z.object({ request: z.object({ is4k: z.boolean() }) });
const aired = (episode: TvEpisode) => !!episode.airDate && Date.parse(episode.airDate) <= Date.now();
type PriorCoverage = Map<number, Set<number>>;

function viewerSelections({ repo, userId, scope, catalog: { entry, seasons }, wanted, testOnly }: Viewer): TvSelection[] {
  const tv = repo.tv;
  if (testOnly && tv.entries().some(e => e.key === entry.key || e.tmdbId === entry.tmdbId || (entry.tvdbId && e.tvdbId === entry.tvdbId)))
    throw new Error("Cannot test an existing show");
  const published = tv.publishedEpisodeKeys(wanted);
  if (scope.seasonNumbers.some(season => seasons.get(season)!.every(ep => published.has(ep.key))))
    throw new TvCatalogError("A selected season is already in Plex. Refresh the show and select only seasons with missing episodes.", "unsupported");
  if (scope.specialEpisodeKeys.some(key => published.has(key)))
    throw new TvCatalogError("A selected special is already in Plex. Refresh the show and select only missing specials.", "unsupported");
  const requestKey = nativeTvRequestKey(scope.tmdbId, scope.seasonNumbers, scope.specialEpisodeKeys);
  const previous = tv.requests(userId).filter(request => request.request_key === requestKey);
  for (const request of previous) {
    const priorEntry = tv.entry(tv.target(request.target_id)!.entry_id)!;
    const episodes = tv.requestedEpisodes(request.id);
    if (priorEntry.key !== entry.key || priorEntry.tvdbId !== entry.tvdbId || episodes.some(ep => !wanted.has(ep.key)))
      throw new TvCatalogError("Canonical mapping changed for this TV request; correct the mapping before re-requesting. Existing identities were retained.", "unsupported");
  }
  const prior = scope.specialEpisodeKeys.length ? previous.find(request => !request.withdrawn_at) ?? previous[0] : undefined;
  if (scope.specialEpisodeKeys.length && tv.requestedEpisodeKeys(scope.specialEpisodeKeys, prior?.id).size)
    throw new TvCatalogError("A selected special is already requested. Refresh the show and select only unrequested specials.", "unsupported");
  const policy = prior ? JSON.parse(tv.target(prior.target_id)!.policy_json) : repo.getSettings().movies.qualityPolicy;
  return [{ userId, entry, policy, episodeKeys: [...wanted], requestKey }];
}

function scopeLoss() {
  return new Error("Previously selected TV episodes no longer map to the approved seasons; retaining the existing scope");
}

/** Check before expensive enrichment, then read again inside admission after the await. */
export function seerrScope(tv: Pick<TvRepo, "origins" | "requestedEpisodes">, instance: string, id: number, wanted: Set<string>) {
  return tv.origins(instance, id).map(origin => {
    const episodes = tv.requestedEpisodes(origin.requestId);
    if (episodes.some(ep => !wanted.has(ep.key))) throw scopeLoss();
    return { origin, episodes };
  });
}

function seerrSelections({ repo, instance, request, projection, wanted }: Seerr, priorCoverage: PriorCoverage): TvSelection[] {
  const { tv } = repo;
  const prior = new Map(seerrScope(tv, instance, request.id, wanted).map(row => [tv.entry(row.origin.entryId)!.key, row]));
  const { user, policy: defaultPolicy } = seerrDemand(repo.identity, instance, request, repo.getSettings().movies.qualityPolicy);
  const covered = new Set<string>();
  const selections: TvSelection[] = [];
  for (const entry of projection.entries) {
    const episodeKeys = entry.episodes.filter(ep => wanted.has(ep.key)).map(ep => ep.key);
    if (!episodeKeys.length) continue;
    for (const key of episodeKeys) {
      if (covered.has(key)) throw new Error("Anime projection assigned an episode to multiple works");
      covered.add(key);
    }
    const previous = prior.get(entry.key);
    let policy = defaultPolicy;
    if (previous) {
      const { origin, episodes } = previous;
      const variant = savedRequestVariantSchema.safeParse(origin.source);
      if (variant.success && variant.data.request.is4k !== request.is4k)
        throw new Error("Seerr changed the resolution variant of a saved TV request");
      const saved = tv.requestById(origin.requestId)!;
      policy = JSON.parse(tv.target(saved.target_id)!.policy_json);
      const selected = new Set(episodeKeys);
      if (episodes.some(ep => !selected.has(ep.key))) throw scopeLoss();
      priorCoverage.set(saved.id, new Set(episodes.filter(aired).map(ep => ep.id)));
      prior.delete(entry.key);
    }
    selections.push({ userId: user.id, entry, policy, episodeKeys,
      origin: { instance, externalRequestId: request.id, source: { request, warnings: projection.warnings } } });
  }
  if (prior.size) throw scopeLoss();
  if (covered.size !== wanted.size) throw new Error("Anime projection lost requested episode identities");
  return selections;
}

/** Provider I/O is complete. Read prior scope under the same writer lock as the
 * claims, retention and reservations, including every work in a split approval. */
export function admitTvDemand(input: Viewer | Seerr) {
  const { repo } = input;
  return repo.transaction(() => {
    if (input.source === "seerr") input.assertActive();
    const prior: PriorCoverage = new Map();
    const selections = input.source === "viewer" ? viewerSelections(input) : seerrSelections(input, prior);
    const restore = input.source === "viewer" || (!input.backfill && !prior.size);
    const requests = selections.map(selection => {
      const result = repo.tv.recordSelection(selection);
      const { requestId, targetId, episodeIds } = result;
      // An origin refresh extends metadata even after withdrawal. It cannot renew the claim.
      const claim = repo.tv.requestById(requestId)!;
      if (claim.withdrawn_at) return result;
      const key = { namespace: "tv-target", id: String(targetId) };
      const intent = repo.retention.get(key);
      const restoring = input.source === "viewer" && (intent?.desiredPresence === "evicted" ||
        repo.tv.wantedEpisodeIds(requestId).length !== episodeIds.length);
      if (restore) repo.tvRetention.restoreDemand(targetId, episodeIds);
      if (!intent || (input.source === "viewer" && intent.desiredPresence === "evicted"))
        ensurePresentIntent(repo, key, input.source === "viewer" ? "User explicitly requested TV episodes" : "Approved Seerr TV request");
      else if (intent.desiredPresence === "evicted") return result;
      if (input.source === "viewer") {
        if (input.testOnly) input.repo.testRequests.mark("tv", targetId, requestId, input.userId);
        else input.repo.testRequests.adopt("tv", targetId);
      }
      const missing = repo.tv.missingEpisodes(requestId).filter(aired);
      const previous = prior.get(requestId);
      if (missing.some(ep => !previous?.has(ep.id))) {
        // Seerr's prior coverage already distinguishes replay from extension.
        // Viewer metadata intake isn't admission: bind a retry to the actual
        // claim generation and aired roster, except for explicit restoration.
        const commandId = input.source === "seerr" || restoring ? undefined : "tv-initial:" + createHash("sha256")
          .update(JSON.stringify([targetId, requestId, repo.tv.claimGeneration(result), missing.map(ep => ep.id)])).digest("hex");
        repo.admit({ kind: "tv", requestId, reason: "initial", seasons: true, commandId });
      }
      return result;
    });
    if (input.source === "seerr") {
      input.assertActive();
      input.clearMappingIssue();
    }
    return requests;
  });
}
