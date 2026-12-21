import { createHash } from "node:crypto";
import { z } from "zod";
import { TvCatalogError, type canonicalTvSeasons } from "./catalog";
import type { TvCatalogEntry, TvEpisode, TvPolicy, TvRequestResult } from "./types";

type Selection = { entry: TvCatalogEntry; policy: TvPolicy; episodeKeys: string[] };
type Claim = {
  wanted: Set<string>;
  record(selection: Selection): TvRequestResult;
  withdrawn(requestId: number): boolean;
  presence(targetId: number): "present" | "evicted" | undefined;
  restore(targetId: number, episodeIds: number[]): void;
  ensurePresent(targetId: number): void;
  missing(requestId: number): Pick<TvEpisode, "id" | "airDate">[];
  admitInitial(requestId: number, commandId?: string): void;
};
type Viewer = Claim & {
  source: "viewer";
  testOnly?: boolean;
  scope: { seasonNumbers: number[]; specialEpisodeKeys: string[] };
  catalog: ReturnType<typeof canonicalTvSeasons>;
  exists(): boolean;
  published(): Set<string>;
  previous(): { id: number; withdrawn: boolean; key: string; tvdbId: number | null; episodeKeys: string[]; policy: TvPolicy }[];
  specialsRequested(except?: number): boolean;
  policy(): TvPolicy;
  wantedCount(requestId: number): number;
  generation(request: TvRequestResult): number;
  markOrAdopt(targetId: number, requestId: number): void;
};
type Seerr = Claim & {
  source: "seerr";
  is4k: boolean;
  entries: TvCatalogEntry[];
  prior(): {
    key: string; requestId: number; source: unknown; policy: TvPolicy;
    episodes: Pick<TvEpisode, "key" | "airDate" | "id">[];
  }[];
  policy: TvPolicy;
  backfill: boolean;
  clearMappingIssue(): void;
};

const savedRequestVariantSchema = z.object({ request: z.object({ is4k: z.boolean() }) });
const aired = (episode: Pick<TvEpisode, "airDate">) => !!episode.airDate && Date.parse(episode.airDate) <= Date.now();
type PriorCoverage = Map<number, Set<number>>;

function viewerSelections(input: Viewer): Selection[] {
  const { scope, catalog: { entry, seasons }, wanted } = input;
  if (input.testOnly && input.exists()) throw new Error("Cannot test an existing show");
  const published = input.published();
  if (scope.seasonNumbers.some(season => seasons.get(season)!.every(ep => published.has(ep.key))))
    throw new TvCatalogError("A selected season is already in Plex. Refresh the show and select only seasons with missing episodes.", "unsupported");
  if (scope.specialEpisodeKeys.some(key => published.has(key)))
    throw new TvCatalogError("A selected special is already in Plex. Refresh the show and select only missing specials.", "unsupported");
  const previous = input.previous();
  for (const request of previous) {
    if (request.key !== entry.key || request.tvdbId !== entry.tvdbId || request.episodeKeys.some(key => !wanted.has(key)))
      throw new TvCatalogError("Canonical mapping changed for this TV request; correct the mapping before re-requesting. Existing identities were retained.", "unsupported");
  }
  const prior = scope.specialEpisodeKeys.length ? previous.find(request => !request.withdrawn) ?? previous[0] : undefined;
  if (scope.specialEpisodeKeys.length && input.specialsRequested(prior?.id))
    throw new TvCatalogError("A selected special is already requested. Refresh the show and select only unrequested specials.", "unsupported");
  return [{ entry, policy: prior?.policy ?? input.policy(), episodeKeys: [...wanted] }];
}

function scopeLoss() {
  return new Error("Previously selected TV episodes no longer map to the approved seasons; retaining the existing scope");
}

/** Check before expensive enrichment, then read again inside admission after the await. */
export function seerrScope(episodes: { key: string }[], wanted: Set<string>) {
  if (episodes.some(ep => !wanted.has(ep.key))) throw scopeLoss();
}

function seerrSelections(input: Seerr, priorCoverage: PriorCoverage): Selection[] {
  const { wanted } = input;
  const prior = new Map(input.prior().map(row => [row.key, row]));
  const covered = new Set<string>();
  const selections: Selection[] = [];
  for (const entry of input.entries) {
    const episodeKeys = entry.episodes.filter(ep => wanted.has(ep.key)).map(ep => ep.key);
    if (!episodeKeys.length) continue;
    for (const key of episodeKeys) {
      if (covered.has(key)) throw new Error("Anime projection assigned an episode to multiple works");
      covered.add(key);
    }
    const previous = prior.get(entry.key);
    if (previous) {
      const variant = savedRequestVariantSchema.safeParse(previous.source);
      if (variant.success && variant.data.request.is4k !== input.is4k)
        throw new Error("Seerr changed the resolution variant of a saved TV request");
      seerrScope(previous.episodes, new Set(episodeKeys));
      priorCoverage.set(previous.requestId, new Set(previous.episodes.filter(aired).map(ep => ep.id)));
      prior.delete(entry.key);
    }
    selections.push({ entry, policy: previous?.policy ?? input.policy, episodeKeys });
  }
  if (prior.size) throw scopeLoss();
  if (covered.size !== wanted.size) throw new Error("Anime projection lost requested episode identities");
  return selections;
}

/** Both callers hold the writer lock across scope checks, claims, retention and
 * reservations, including every work in a split approval. No provider I/O here. */
export function admitTvDemand(input: Viewer | Seerr) {
  const prior: PriorCoverage = new Map();
  const selections = input.source === "viewer" ? viewerSelections(input) : seerrSelections(input, prior);
  const restore = input.source === "viewer" || (!input.backfill && !prior.size);
  const requests = selections.map(selection => {
    const result = input.record(selection);
    const { requestId, targetId, episodeIds } = result;
    // An origin refresh extends metadata even after withdrawal. It cannot renew the claim.
    if (input.withdrawn(requestId)) return result;
    const presence = input.presence(targetId);
    const restoring = input.source === "viewer" && (presence === "evicted" || input.wantedCount(requestId) !== episodeIds.length);
    if (restore) input.restore(targetId, episodeIds);
    if (!presence || (input.source === "viewer" && presence === "evicted")) input.ensurePresent(targetId);
    else if (presence === "evicted") return result;
    if (input.source === "viewer") input.markOrAdopt(targetId, requestId);
    const missing = input.missing(requestId).filter(aired);
    const previous = prior.get(requestId);
    if (missing.some(ep => !previous?.has(ep.id))) {
      // Seerr's prior coverage distinguishes replay from extension. For viewers
      // bind retries to the real claim generation and aired roster unless restoring.
      const commandId = input.source === "seerr" || restoring ? undefined : "tv-initial:" + createHash("sha256")
        .update(JSON.stringify([targetId, requestId, input.generation(result), missing.map(ep => ep.id)])).digest("hex");
      input.admitInitial(requestId, commandId);
    }
    return result;
  });
  if (input.source === "seerr") input.clearMappingIssue();
  return requests;
}
