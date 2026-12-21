import { z } from "zod";
import { seerrScope } from "./admission";
import type { AnimeCatalogProjection } from "./anime";
import { type SonarrCatalog, MissingSonarrSeries } from "./sonarr";
import { approvedSeerrTv, selectedSeerrTvSeasons, TvUpstreamError, type SeerrTvRequest, type SeerrTvSource, type SeerrTvSeason } from "./upstream";
import type { TvCatalogEntry, TvCatalogEpisode } from "./types";
import { canonicalTvSeasons, TvCatalogError, type TvCatalog } from "./catalog";
import { refreshNativeTvRequests, type NativeRefresh } from "./native";
import { EpisodeMappingError, mapRequestedEpisodes, type EpisodeMappingResearch } from "./episode-crosswalk";

export const tvSyncPayloadSchema = z.object({
  backfillRequestIds: z.array(z.number().int().positive()).min(1).max(5).optional(),
}).strict();
export const feedSchema = z.object({ baselineId: z.number().int().nonnegative(), cursor: z.string().datetime() });
export const legacyOriginSourceSchema = z.object({ episodeLimit: z.number() });
export function tvSeerrFeedKey(instance: string) { return `tv-seerr-feed:${instance}`; }
export function tvSeerrMappingKey(instance: string) { return `tv-seerr-season-mapping:${instance}`; }
export const tvSeerrMappingIssueSchema = z.object({
  requestId: z.number().int().positive(), title: z.string(), tmdbId: z.number().int().positive(),
  tvdbId: z.number().int().positive().nullable(), approvedSeasons: z.array(z.number().int().nonnegative()),
  catalogSeasons: z.array(z.number().int().nonnegative()), reason: z.string(),
  firstSeenAt: z.iso.datetime(), lastAttemptAt: z.iso.datetime(),
});
/** Server diagnostics plus retry intent, separate from a feed cursor or acquisition scope. */
export function tvSeerrMappingIssues(repo: { getJsonState(key: string): unknown }, instance: string) {
  return z.array(tvSeerrMappingIssueSchema).parse(repo.getJsonState(tvSeerrMappingKey(instance)) ?? []);
}
export type TvSyncServices = {
  source: SeerrTvSource;
  fallbackCatalog?: Pick<TvCatalog, "resolve">;
  catalog: Pick<SonarrCatalog, "resolveSeerr"> & Partial<Pick<SonarrCatalog, "poster" | "instance">>;
  enrich: (entry: TvCatalogEntry) => Promise<AnimeCatalogProjection>;
  researchEpisodes?: EpisodeMappingResearch;
};

type MappingIssue = z.infer<typeof tvSeerrMappingIssueSchema>;
type Feed = z.infer<typeof feedSchema>;
type Artwork = {
  missing(): { id: number; seriesId: number | null; tvdbId: number | null; tmdbId: number | null }[];
  poster: SonarrCatalog["poster"];
  commit(entryId: number, poster: string | null): void;
  unavailable(entryId: number): void;
};

type Bridge = {
  feed(): Feed | null;
  latestId(): Promise<number>;
  start(feed: Feed): Feed;
  request: SeerrTvSource["request"];
  incremental?: {
    changes: SeerrTvSource["changes"];
    imported(requestId: number): boolean;
    legacyIds(): number[];
    pending(): Pick<MappingIssue, "requestId" | "lastAttemptAt">[];
    retry(requestId: number): Promise<SeerrTvRequest>;
    attempted(requestId: number): void;
    advance(through: string): void;
  };
  clear(requestId: number): void;
  defer(issue: Omit<MappingIssue, "firstSeenAt" | "lastAttemptAt">): void;
  resolveSeerr: SonarrCatalog["resolveSeerr"];
  fallback?: TvCatalog["resolve"];
  mapping?: {
    season: NonNullable<SeerrTvSource["season"]>;
    previous(key: string, requestId: number): TvCatalogEpisode[];
    research(requestId: number, input: Parameters<EpisodeMappingResearch>[0]): ReturnType<EpisodeMappingResearch>;
  };
  priorEpisodes(requestId: number): { key: string }[];
  enrich(entry: TvCatalogEntry): Promise<AnimeCatalogProjection>;
  admitApproved(request: SeerrTvRequest, projection: Pick<AnimeCatalogProjection, "entries" | "warnings">, wanted: Set<string>): void;
};

export type TvSync = {
  artwork?: Artwork;
  native?: NativeRefresh;
  bridge?: Bridge;
  log(message: string): void;
};

/** Backfill old, unchanged works without loading episodes or doing HTTP on Library reads. */
export async function hydrateMissingTvArtwork(d: Artwork) {
  for (const { id, seriesId, tvdbId, tmdbId } of d.missing()) {
    let poster = null;
    if (seriesId && (tvdbId || tmdbId)) {
      try { poster = await d.poster({ sonarrSeriesId: seriesId, tvdbId, tmdbId }); }
      catch { d.unavailable(id); }
    }
    d.commit(id, poster);
  }
}

async function resolveCatalog(request: SeerrTvRequest, resolve: Bridge["resolveSeerr"], fallback: Bridge["fallback"]) {
  // Only a genuinely absent work may fall back, never ambiguity or an outage.
  try { return await resolve(request); }
  catch (error) {
    if (!(error instanceof MissingSonarrSeries)) throw error;
  }
  const { tmdbId, tvdbId } = request.media;
  if (!fallback || !tvdbId) return null;
  try {
    const entry = await fallback(tmdbId);
    if (entry.tvdbId !== tvdbId || entry.tmdbId !== tmdbId) return null;
    return canonicalTvSeasons(entry, tmdbId).entry;
  } catch (error) {
    if (!(error instanceof TvCatalogError)) throw error;
    return null;
  }
}

export async function syncTvRequests(d: TvSync, input: z.infer<typeof tvSyncPayloadSchema>): Promise<"done"> {
  if (!input.backfillRequestIds) {
    if (d.artwork) await hydrateMissingTvArtwork(d.artwork);
    if (d.native) {
      const result = await refreshNativeTvRequests(d.native);
      for (const error of result.errors) d.log(`[tv-native] request=${error.requestId} metadata unavailable: ${error.message}`);
    }
  }
  const bridge = d.bridge;
  if (!bridge) {
    if (input.backfillRequestIds) throw new Error("Configure Seerr and the read-only TV bridge before requesting historical TV backfill");
    return "done";
  }

  const feed = bridge.feed() ?? bridge.start({ baselineId: await bridge.latestId(), cursor: new Date().toISOString() });
  const requests: SeerrTvRequest[] = [];
  let through: string | undefined;
  if (input.backfillRequestIds) {
    for (const id of new Set(input.backfillRequestIds)) {
      const request = await bridge.request(id);
      if (request.id !== id || !approvedSeerrTv(request)) throw new Error(`Seerr request ${id} is not approved TV`);
      requests.push(request);
    }
  } else {
    const incremental = bridge.incremental!;
    const changed = await incremental.changes(feed.cursor);
    through = changed.through;
    for (const request of changed.requests)
      if (request.id > feed.baselineId || incremental.imported(request.id)) requests.push(request);
    // Upgrade only known legacy origins. Never scan unrelated request history.
    const seen = new Set(requests.map(request => request.id));
    for (const id of incremental.legacyIds()) {
      if (seen.has(id)) continue;
      const request = await bridge.request(id);
      if (request.id !== id) throw new Error(`Seerr request ${id} returned a different identity`);
      requests.push(request);
      seen.add(id);
    }
    // A deferred metadata retry must not stall healthy approvals in this window.
    const pending = incremental.pending().filter(issue => !seen.has(issue.requestId))
      .sort((a, b) => a.lastAttemptAt.localeCompare(b.lastAttemptAt) || a.requestId - b.requestId).slice(0, 8);
    for (const issue of pending) {
      let request: SeerrTvRequest;
      try { request = await incremental.retry(issue.requestId); }
      catch (error) {
        if (!(error instanceof TvUpstreamError)) throw error;
        incremental.attempted(issue.requestId);
        d.log(`[tv-seerr] request=${issue.requestId} metadata unavailable${error.status ? ` (HTTP ${error.status})` : ""}; approved season mapping remains pending`);
        continue;
      }
      if (request.id !== issue.requestId) throw new Error("Deferred Seerr request returned another identity");
      requests.push(request);
    }
  }
  for (const request of requests) {
    if (!approvedSeerrTv(request)) {
      bridge.clear(request.id);
      continue;
    }
    const seasons = new Set(selectedSeerrTvSeasons(request));
    const defer = (reason: string, title: string, tvdbId: number | null, catalogSeasons: number[]) => {
      bridge.defer({ requestId: request.id, title, tmdbId: request.media.tmdbId,
        tvdbId, approvedSeasons: [...seasons], catalogSeasons,
        reason: `${reason} Approval retained; no partial request, ordinal remapping or download performed.` });
      d.log(`[tv-seerr] request=${request.id} pending episode mapping`);
    };
    let catalog = await resolveCatalog(request, bridge.resolveSeerr, bridge.fallback);
    if (!catalog) {
      defer("No verified series match in Sonarr or the TV catalog.", `TV request #${request.id}`, request.media.tvdbId ?? null, []);
      continue;
    }
    const catalogSeasons = [...new Set(catalog.episodes.flatMap(episode => episode.numbering
      .filter(number => number.scheme === "tvdb:aired" && number.season !== null).map(number => number.season!)))].sort((a, b) => a - b);
    let selectedKeys: string[] | null = null, mappingProblem: string | null = null;
    const mapping = bridge.mapping;
    if (mapping) {
      try {
        const metadata: SeerrTvSeason[] = [];
        for (const season of seasons) metadata.push(await mapping.season(request.media.tmdbId, season));
        const mapped = await mapRequestedEpisodes({
          entry: catalog, tmdbId: request.media.tmdbId, seasons: [...seasons], metadata,
          previous: mapping.previous(catalog.key, request.id),
          research: input => mapping.research(request.id, input),
        });
        catalog = mapped.entry; selectedKeys = mapped.selectedKeys;
      } catch (error) {
        if (!(error instanceof EpisodeMappingError)) throw error;
        mappingProblem = error.message;
      }
    } else if ([...seasons].some(season => !catalogSeasons.includes(season))) {
      mappingProblem = "Explicit provider episode mapping is required; season metadata is unavailable.";
    }
    if (mappingProblem) {
      defer(mappingProblem, catalog.title, catalog.tvdbId, catalogSeasons);
      continue;
    }
    const selected = catalog.episodes.filter((episode) => selectedKeys ? selectedKeys.includes(episode.key) : episode.numbering.some((number) =>
      number.scheme === "tvdb:aired" && number.season !== null && seasons.has(number.season)));
    if (!selected.length) throw new Error(`Seerr request ${request.id} has no explicitly mapped episodes in its approved seasons`);
    const wanted = new Set(selected.map(episode => episode.key));
    if (catalog.anime) seerrScope(bridge.priorEpisodes(request.id), wanted);
    const projection = catalog.anime ? await bridge.enrich(catalog) : { entries: [catalog], warnings: [] };
    bridge.admitApproved(request, projection, wanted);
  }
  if (through !== undefined) bridge.incremental!.advance(through);
  return "done";
}
