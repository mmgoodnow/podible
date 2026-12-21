import { z } from "zod";
import { canonicalTvSeasons, tvSpecialEpisodeKeySchema, verifiedTvSpecials, TvCatalogError, type TvCatalog } from "./catalog";
import type { TvRequest, TvCatalogEntry } from "./types";

const unique = <T>(values: T[]) => new Set(values).size === values.length;
const tmdbIdSchema = z.number().int().positive().safe();
const seasonNumber = z.number().int().nonnegative().safe();
const legacyScopeSchema = z.object({ tmdbId: tmdbIdSchema,
  seasonNumbers: z.array(seasonNumber).min(1).max(500).refine(unique) });
export const tvRequestSelectionSchema = z.object({
  tmdbId: tmdbIdSchema,
  seasonNumbers: z.array(seasonNumber.positive()).max(500).refine(unique, "Duplicate season selection").optional(),
  specialEpisodeKeys: z.array(tvSpecialEpisodeKeySchema).max(500).refine(unique, "Duplicate special selection").optional(),
}).strict().refine(scope => !!(scope.seasonNumbers?.length || scope.specialEpisodeKeys?.length), "Select at least one season or special");
type NativeTvScope = { tmdbId: number; seasonNumbers: number[]; specialEpisodeKeys?: string[] };
export function nativeTvRequestScope(request: Pick<TvRequest, "request_key">): NativeTvScope | null {
  const match = /^native-seasons:([1-9]\d*):(\[[\d,]*\])(?::(\[.*\]))?$/.exec(request.request_key);
  if (!match) return null;
  const tmdbId = Number(match[1]), seasonNumbers = JSON.parse(match[2]!);
  if (!match[3]) return legacyScopeSchema.parse({ tmdbId, seasonNumbers });
  const scope = tvRequestSelectionSchema.parse({ tmdbId, seasonNumbers, specialEpisodeKeys: JSON.parse(match[3]) });
  return { ...scope, seasonNumbers: scope.seasonNumbers! };
}
export function nativeTvRequestSeasonNumbers(scope: NativeTvScope | null): number[] | undefined {
  return scope?.specialEpisodeKeys?.length ? [0, ...scope.seasonNumbers] : scope?.seasonNumbers;
}

export function selectedEpisodeKeys(scope: NativeTvScope, seasons: ReturnType<typeof canonicalTvSeasons>["seasons"]) {
  for (const season of scope.seasonNumbers)
    if (!seasons.has(season)) throw new TvCatalogError(`Season ${season} has no canonical TVDB episode metadata; refresh the catalog or select a supported season.`, "unsupported");
  const specialKeys = scope.specialEpisodeKeys ?? [];
  if (specialKeys.length) {
    const verified = new Set(verifiedTvSpecials(seasons).map(special => special.episodeKey));
    if (specialKeys.some(key => !verified.has(key)))
      throw new TvCatalogError("A selected episode is not a verified TVDB special for this show. Refresh the catalog and select again.", "unsupported");
  }
  return new Set([...specialKeys, ...scope.seasonNumbers.flatMap(season => seasons.get(season)!.map(ep => ep.key))]);
}

export type NativeRefresh = {
  requests(): Pick<TvRequest, "id" | "request_key">[];
  cursor(): number;
  resolve: TvCatalog["resolve"];
  extend(requestId: number, entry: TvCatalogEntry, selected: Set<string>): boolean;
  advance(requestId: number): void;
  assertCurrent(): void;
};

/** Metadata only. Re-check membership under the same lock as the extension. */
export function verifyNativeExtension(previous: Pick<TvCatalogEntry, "key" | "tvdbId">, episodes: { key: string }[],
  entry: TvCatalogEntry, selected: Set<string>) {
  if (previous.key !== entry.key || previous.tvdbId !== entry.tvdbId || episodes.some(ep => !selected.has(ep.key)))
    throw new TvCatalogError("Canonical work or episode membership changed; retaining existing request identities.", "unsupported");
}

export async function refreshNativeTvRequests(d: NativeRefresh, limit = 25) {
  const requests = d.requests().filter(request => nativeTvRequestScope(request));
  // Rotate bounded batches; one unavailable series must not starve the rest.
  const cursor = d.cursor();
  const sorted = [...requests].sort((a, b) => a.id - b.id);
  const batch = [...sorted.filter(r => r.id > cursor), ...sorted.filter(r => r.id <= cursor)].slice(0, z.number().int().min(1).max(100).parse(limit));
  const errors: { requestId: number; message: string }[] = [];
  let refreshed = 0;
  const resolved = new Map<number, ReturnType<TvCatalog["resolve"]>>();
  for (const request of batch) {
    d.assertCurrent();
    const scope = nativeTvRequestScope(request)!;
    try {
      let pending = resolved.get(scope.tmdbId);
      if (!pending) { pending = d.resolve(scope.tmdbId); resolved.set(scope.tmdbId, pending); }
      const { entry, seasons } = canonicalTvSeasons(await pending, scope.tmdbId);
      if (d.extend(request.id, entry, selectedEpisodeKeys(scope, seasons))) refreshed++;
    } catch (error) {
      d.assertCurrent();
      errors.push({ requestId: request.id, message: error instanceof TvCatalogError ? error.message : "TV metadata refresh failed; existing request scope was retained." });
    }
  }
  d.assertCurrent();
  if (batch.length) d.advance(batch.at(-1)!.id);
  return { refreshed, errors };
}
