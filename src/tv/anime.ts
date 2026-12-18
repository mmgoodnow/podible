import { XMLParser, XMLValidator } from "fast-xml-parser";
import type { TvCatalogEntry } from "./types";
import {
  ANILIST_URL, ANIME_LINKS_URL, ANIME_MAPPING_URL, MAX_EPISODES, MAX_WARNINGS,
  animeCoordinates, animeLinks, animeMappings, parseAniListMedia, projectAnimeEntries,
  rateLimited, validAniListId, warn,
  type AnimeLink, type AnimeMapping, type AnimeProjection, type AnimeTvdbEpisode, type AnimeWarning, type AniListMedia,
} from "@podible/tv/anime";

export { ANILIST_URL, ANIME_LINKS_URL, ANIME_MAPPING_URL, parseAniListMedia, projectAnimeEntries,
  type AnimeLink, type AnimeMapping, type AnimeProjection, type AnimeTvdbEpisode, type AnimeWarning, type AniListMedia };

const MAX_DATASET_BYTES = 16 * 1024 * 1024;
function checkText(text: string) {
  if (Buffer.byteLength(text) > MAX_DATASET_BYTES) throw new Error("Anime dataset exceeds byte limit");
}

/** Only explicit TVDB IDs are indexed. Empty/unknown/movie/provider-specific IDs are not matches. */
export function parseAnimeListXml(xml: string): { records: AnimeMapping[]; warnings: AnimeWarning[] } {
  checkText(xml);
  if (/<!DOCTYPE|<!ENTITY/i.test(xml) || XMLValidator.validate(xml) !== true)
    throw new Error("Invalid or unsafe anime mapping XML");
  return animeMappings(new XMLParser({ ignoreAttributes: false, attributeNamePrefix: "@_",
    parseAttributeValue: false, parseTagValue: false, trimValues: true }).parse(xml));
}

export function parseAnimeLinksJson(json: string): { links: AnimeLink[]; warnings: AnimeWarning[] } {
  checkText(json);
  return animeLinks(JSON.parse(json));
}

export class AnimeMetadataUnavailableError extends Error {
  constructor(message: string, readonly retryAt?: number) { super(message); }
}
export interface AnimeAdapterOptions {
  fetch?: (url: string, init?: RequestInit) => Promise<Response>;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
  datasetTtlMs?: number;
  mediaTtlMs?: number;
  maxCacheEntries?: number;
  maxMediaRequests?: number;
  timeoutMs?: number;
  maxDatasetBytes?: number;
  maxMediaBytes?: number;
  minRequestIntervalMs?: number;
}
interface AnimeDatasets {
  mappings: AnimeMapping[];
  links: AnimeLink[];
  warnings: AnimeWarning[];
}
export interface AnimeCatalogProjection {
  entries: TvCatalogEntry[];
  warnings: AnimeWarning[];
  unmappedEpisodeKeys: string[];
}
export interface AnimeMetadataAdapter {
  loadDatasets(): Promise<AnimeDatasets>;
  getMedia(anilistId: number): Promise<AniListMedia>;
  enrich(input: { tvdbId: number; episodes: readonly AnimeTvdbEpisode[] }): Promise<AnimeProjection>;
  enrichAnimeEntry(entry: TvCatalogEntry): Promise<AnimeCatalogProjection>;
}
const RELATIONS_QUERY = `query AnimeSidecar($id: Int!) {
  Media(id: $id, type: ANIME) {
    id type episodes title { english romaji native }
    relations { edges { relationType(version: 3) node { id type title { english romaji native } } } }
  }
}`;
function option(value: number | undefined, fallback: number, min: number, max: number) {
  const n = value ?? fallback;
  if (!Number.isSafeInteger(n) || n < min || n > max) throw new Error("Invalid anime adapter limit");
  return n;
}

/** Optional sidecar: no DB, credentials, provider identity replacement, or recursive relation fetches. */
export function createAnimeMetadataAdapter(options: AnimeAdapterOptions = {}): AnimeMetadataAdapter {
  const fetcher = options.fetch ?? fetch;
  const now = options.now ?? Date.now;
  const sleep = options.sleep ?? (ms => new Promise(resolve => setTimeout(resolve, ms)));
  const datasetTtl = option(options.datasetTtlMs, 24 * 60 * 60_000, 0, 7 * 24 * 60 * 60_000);
  const mediaTtl = option(options.mediaTtlMs, 6 * 60 * 60_000, 0, 7 * 24 * 60 * 60_000);
  const cacheLimit = option(options.maxCacheEntries, 64, 1, 128);
  const requestLimit = option(options.maxMediaRequests, 8, 0, 16);
  const timeout = option(options.timeoutMs, 15_000, 1, 30_000);
  const datasetBytes = option(options.maxDatasetBytes, MAX_DATASET_BYTES, 1, MAX_DATASET_BYTES);
  const mediaBytes = option(options.maxMediaBytes, 256 * 1024, 1, 1024 * 1024);
  const interval = option(options.minRequestIntervalMs, 2_100, 0, 10_000);
  let snapshot: { until: number; value: AnimeDatasets } | undefined;
  let loading: Promise<AnimeDatasets> | undefined;
  let busy = false;
  let nextAniListRequest = 0;
  const cooldown = new Map<string, number>();
  const cache = new Map<number, { until: number; value: AniListMedia }>();
  const pending = new Map<number, Promise<AniListMedia>>();

  async function request(url: string, maxBytes: number, init: RequestInit = {}): Promise<string> {
    const host = new URL(url).host;
    const retryAt = cooldown.get(host) ?? 0;
    if (retryAt > now()) throw new AnimeMetadataUnavailableError("Anime upstream is cooling down", retryAt);
    if (busy) throw new AnimeMetadataUnavailableError("Anime adapter is busy; retry later");
    busy = true;
    const controller = new AbortController();
    let reader: Pick<ReadableStreamDefaultReader<Uint8Array>, "read" | "cancel" | "releaseLock"> | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      if (url === ANILIST_URL && nextAniListRequest > now())
        await sleep(Math.min(interval, nextAniListRequest - now()));
      const deadline = new Promise<never>((_, reject) => {
        timer = setTimeout(() => { controller.abort(); void reader?.cancel().catch(() => {});
          reject(new AnimeMetadataUnavailableError("Anime upstream timed out")); }, timeout);
      });
      const work = async () => {
        const response = await fetcher(url, { ...init, redirect: "error", signal: controller.signal });
        controller.signal.throwIfAborted();
        if (url === ANILIST_URL) nextAniListRequest = now() + interval;
        if (!response.ok || response.headers.get("x-ratelimit-remaining") === "0") {
          const raw = response.headers.get("retry-after");
          const seconds = raw !== null && /^\d+(?:\.\d+)?$/.test(raw) ? Number(raw) : NaN;
          const date = raw !== null && !Number.isFinite(seconds) ? Date.parse(raw) : NaN;
          const reset = Number(response.headers.get("x-ratelimit-reset")) * 1000;
          const exhausted = response.status === 429 || response.headers.get("x-ratelimit-remaining") === "0";
          const retry = Math.max(now() + (exhausted ? 60_000 : 1_000),
            Number.isFinite(seconds) ? now() + seconds * 1000 : 0,
            Number.isFinite(date) ? date : 0, Number.isFinite(reset) ? reset : 0);
          cooldown.set(host, retry);
          if (!response.ok) {
            await response.body?.cancel();
            throw new AnimeMetadataUnavailableError(`Anime upstream returned HTTP ${response.status}`, retry);
          }
        }
        const length = response.headers.get("content-length");
        if (length !== null && Number(length) > maxBytes) {
          await response.body?.cancel();
          throw new AnimeMetadataUnavailableError("Anime response exceeds byte limit");
        }
        reader = response.body?.getReader();
        if (!reader) throw new AnimeMetadataUnavailableError("Anime upstream returned an empty body");
        const bytes = Buffer.allocUnsafe(maxBytes);
        let size = 0;
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            if (size + value.byteLength > maxBytes) throw new AnimeMetadataUnavailableError("Anime response exceeds byte limit");
            bytes.set(value, size);
            size += value.byteLength;
          }
          return bytes.toString("utf8", 0, size);
        } finally { await reader.cancel().catch(() => {}); reader.releaseLock(); }
      };
      return await Promise.race([work(), deadline]);
    } catch (error) {
      cooldown.set(host, Math.max(cooldown.get(host) ?? 0, now() + 1_000));
      if (error instanceof AnimeMetadataUnavailableError) throw error;
      throw new AnimeMetadataUnavailableError("Anime upstream is unavailable or invalid");
    } finally { if (timer) clearTimeout(timer); controller.abort(); busy = false; }
  }
  async function loadDatasets(): Promise<AnimeDatasets> {
    if (snapshot && snapshot.until > now()) return structuredClone(snapshot.value);
    if (loading) return structuredClone(await loading);
    loading = (async () => {
      const mappings = parseAnimeListXml(await request(ANIME_MAPPING_URL, datasetBytes));
      const links = parseAnimeLinksJson(await request(ANIME_LINKS_URL, datasetBytes));
      const value = { mappings: mappings.records, links: links.links,
        warnings: [...mappings.warnings, ...links.warnings].slice(0, MAX_WARNINGS) };
      snapshot = { until: now() + datasetTtl, value };
      return value;
    })();
    try { return structuredClone(await loading); }
    catch (error) {
      const host = new URL(ANIME_MAPPING_URL).host;
      cooldown.set(host, Math.max(cooldown.get(host) ?? 0, now() + 1_000));
      throw error;
    } finally { loading = undefined; }
  }
  async function getMedia(anilistId: number): Promise<AniListMedia> {
    if (!validAniListId(anilistId)) throw new Error("Invalid AniList ID");
    const cached = cache.get(anilistId);
    if (cached && cached.until > now()) {
      cache.delete(anilistId); cache.set(anilistId, cached);
      return structuredClone(cached.value);
    }
    const existing = pending.get(anilistId);
    if (existing) return structuredClone(await existing);
    if (pending.size >= 16) throw new AnimeMetadataUnavailableError("Too many pending AniList requests");
    const loading = (async () => {
      const text = await request(ANILIST_URL, mediaBytes, { method: "POST",
        headers: { Accept: "application/json", "Content-Type": "application/json" },
        body: JSON.stringify({ query: RELATIONS_QUERY, variables: { id: anilistId } }) });
      const payload: unknown = JSON.parse(text);
      if (rateLimited(payload))
        throw new AnimeMetadataUnavailableError("AniList GraphQL is rate limited", now() + 60_000);
      const value = parseAniListMedia(payload, anilistId);
      cache.delete(anilistId);
      while (cache.size >= cacheLimit) cache.delete(cache.keys().next().value!);
      cache.set(anilistId, { until: now() + mediaTtl, value });
      return value;
    })();
    pending.set(anilistId, loading);
    try { return structuredClone(await loading); }
    catch (error) {
      const host = new URL(ANILIST_URL).host;
      cooldown.set(host, Math.max(cooldown.get(host) ?? 0, now() + 1_000,
        error instanceof AnimeMetadataUnavailableError ? error.retryAt ?? 0 : 0));
      throw error;
    } finally { pending.delete(anilistId); }
  }
  async function enrich(input: { tvdbId: number; episodes: readonly AnimeTvdbEpisode[] }): Promise<AnimeProjection> {
    // Validate before any network I/O.
    projectAnimeEntries({ ...input, mappings: [], links: [] });
    let datasets: AnimeDatasets;
    try { datasets = await loadDatasets(); }
    catch { return { entries: [], unmappedEpisodeKeys: input.episodes.map(e => e.key),
      warnings: [{ code: "metadata-unavailable", message: "Anime datasets unavailable; retain base TV catalog" }] }; }
    const mappings = datasets.mappings.filter(m => m.tvdbId === input.tvdbId);
    if (mappings.length > 200) return { entries: [], unmappedEpisodeKeys: input.episodes.map(e => e.key),
      warnings: [{ code: "request-limit", message: "Aggregate exceeds anime work limit; retain base TV catalog" }] };
    const ids = [...new Set(mappings.filter(m => !m.unsupported).flatMap(m =>
      datasets.links.filter(l => l.anidbId === m.anidbId).map(l => l.anilistId)))];
    const warnings: AnimeWarning[] = datasets.warnings.filter(w =>
      w.anidbId === undefined || mappings.some(m => m.anidbId === w.anidbId));
    const media: AniListMedia[] = [];
    for (const id of ids.slice(0, requestLimit)) {
      try { media.push(await getMedia(id)); }
      catch { warn(warnings, { code: "metadata-unavailable",
        message: `Exact AniList ${id} unavailable; no relation/title inference` }); }
    }
    if (ids.length > requestLimit) warn(warnings, { code: "request-limit",
      message: "AniList work request limit reached; remaining works use mapping evidence only" });
    const result = projectAnimeEntries({ ...input, mappings, links: datasets.links, media });
    result.warnings = [...warnings, ...result.warnings].slice(0, MAX_WARNINGS);
    return result;
  }
  async function enrichAnimeEntry(entry: TvCatalogEntry): Promise<AnimeCatalogProjection> {
    if (entry.episodes.length > MAX_EPISODES) throw new Error("Anime entry exceeds episode limit");
    if (!entry.tvdbId) return { entries: [structuredClone(entry)], unmappedEpisodeKeys: entry.episodes.map(e => e.key),
      warnings: [{ code: "unmapped-episode", message: "No explicit aggregate TVDB ID; anime split not attempted" }] };
    const { coordinates, warnings } = animeCoordinates(entry.episodes);
    const projected = coordinates.length ? await enrich({ tvdbId: entry.tvdbId, episodes: coordinates })
      : { entries: [], warnings: [], unmappedEpisodeKeys: [] };
    const originals = new Map(entry.episodes.map(e => [e.key, e]));
    const mapped = new Set(projected.entries.flatMap(e => e.episodes.map(ep => ep.key)));
    const entries: TvCatalogEntry[] = projected.entries.map(work => {
      const source = `${ANIME_MAPPING_URL}#anidb:${work.anidbId}`;
      return { key: work.key, tvdbId: work.tvdbId, tmdbId: entry.tmdbId,
        // Neither aggregate year nor an arbitrary requested episode establishes work premiere year.
        title: work.title, anime: true, year: null, aliases: [], source,
        refs: [...(entry.refs ?? []), { provider: "anidb", id: String(work.anidbId), instance: null, source },
          ...(work.anilistId ? [{ provider: "anilist" as const, id: String(work.anilistId), instance: null,
            source: ANIME_LINKS_URL }] : [])], relations: work.relations,
        episodes: work.episodes.map(ep => ({ ...structuredClone(originals.get(ep.key)!),
          numbering: [...structuredClone(originals.get(ep.key)!.numbering),
            ...ep.numbering.filter(n => n.scheme === "anidb").map(n => ({ ...n, absolute: null }))] })) };
    });
    const unmatched = entry.episodes.filter(ep => !mapped.has(ep.key));
    if (unmatched.length || !entries.length) entries.push({ ...structuredClone(entry), episodes: structuredClone(unmatched) });
    return { entries, warnings: [...warnings, ...projected.warnings].slice(0, MAX_WARNINGS),
      unmappedEpisodeKeys: unmatched.map(e => e.key) };
  }
  return { loadDatasets, getMedia, enrich, enrichAnimeEntry };
}

let defaultAdapter: AnimeMetadataAdapter | undefined;
/** Reuse a factory-created adapter for injected fetch/clock/cache boundaries. */
export async function enrichAnimeEntry(entry: TvCatalogEntry,
  adapter: AnimeMetadataAdapter = defaultAdapter ??= createAnimeMetadataAdapter()): Promise<AnimeCatalogProjection> {
  return adapter.enrichAnimeEntry(entry);
}
