import { z } from "zod";
import type { tvNumberingSchema } from "./episodes";

export const ANIME_MAPPING_URL =
  "https://raw.githubusercontent.com/Anime-Lists/anime-lists/master/anime-list-master.xml";
export const ANIME_LINKS_URL =
  "https://raw.githubusercontent.com/Fribb/anime-lists/master/anime-list-full.json";
export const ANILIST_URL = "https://graphql.anilist.co";

const MAX_ROWS = 100_000;
const MAX_RULES = 1_000;
export const MAX_EPISODES = 2_000;
export const MAX_WARNINGS = 1_000;
const MAX_RELATIONS = 200;

export interface AnimeWarning {
  code: "invalid-record" | "unsupported-mapping" | "conflicting-link" |
    "ambiguous-mapping" | "unmapped-episode" | "metadata-unavailable" | "missing-relations" | "request-limit";
  message: string;
  anidbId?: number;
  episodeKey?: string;
}
type Pair = { kind: "pair"; nativeSeason: number; nativeEpisode: number;
  tvdbSeason: number; tvdbEpisode: number };
type Range = { kind: "range"; nativeSeason: number; start: number; end: number;
  offset: number; tvdbSeason: number };
export interface AnimeMapping {
  anidbId: number;
  tvdbId: number;
  title: string;
  defaultTvdbSeason?: number;
  episodeOffset: number;
  rules: (Pair | Range)[];
  /** An unsupported TVDB rule makes this work unsafe to project, not a partial match. */
  unsupported: boolean;
  unsupportedDefault?: boolean;
}
export interface AnimeLink { anidbId: number; anilistId: number }
export interface AnimeTvdbEpisode {
  /** The original provider episode key, usually tvdb:<episode ID>. */
  key: string;
  title?: string | null;
  airDate?: string | null;
  runtimeMinutes?: number | null;
  season: number;
  episode: number;
  absolute?: number | null;
}
export interface AnimeNumbering {
  scheme: "tvdb:aired" | "anidb";
  season: number;
  episode: number;
  absolute?: number | null;
  source: string;
}
export interface AnimeRelation {
  key: string;
  title: string;
  relation: string;
  source: string;
}
export interface AnimeEntry {
  key: string;
  title: string;
  anime: true;
  anidbId: number;
  anilistId?: number;
  tvdbId: number;
  episodes: {
    key: string;
    sourceEpisodeKey: string;
    title: string | null;
    airDate: string | null;
    runtimeMinutes: number | null;
    numbering: AnimeNumbering[];
  }[];
  relations: AnimeRelation[];
}
export interface AniListMedia {
  id: number;
  title: string;
  episodeCount: number | null;
  relations: { anilistId: number; title: string; relation: string }[];
}
export interface AnimeProjection {
  entries: AnimeEntry[];
  warnings: AnimeWarning[];
  unmappedEpisodeKeys: string[];
}

const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
const array = (value: unknown): unknown[] => value === undefined ? [] :
  Array.isArray(value) ? value : [value];
function integer(value: unknown, min = 0): number | undefined {
  if (typeof value !== "string" && typeof value !== "number") return;
  if (typeof value === "string" && !/^-?\d+$/.test(value)) return;
  const n = Number(value);
  return Number.isSafeInteger(n) && n >= min && n <= 1_000_000_000 ? n : undefined;
}
export function warn(warnings: AnimeWarning[], warning: AnimeWarning) {
  if (warnings.length < MAX_WARNINGS) warnings.push(warning);
}

export function validAniListId(id: number) {
  return integer(id, 1) !== undefined;
}

export function rateLimited(payload: unknown) {
  return array(record(payload).errors).some(e => integer(record(e).status) === 429);
}

/** Only explicit TVDB IDs are indexed. Empty/unknown/movie/provider-specific IDs are not matches. */
export function animeMappings(document: unknown) {
  const parsed = record(document);
  if (!("anime-list" in parsed)) throw new Error("Missing anime-list root");
  const rows = array(record(parsed["anime-list"]).anime);
  if (rows.length > MAX_ROWS) throw new Error("Anime dataset exceeds row limit");
  const records: AnimeMapping[] = [];
  const warnings: AnimeWarning[] = [];
  const identities = new Map<number, AnimeMapping>();
  for (const value of rows) {
    const row = record(value);
    const tvdbId = integer(row["@_tvdbid"], 1);
    if (!tvdbId) continue;
    const anidbId = integer(row["@_anidbid"], 1);
    if (!anidbId) {
      warn(warnings, { code: "invalid-record", message: "TVDB mapping without a valid AniDB ID" });
      continue;
    }
    const season = integer(row["@_defaulttvdbseason"]);
    const offset = row["@_episodeoffset"] === "" || row["@_episodeoffset"] === undefined
      ? 0 : integer(row["@_episodeoffset"], -1_000_000);
    const item: AnimeMapping = { anidbId, tvdbId,
      title: typeof row.name === "string" ? row.name : `AniDB ${anidbId}`,
      defaultTvdbSeason: season, episodeOffset: offset ?? 0, rules: [], unsupported: offset === undefined,
      unsupportedDefault: season === undefined && Boolean(row["@_defaulttvdbseason"]) };
    if (season === undefined && row["@_defaulttvdbseason"])
      warn(warnings, { code: "unsupported-mapping", anidbId,
        message: "Default season is not numeric; absolute/letter season defaults are not inferred" });
    const rules = array(record(row["mapping-list"]).mapping);
    if (rules.length > MAX_RULES) throw new Error("Anime work exceeds mapping rule limit");
    for (const value of rules) {
      const rule = record(value);
      if (rule["@_tvdbseason"] === undefined) continue; // TMDB mappings are not TVDB evidence.
      const nativeSeason = integer(rule["@_anidbseason"]);
      const tvdbSeason = integer(rule["@_tvdbseason"]);
      if ((nativeSeason !== 0 && nativeSeason !== 1) || tvdbSeason === undefined) {
        item.unsupported = true;
        continue;
      }
      const text = rule["#text"];
      if (text !== undefined && text !== "") {
        if (typeof text !== "string" || text.length > 32_000) {
          item.unsupported = true;
          continue;
        }
        for (const token of text.split(";").map(t => t.trim()).filter(Boolean)) {
          const match = /^(\d+)-(\d+)$/.exec(token);
          const nativeEpisode = match ? integer(match[1], 1) : undefined;
          const tvdbEpisode = match ? integer(match[2]) : undefined;
          if (nativeEpisode === undefined || tvdbEpisode === undefined ||
            (nativeSeason === 0 && nativeEpisode >= 201)) {
            item.unsupported = true;
            continue;
          }
          item.rules.push({ kind: "pair", nativeSeason, nativeEpisode, tvdbSeason, tvdbEpisode });
        }
      }
      const hasRange = ["start", "end", "offset"].some(key => rule[`@_${key}`] !== undefined);
      if (hasRange) {
        const start = integer(rule["@_start"], 1);
        const end = integer(rule["@_end"], 1);
        const offset = rule["@_offset"] === undefined ? 0 : integer(rule["@_offset"], -1_000_000);
        if (start === undefined || end === undefined || end < start || offset === undefined ||
          (nativeSeason === 0 && end >= 201)) item.unsupported = true;
        else item.rules.push({ kind: "range", nativeSeason, start, end, offset, tvdbSeason });
      } else if (text === undefined || text === "") {
        item.unsupported = true;
      }
      if (item.rules.length > MAX_RULES) throw new Error("Anime work exceeds expanded rule limit");
    }
    const previous = identities.get(anidbId);
    if (previous) {
      item.unsupported = true;
      previous.unsupported = true;
    } else identities.set(anidbId, item);
    if (item.unsupported) warn(warnings, { code: "unsupported-mapping", anidbId,
      message: "Work has duplicate identity or unsupported TVDB rules; no episodes will be guessed" });
    records.push(item);
  }
  return { records, warnings };
}

export function animeLinks(rows: unknown) {
  if (!Array.isArray(rows) || rows.length > MAX_ROWS) throw new Error("Invalid anime ID crosswalk");
  return uniqueLinks(rows, value => {
    const row = record(value);
    return { anidbId: row.anidb_id, anilistId: row.anilist_id };
  });
}

/** Reject conflicting IDs in either direction instead of selecting the first row. */
function uniqueLinks<T>(rows: readonly T[], ids: (row: T) => { anidbId: unknown; anilistId: unknown }) {
  const forward = new Map<number, Set<number>>();
  const reverse = new Map<number, Set<number>>();
  for (const value of rows) {
    const row = ids(value);
    const a = integer(row.anidbId, 1);
    const l = integer(row.anilistId, 1);
    if (!a || !l) continue;
    if (!forward.has(a)) forward.set(a, new Set());
    if (!reverse.has(l)) reverse.set(l, new Set());
    forward.get(a)!.add(l);
    reverse.get(l)!.add(a);
  }
  const warnings: AnimeWarning[] = [];
  const links: AnimeLink[] = [];
  for (const [anidbId, candidates] of forward) {
    const [anilistId] = candidates;
    if (candidates.size !== 1 || reverse.get(anilistId!)!.size !== 1) {
      warn(warnings, { code: "conflicting-link", anidbId,
        message: "AniDB/AniList crosswalk is not unique; link withheld" });
    } else links.push({ anidbId, anilistId: anilistId! });
  }
  return { links, warnings };
}

const titleSchema = z.object({ english: z.string().nullable().optional(),
  romaji: z.string().nullable().optional(), native: z.string().nullable().optional() });
const relationSchema = z.enum(["ADAPTATION", "PREQUEL", "SEQUEL", "PARENT", "SIDE_STORY",
  "CHARACTER", "SUMMARY", "ALTERNATIVE", "SPIN_OFF", "OTHER", "SOURCE", "COMPILATION", "CONTAINS", "SAME_UNIVERSE"]);
const mediaSchema = z.object({ id: z.number().int().positive(), type: z.literal("ANIME"),
  title: titleSchema, episodes: z.number().int().positive().nullable(),
  relations: z.object({ edges: z.array(z.object({ relationType: relationSchema,
    node: z.object({ id: z.number().int().positive(), type: z.enum(["ANIME", "MANGA"]), title: titleSchema }) })) }) });
const displayTitle = (title: z.infer<typeof titleSchema>, id: number) =>
  title.english || title.romaji || title.native || `AniList ${id}`;

/** Accept only the exact requested anime ID; GraphQL partial/error results are not authoritative. */
export function parseAniListMedia(payload: unknown, requestedId: number): AniListMedia {
  const root = record(payload);
  if (array(root.errors).length) throw new Error("AniList GraphQL returned errors");
  const media = mediaSchema.parse(record(root.data).Media);
  if (media.id !== requestedId) throw new Error("AniList returned a different ID");
  if (media.relations.edges.length > MAX_RELATIONS) throw new Error("AniList relations exceed limit");
  return { id: media.id, title: displayTitle(media.title, media.id), episodeCount: media.episodes,
    relations: media.relations.edges.filter(edge => edge.node.type === "ANIME")
      .map(edge => ({ anilistId: edge.node.id, title: displayTitle(edge.node.title, edge.node.id),
        relation: edge.relationType })) };
}

type Native = { season: number; episode: number };
function natives(mapping: AnimeMapping, source: AnimeTvdbEpisode, count?: number | null): Native[] {
  if (mapping.unsupported) return [];
  const pairs = mapping.rules.filter((r): r is Pair => r.kind === "pair");
  const overridden = (season: number, episode: number) =>
    pairs.some(p => p.nativeSeason === season && p.nativeEpisode === episode);
  const result: Native[] = [];
  for (const rule of mapping.rules) {
    if (rule.tvdbSeason !== source.season) continue;
    if (rule.kind === "pair") {
      if (rule.tvdbEpisode > 0 && rule.tvdbEpisode === source.episode)
        result.push({ season: rule.nativeSeason, episode: rule.nativeEpisode });
    } else {
      const n = source.episode - rule.offset;
      if (n >= rule.start && n <= rule.end && !overridden(rule.nativeSeason, n))
        result.push({ season: rule.nativeSeason, episode: n });
    }
  }
  const n = source.episode - mapping.episodeOffset;
  // Special-season one-offs with explicit regular mappings are closed lists, not unbounded defaults.
  const closedSpecials = mapping.defaultTvdbSeason === 0 && mapping.rules.some(r => r.nativeSeason === 1);
  const explicitlyMapped = mapping.rules.some(r => r.nativeSeason === 1 &&
    (r.kind === "pair" ? r.nativeEpisode === n : n >= r.start && n <= r.end));
  if (!closedSpecials && mapping.defaultTvdbSeason === source.season && n >= 1 &&
    !explicitlyMapped && (count == null || n <= count)) result.push({ season: 1, episode: n });
  return [...new Map(result.map(n => [`${n.season}:${n.episode}`, n])).values()];
}

export interface ProjectAnimeOptions {
  tvdbId: number;
  episodes: readonly AnimeTvdbEpisode[];
  mappings: readonly AnimeMapping[];
  links: readonly AnimeLink[];
  media?: readonly AniListMedia[];
}
export function projectAnimeEntries(input: ProjectAnimeOptions): AnimeProjection {
  if (!integer(input.tvdbId, 1) || input.episodes.length > MAX_EPISODES)
    throw new Error("Invalid or oversized anime projection request");
  if (input.mappings.length > MAX_ROWS || input.links.length > MAX_ROWS || (input.media?.length ?? 0) > 200)
    throw new Error("Anime projection datasets exceed row limit");
  const warnings: AnimeWarning[] = [];
  const unmappedEpisodeKeys: string[] = [];
  const entries = new Map<number, AnimeEntry>();
  const mappings = input.mappings.filter(row => row.tvdbId === input.tvdbId);
  if (mappings.length > 200) throw new Error("Too many anime works for one TVDB series");
  // Also validate injected links: callers need not have used our JSON parser.
  const checkedLinks = uniqueLinks(input.links, link => link);
  warnings.push(...checkedLinks.warnings);
  const links = new Map(checkedLinks.links.map(l => [l.anidbId, l.anilistId]));
  const reverse = new Map(checkedLinks.links.map(l => [l.anilistId, l.anidbId]));
  const media = new Map<number, AniListMedia>();
  for (const item of input.media ?? []) {
    if (media.has(item.id)) throw new Error("Duplicate AniList media ID");
    media.set(item.id, item);
  }
  for (const mapping of mappings) if (mapping.unsupported || mapping.defaultTvdbSeason === undefined)
    warn(warnings, { code: "unsupported-mapping", anidbId: mapping.anidbId,
      message: "Unsupported mapping/default; only supported explicit coordinates can be used" });
  const keys = new Set<string>();
  for (const episode of input.episodes) {
    if (!episode.key || keys.has(episode.key) || integer(episode.season) === undefined ||
      integer(episode.episode, 1) === undefined) throw new Error("Invalid or duplicate TVDB episode");
    keys.add(episode.key);
    const candidates = mappings.flatMap(mapping => natives(mapping, episode,
      media.get(links.get(mapping.anidbId)!)?.episodeCount).map(native => ({ mapping, native })));
    const unsafeCompetitor = mappings.some(m => (m.unsupportedDefault &&
      !candidates.some(c => c.mapping === m)) || (m.unsupported &&
      (m.defaultTvdbSeason === undefined || m.defaultTvdbSeason === episode.season ||
        m.rules.some(r => r.tvdbSeason === episode.season))));
    if (candidates.length !== 1 || unsafeCompetitor) {
      unmappedEpisodeKeys.push(episode.key);
      warn(warnings, { code: unsafeCompetitor ? "unsupported-mapping" : candidates.length ? "ambiguous-mapping" : "unmapped-episode",
        episodeKey: episode.key, message: unsafeCompetitor
          ? "Unsupported competing work may cover these TVDB coordinates; identity withheld" : candidates.length
          ? "Multiple native episodes/works match TVDB coordinates; identity withheld"
          : "No supported explicit/default mapping for TVDB coordinates" });
      continue;
    }
    const { mapping, native } = candidates[0]!;
    let entry = entries.get(mapping.anidbId);
    if (!entry) {
      const anilistId = links.get(mapping.anidbId);
      const detail = media.get(anilistId!);
      entry = { key: `anidb:${mapping.anidbId}`, title: detail?.title ?? mapping.title,
        anime: true, anidbId: mapping.anidbId, anilistId, tvdbId: input.tvdbId, episodes: [],
        relations: detail?.relations.map(relation => ({
          key: reverse.has(relation.anilistId) ? `anidb:${reverse.get(relation.anilistId)}` : `anilist:${relation.anilistId}`,
          title: relation.title, relation: relation.relation, source: `${ANILIST_URL}#Media:${detail!.id}`,
        })) ?? [] };
      entries.set(mapping.anidbId, entry);
      if (!detail) warn(warnings, { code: "missing-relations", anidbId: mapping.anidbId,
        message: anilistId ? "Exact AniList metadata unavailable; relations are unknown, not absent"
          : "No unique AniList crosswalk; AniDB work is valid but relations are unknown" });
    }
    entry.episodes.push({ key: episode.key, sourceEpisodeKey: episode.key,
      title: episode.title ?? null, airDate: episode.airDate ?? null,
      runtimeMinutes: episode.runtimeMinutes ?? null,
      numbering: [{ scheme: "tvdb:aired", season: episode.season, episode: episode.episode, source: "tvdb",
        ...(episode.absolute !== undefined ? { absolute: episode.absolute } : {}) },
      { scheme: "anidb", season: native.season, episode: native.episode,
        source: `${ANIME_MAPPING_URL}#anidb:${mapping.anidbId}` }] });
  }
  return { entries: [...entries.values()], warnings, unmappedEpisodeKeys };
}

type CatalogEpisode = Pick<AnimeTvdbEpisode, "key" | "title" | "airDate" | "runtimeMinutes"> & {
  numbering: readonly z.input<typeof tvNumberingSchema>[];
};

export function animeCoordinates(episodes: readonly CatalogEpisode[]) {
  const coordinates: AnimeTvdbEpisode[] = [];
  const warnings: AnimeWarning[] = [];
  const keys = new Set<string>();
  for (const episode of episodes) {
    if (keys.has(episode.key)) throw new Error("Duplicate source episode key");
    keys.add(episode.key);
    const maps = episode.numbering.filter(n => n.scheme === "tvdb:aired" &&
      integer(n.season) !== undefined && integer(n.episode, 1) !== undefined);
    const distinct = new Map(maps.map(n => [`${n.season}:${n.episode}`, n]));
    if (distinct.size !== 1) {
      warn(warnings, { code: "unmapped-episode", episodeKey: episode.key,
        message: "Missing or conflicting TVDB aired numbering; retain provider episode" });
      continue;
    }
    const map = [...distinct.values()][0]!;
    coordinates.push({ key: episode.key, title: episode.title, airDate: episode.airDate,
      runtimeMinutes: episode.runtimeMinutes, season: map.season!, episode: map.episode!, absolute: map.absolute });
  }
  return { coordinates, warnings };
}
