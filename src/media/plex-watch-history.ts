import { plexBase, plexHistory, plexId as id } from "./plex-history";
import { createHash } from "node:crypto";
import { z } from "zod";

export type PlexWatchHistoryInput = {
  tmdbId: number; imdbId: string | null; plexUrl: string; plexToken: string; plexSectionId: string;
};
export type PlexWatchHistoryObservation = {
  state: "watched" | "unwatched" | "unknown";
  coverage: "global-all-users" | "owner-only" | "unknown";
  playCount: number | null; lastViewedAt: string | null; observedAt: string;
  activePlayback: "active" | "none" | "unknown";
};

const inputSchema = z.object({
  tmdbId: z.number().int().positive().safe(), imdbId: z.string().regex(/^tt\d+$/).nullable(),
  plexUrl: z.string().min(1), plexToken: z.string().trim().min(1), plexSectionId: id,
}).strict();
const guids = z.array(z.object({ id: z.string() })).default([]);
const movieSchema = z.object({
  ratingKey: id, librarySectionID: id, type: z.literal("movie"), guid: z.string().optional(), Guid: guids,
});
const sessionSchema = z.object({ type: z.string(), ratingKey: id.optional(), guid: z.string().optional(), Guid: guids });
const maxRows = 10_000;
const excludedElements = "Media,Role,Director,Writer,Genre,Country,Collection,Image,Rating,UltraBlurColors";
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const plexGuid = (value: string | undefined) => value?.match(/^plex:\/\/movie\/[a-z\d_-]+$/i)?.[0] ?? null;

function externalIds(item: { guid?: string; Guid: { id: string }[] }) {
  const tmdb = new Set<string>(), imdb = new Set<string>();
  for (const value of [item.guid, ...item.Guid.map((guid) => guid.id)]) {
    if (!value) continue;
    const match = /^(tmdb|themoviedb|imdb|com\.plexapp\.agents\.(?:imdb|themoviedb)):\/\/([^/?#]+)(?:[/?#].*)?$/.exec(value);
    if (!match) continue;
    if (match[1]!.endsWith("imdb") && /^tt\d+$/.test(match[2]!)) imdb.add(match[2]!);
    else if (/^[1-9]\d*$/.test(match[2]!)) tmdb.add(match[2]!);
  }
  return { tmdb, imdb };
}
function identity(item: { guid?: string; Guid: { id: string }[] }, input: PlexWatchHistoryInput) {
  const ids = externalIds(item);
  const matches = ids.tmdb.has(String(input.tmdbId)) || (input.imdbId !== null && ids.imdb.has(input.imdbId));
  const conflict = [...ids.tmdb].some((id) => id !== String(input.tmdbId)) ||
    (input.imdbId !== null && [...ids.imdb].some((id) => id !== input.imdbId));
  return { matches, conflict };
}

/** Server-only seam. No token, URL, account identity or upstream error is returned or logged. */
export function createPlexWatchHistoryReader(options: {
  fetcher?: typeof fetch; now?: () => number; timeoutMs?: number;
  /** Use zero for action-time evidence. Default read-model facts have a bounded TTL. */
  cacheTtlMs?: number;
} = {}) {
  const fetcher = options.fetcher ?? fetch, now = options.now ?? Date.now;
  const timeoutMs = Math.max(1, Math.min(20_000, options.timeoutMs ?? 20_000));
  const cacheTtlMs = Math.max(0, Math.min(60_000, options.cacheTtlMs ?? 60_000));
  const cache = new Map<string, { expiresAt: number; promise: Promise<unknown> }>();
  const cooldown = new Map<string, number>();
  const running = new Map<string, Promise<PlexWatchHistoryObservation>>();
  const unknown = (): PlexWatchHistoryObservation => ({ state: "unknown", coverage: "unknown",
    playCount: null, lastViewedAt: null, observedAt: new Date(now()).toISOString(), activePlayback: "unknown" });

  async function cached<T>(key: string, ttl: number, action: () => Promise<T>): Promise<T> {
    const existing = cache.get(key);
    if (existing && existing.expiresAt > now()) {
      cache.delete(key); cache.set(key, existing);
      return existing.promise as Promise<T>;
    }
    const entry = { expiresAt: Infinity, promise: Promise.resolve().then(action) as Promise<unknown> };
    cache.set(key, entry);
    while (cache.size > 128) cache.delete(cache.keys().next().value!);
    try { const result = await entry.promise as T; entry.expiresAt = now() + ttl; return result; }
    catch (error) { if (cache.get(key) === entry) cache.delete(key); throw error; }
  }

  async function observe(input: PlexWatchHistoryInput): Promise<PlexWatchHistoryObservation> {
    const parsed = inputSchema.parse(input);
    const base = plexBase(parsed.plexUrl);
    const context = digest([base.href, parsed.plexToken]), deadline = now() + timeoutMs;
    if ((cooldown.get(context) ?? 0) > now()) return unknown();
    const pause = (milliseconds: number) => {
      cooldown.set(context, now() + Math.max(1000, Math.min(60_000, milliseconds)));
      while (cooldown.size > 16) cooldown.delete(cooldown.keys().next().value!);
    };
    const plex = plexHistory(base, parsed.plexToken, {
      fetcher, now, product: "Podible retention audit",
      remaining: () => deadline - now(),
      maxRows, maxEvents: maxRows,
      unavailable(response) {
        const retry = response.headers.get("retry-after");
        const delay = retry && /^\d+$/.test(retry) ? Number(retry) * 1000 : retry ? Date.parse(retry) - now() : 0;
        pause(response.status === 429 ? Number.isFinite(delay) && delay > 0 ? delay : 30_000 : 2000);
      },
    });
    try {
      const global = await cached(context + ":authority", cacheTtlMs, plex.global);
      if (!global) return unknown();
      const catalog = await cached(context + ":catalog:" + parsed.plexSectionId, cacheTtlMs, async () => {
        await plex.section(parsed.plexSectionId, "movie");
        return plex.all("library/all", { type: "1", includeGuids: "1", excludeElements: excludedElements }, movieSchema, (item) => item.ratingKey);
      });
      const exact = catalog.filter((item) => identity(item, parsed).matches);
      const canonicalGuids = new Set(exact.map((item) => plexGuid(item.guid)).filter((guid) => guid !== null));
      const copies = catalog.filter((item) => identity(item, parsed).matches || (plexGuid(item.guid) !== null && canonicalGuids.has(plexGuid(item.guid)!)));
      if (!copies.length || copies.length > 20 || copies.some((item) => identity(item, parsed).conflict)) return unknown();
      const history = await cached(context + ":history:" + digest([parsed.tmdbId, parsed.imdbId, copies]), Math.min(cacheTtlMs, 30_000), async () => {
        const events = [];
        for (const copy of copies) events.push(...await plex.events(copy));
        return { count: events.length, last: events.length ? Math.max(...events.map(event => event.viewedAt)) * 1000 : null, observedAt: now() };
      });
      // Playback is deliberately fresh, never a cached 'none' that could authorize deleting a live stream.
      const sessions = await plex.sessions(sessionSchema);
      let activePlayback: PlexWatchHistoryObservation["activePlayback"] = "none";
      for (const session of sessions) {
        if (session.type !== "movie") continue;
        if (copies.some((copy) => copy.ratingKey === session.ratingKey) ||
            (plexGuid(session.guid) !== null && canonicalGuids.has(plexGuid(session.guid)!)) || identity(session, parsed).matches) {
          activePlayback = "active"; break;
        }
        if (!catalog.some((item) => item.ratingKey === session.ratingKey)) activePlayback = "unknown";
      }
      return { state: activePlayback !== "none" ? "unknown" : history.count ? "watched" : "unwatched",
        coverage: "global-all-users", playCount: history.count, lastViewedAt: history.last === null ? null : new Date(history.last).toISOString(),
        observedAt: new Date(history.observedAt).toISOString(), activePlayback };
    } catch { pause(Math.max(2000, (cooldown.get(context) ?? 0) - now())); return unknown(); }
  }
  return async (input: PlexWatchHistoryInput): Promise<PlexWatchHistoryObservation> => {
    const key = digest(input);
    const existing = running.get(key);
    if (existing) return { ...await existing };
    if (running.size >= 8) return unknown();
    const result = observe(input).catch(() => unknown());
    running.set(key, result);
    try { return { ...await result }; } finally { if (running.get(key) === result) running.delete(key); }
  };
}

/** GET-only retained PMS history, not cloud history or a claim that every user has watched. */
export const readPlexWatchHistory = createPlexWatchHistoryReader();
