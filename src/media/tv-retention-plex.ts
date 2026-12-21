import { plexBase, plexHistory, plexId as id } from "./plex-history";
import { z } from "zod";
import { TV_RETENTION_MAX_EPISODES, type TvRetentionAudit } from "./tv-retention-types";

export type TvRetentionWatchInput = {
  tvdbId: number; episodes: { id: number; key: string; providerId: string }[];
  plexUrl: string; plexToken: string; plexSectionId: string;
};
export type TvRetentionWatch = TvRetentionAudit["watch"];
export const unknownTvRetentionWatch = (input: Pick<TvRetentionWatchInput, "episodes">): TvRetentionWatch => ({
  state: "unknown", coverage: "unknown", activePlayback: "unknown",
  episodes: input.episodes.map((episode) => ({ episodeId: episode.id, episodeKey: episode.key, state: "unknown", playCount: null, lastViewedAt: null })),
});
const guids = z.array(z.object({ id: z.string() })).max(20).default([]);
const showSchema = z.object({ ratingKey: id, librarySectionID: id, type: z.literal("show"), guid: z.string().optional(), Guid: guids });
const episodeSchema = z.object({ ratingKey: id, librarySectionID: id, grandparentRatingKey: id, type: z.literal("episode"), Guid: guids });
const sessionSchema = z.object({ type: z.string(), ratingKey: id.optional(), grandparentRatingKey: id.optional(), Guid: guids });
const external = (item: { Guid: { id: string }[] }) => [...new Set(item.Guid.map((guid) => /^tvdb:\/\/([1-9]\d*)$/.exec(guid.id)?.[1]).filter((id): id is string => !!id))];

/** GET-only, fresh global history/playback. Never treats aired ordinals or owner counters as episode identity/history. */
export function createTvRetentionPlexReader(options: {
  fetcher?: (input: Parameters<typeof fetch>[0], init?: RequestInit) => Promise<Response>;
  timeoutMs?: number; now?: () => number;
} = {}) {
  const fetcher = options.fetcher ?? fetch, now = options.now ?? Date.now;
  return async (input: TvRetentionWatchInput): Promise<TvRetentionWatch> => {
    const unknown = () => unknownTvRetentionWatch(input);
    const deadline = performance.now() + Math.max(1, Math.min(20_000, options.timeoutMs ?? 20_000));
    try {
      if (!input.episodes.length || input.episodes.length > TV_RETENTION_MAX_EPISODES ||
          new Set(input.episodes.map((episode) => episode.providerId)).size !== input.episodes.length ||
          input.episodes.some((episode) => !/^[1-9]\d*$/.test(episode.providerId)) ||
          !Number.isSafeInteger(input.tvdbId) || input.tvdbId < 1 || !input.plexToken.trim() || !/^[1-9]\d*$/.test(input.plexSectionId)) return unknown();
      const plex = plexHistory(plexBase(input.plexUrl), input.plexToken, {
        fetcher, now, product: "Podible whole-season retention audit",
        remaining: () => deadline - performance.now(),
        requests: 160, bytes: 8 * 1024 ** 2, maxRows: 2000, maxEvents: 5000,
      });
      if (!await plex.global()) return unknown();
      await plex.section(input.plexSectionId, "show");
      const catalog = await plex.all("library/all", { type: "2", includeGuids: "1" }, showSchema, (show) => show.ratingKey);
      const exact = catalog.filter((show) => external(show).includes(String(input.tvdbId)));
      const canonical = new Set(exact.map((show) => show.guid).filter((guid) => guid?.startsWith("plex://show/")));
      const copies = catalog.filter((show) => external(show).includes(String(input.tvdbId)) || (show.guid && canonical.has(show.guid)));
      if (!copies.length || copies.length > 10 || copies.some((show) => external(show).some((id) => id !== String(input.tvdbId)))) return unknown();
      const members = new Map(input.episodes.map((episode) => [episode.providerId, episode]));
      const history = new Map<number, { count: number; last: number | null }>();
      const leaves = new Map<string, string>();
      for (const copy of copies) {
        const episodes = await plex.all(`library/metadata/${copy.ratingKey}/allLeaves`, { includeGuids: "1" }, episodeSchema, (episode) => episode.ratingKey);
        for (const episode of episodes) {
          if (episode.grandparentRatingKey !== copy.ratingKey || episode.librarySectionID !== copy.librarySectionID) return unknown();
          const keys = external(episode), member = keys.length === 1 ? members.get(keys[0]!) : undefined;
          if (keys.some((key) => members.has(key)) && keys.length !== 1) return unknown();
          if (keys.length === 1) leaves.set(episode.ratingKey, keys[0]!);
          if (!member) continue;
          const events = await plex.events(episode);
          const result = history.get(member.id) ?? { count: 0, last: null };
          for (const event of events) {
            result.count++; result.last = Math.max(result.last ?? 0, event.viewedAt * 1000);
          }
          history.set(member.id, result);
        }
      }
      if (input.episodes.some((episode) => !history.has(episode.id))) return unknown();
      // This is always fetched after history, never cached, including on repeated audits.
      const sessions = await plex.sessions(sessionSchema);
      let activePlayback: TvRetentionWatch["activePlayback"] = "none";
      for (const session of sessions) {
        if (session.type !== "episode") continue;
        const keys = external(session);
        if (keys.some((key) => members.has(key)) || (session.ratingKey && members.has(leaves.get(session.ratingKey) ?? ""))) { activePlayback = "active"; break; }
        if (!session.ratingKey || !leaves.has(session.ratingKey)) activePlayback = "unknown";
      }
      const observations = input.episodes.map((episode) => {
        const item = history.get(episode.id)!;
        return { episodeId: episode.id, episodeKey: episode.key, state: item.count ? "watched" as const : "unwatched" as const,
          playCount: item.count, lastViewedAt: item.last === null ? null : new Date(item.last).toISOString() };
      });
      return { state: activePlayback !== "none" ? "unknown" : observations.every((episode) => episode.state === "watched") ? "watched" : "unwatched",
        coverage: "global-all-users", activePlayback, episodes: observations };
    } catch { return unknown(); }
  };
}
