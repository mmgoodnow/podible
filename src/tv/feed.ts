import { feedBatches } from "@podible/engine/feed";
import { episodeBatches } from "@podible/tv/episodes";
import { feedRouting, isAired, jointMatches, wantedMatches } from "@podible/tv/feed";
import { createHash } from "node:crypto";
import type { IdentityAdapter } from "../media/feed-identity";
import type { RequestClaim } from "@podible/engine/demand";
import type { TvActiveEpisode, TvEntry, TvEpisode, TvTarget } from "./types";
import type { FeedOffer, MatchVideoFeed, VideoFeed } from "../media/feed-routing";
import type { TvSeasonPromotion } from "./season-promotion";

export type TvFeedOffer = Pick<FeedOffer, "title" | "provider" | "sizeBytes" | "seeders"> & {
  attributes: { name: string; value: string }[];
};
export interface TvFeedTarget {
  targetId: number;
  entry: TvEntry;
  episodes: TvEpisode[];
  promotionSeasons?: number[];
}
export interface TvFeedMatch {
  targetId: number;
  releaseIndexes: number[];
  reuseOnly?: boolean;
  reason: string;
}
/** Broad semantic routing, not quality selection or authority to assert episode coverage.
 * Implementations must keep plausible packs, aliases, and native-anime/provider-numbering matches.
 * All text is untrusted evidence. No external search or human confirmation belongs in this step.
 */
export type TvFeedMatcher = (input: {
  targets: TvFeedTarget[];
  offers: TvFeedOffer[];
}) => Promise<TvFeedMatch[]>;

// Series identity survives changes to requested episodes. It is never a claim of coverage.
export const seriesIdentity: IdentityAdapter<TvFeedTarget, TvFeedMatch> = {
  reference: row => ({ media: "tv", id: row.targetId }),
  fields: ({ entry: e }) => ["series-v1", e.key, e.title, e.year, e.aliases, e.refs, e.relations, e.tvdbId, e.tmdbId],
  restore: ({ targetId }, releaseIndexes) => ({ targetId, releaseIndexes, reason: "Same TV work in this feed batch" }),
};

type TvFeedInventory = {
  target: TvTarget;
  optedIn: boolean;
  demand: (RequestClaim & { episodeIds: number[] })[];
  active: Map<number, TvActiveEpisode>;
  retention: { desiredPresence: "present" | "evicted"; revision: number } | null;
};
type SeriesInventory = {
  feedInventory(packs: boolean, targetId?: number): Map<number, TvFeedInventory>;
  entry(id: number): TvEntry | null;
  promotionEnabled(targetId: number): boolean;
  season(target: TvTarget, entry: TvEntry, demand: TvFeedInventory["demand"], active: TvFeedInventory["active"],
    season: number, retention: TvFeedInventory["retention"]): {
      requestId: number; episodes: TvEpisode[]; intent: TvSeasonPromotion;
    } | null;
  active(targetId: number): boolean;
  joined(targetId: number, requestId: number, ids: number[]): boolean;
};

const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
type Scope = TvFeedTarget & {
  requests: { requestId: number; episodeIds: number[]; promotion?: TvSeasonPromotion }[];
  revision: string;
};
export type TvFeedBatch = Scope["requests"][number] & { ids: number[]; episodes: TvEpisode[] };
const exclusive = (scope: Scope) => !!scope.promotionSeasons;

/** Shared feed intake only. No per-title search, quality decision, or publication occurs here. */
export function routeTvFeed(series: SeriesInventory, feed:VideoFeed,
  matcher:TvFeedMatcher, joint:TvFeedMatcher|undefined, matchFeedItems:MatchVideoFeed<TvFeedBatch>) {
  const { entries, offers } = feed;
  const { packSeasons, projectedOffers, coverage } = feedRouting(offers);
  const releaseRevision = hash([offers.map(o => [o.inboxId, o.key]), projectedOffers]);
  return matchFeedItems<TvFeedInventory, TvFeedTarget, TvFeedMatch, Scope>({
    adapter: seriesIdentity,
    inventory: series.feedInventory(packSeasons.length > 0).values(),
    lookup: ({ targetId }) => series.feedInventory(packSeasons.length > 0, targetId).get(targetId),
    *demand({ demand, active, retention, optedIn }) {
      const evicted = retention?.desiredPresence === "evicted";
      const replacementEligible = optedIn && packSeasons.length > 0;
      for (const request of demand) for (const id of request.episodeIds) {
        yield { demand: { item: { media: "tv", id }, claims: [request], evicted },
          available: active.has(id), replacementEligible };
      }
    },
    evaluateAdmitted({ target, retention, active, demand }, { initial, replacement }) {
      const targetId = target.id;
      const catalog = series.entry(target.entry_id);
      if (!catalog) throw new Error("TV target catalog entry is missing");
      const now = Date.now();
      // Never expose metadata for unrequested or future episodes to the matcher.
      const episodes = catalog.episodes.filter(ep => initial.has(ep.id) && isAired(ep, now)).sort((a, b) => a.id - b.id);
      if (episodes.length) {
        const aired = new Set(episodes.map(ep => ep.id));
        const requests = demand.map(({ requestId, episodeIds }) =>
          ({ requestId, episodeIds: episodeIds.filter(id => aired.has(id)).sort((a, b) => a - b) }))
          .filter(request => request.episodeIds.length);
        const entry = { ...catalog, episodes };
        return { targetId, entry, episodes, requests,
          revision: hash([target.policy_json, target.revision, retention?.revision ?? 0, requests, entry]) };
      }
      if (!replacement.size || !series.promotionEnabled(targetId)) return null;
      const ready = packSeasons.flatMap(season => {
        const scope = series.season(target, catalog, demand, active, season, retention);
        return scope && scope.intent.episodeIds.every(id => replacement.has(id)) ? [scope] : [];
      });
      if (!ready.length) return null;
      const roster = ready.flatMap(scope => scope.episodes).sort((a, b) => a.id - b.id);
      const requests = ready.map(({ requestId, intent }) => ({ requestId, episodeIds: intent.episodeIds, promotion: intent }));
      return { targetId, entry: { ...catalog, episodes: roster }, episodes: roster, requests,
        promotionSeasons: ready.map(({ intent }) => intent.season), revision: hash(requests) };
    },
    project: ({ targetId, entry, episodes, promotionSeasons }) =>
      ({ targetId, entry, episodes, ...(promotionSeasons ? { promotionSeasons } : {}) }),
    decisionScope: `tv-rss:${joint ? "joint" : "match"}:${releaseRevision}:`,
    async match(targets, shared) {
      const input = { targets, offers: structuredClone(projectedOffers) };
      return shared && joint
        ? jointMatches.parse(await joint(input))
        : wantedMatches.parse(await matcher(input));
    },
    batches: scope => feedBatches(scope.requests.map(owner => ({ owner, ids: owner.episodeIds })),
      scope.episodes, exclusive(scope), episodeBatches).map(({ owner, items, ids }) => ({ ...owner, episodes: items, ids })),
    exclusive, coverage,
    busy: (batch, { targetId }) =>
      !!(batch.promotion && series.active(targetId)) ||
      series.joined(targetId, batch.requestId, batch.ids),
    upgrade: batch => !!batch.promotion,
    evidence: (batch, current, indexes, reasons) => ({
      ...(batch.promotion ? { seasonPromotion: batch.promotion } : {}),
      feedEvidence: {
        source: "release-inbox", sourceJobId: feed.jobId, targetId: current.targetId, targetRevision: current.revision,
        entryKey: current.entry.key, requestId: batch.requestId, requestedEpisodeIds: batch.ids,
        episodes: batch.episodes.map(ep => ({ id: ep.id, key: ep.key, numbering: ep.numbering })),
        releases: indexes.map(i => ({ inboxId: entries[i]!.id, feedId: entries[i]!.feed_id,
          releaseKey: entries[i]!.release_key, contentKey: entries[i]!.content_key, firstSeenAt: entries[i]!.first_seen_at })),
        reasons,
      },
    }),
    note: (current, acquisitionJobIds, reasons) => JSON.stringify({ entryKey: current.entry.key,
      requestIds: current.requests.map(r => r.requestId), acquisitionJobIds, reasons }),
  });
}
