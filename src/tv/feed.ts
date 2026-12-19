import { feedBatches } from "@podible/engine/feed";
import { episodeBatches } from "@podible/tv/episodes";
import { feedRouting, isAired, jointMatches, wantedMatches } from "@podible/tv/feed";
import { createHash } from "node:crypto";
import type { JobRow } from "../app-types";
import type { ReleaseOffer } from "../media/release-offer";
import type { WorkerContext } from "../worker/context";
import { queueTvAcquisition } from "./acquisition-input";
import type { TvEntry, TvEpisode } from "./types";
import type { TvFeedInventory } from "./repo";
import { createTvFeedMatcher, seriesIdentity } from "./feed-agent";
import { matchFeedItems, readVideoFeed } from "../worker/feed-matching";
import { captureTvSeasonScope, type TvSeasonPromotion } from "./season-promotion";
import { tvSeasonPackPromotionTargets } from "./season-promotion-pilot";

export type TvFeedOffer = Pick<ReleaseOffer, "title" | "provider" | "sizeBytes" | "seeders"> & {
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
export type TvFeedContext = WorkerContext & { tvFeedMatcher?: TvFeedMatcher };

const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
type Scope = TvFeedTarget & {
  requests: { requestId: number; episodeIds: number[]; promotion?: TvSeasonPromotion }[];
  revision: string;
};
type Batch = Scope["requests"][number] & { ids: number[]; episodes: TvEpisode[] };
const exclusive = (scope: Scope) => !!scope.promotionSeasons;

/** Shared feed intake only. No per-title search, quality decision, or publication occurs here. */
export async function matchTvFeed(ctx: TvFeedContext, job: JobRow, injectedMatcher?: TvFeedMatcher): Promise<"done"> {
  const feed = readVideoFeed(ctx, job, "tv");
  const { entries, shareIdentity, offers } = feed;
  const { packSeasons, projectedOffers, coverage } = feedRouting(offers);
  const releaseRevision = hash([offers.map(o => [o.inboxId, o.key]), projectedOffers]);
  const matcher = injectedMatcher ?? ctx.tvFeedMatcher ?? createTvFeedMatcher(ctx.getSettings(), ctx.modelProvider);
  const joint = shareIdentity && (injectedMatcher ?? ctx.tvFeedMatcher ?? createTvFeedMatcher(ctx.getSettings(), ctx.modelProvider, "joint"));
  return matchFeedItems<TvFeedInventory, TvFeedTarget, TvFeedMatch, Scope, Batch>(ctx, {
    ...feed, kind: () => "tv", adapter: seriesIdentity,
    inventory: ctx.repo.tv.feedInventory(packSeasons.length > 0).values(),
    lookup: ({ targetId }) => ctx.repo.tv.feedInventory(packSeasons.length > 0, targetId).get(targetId),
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
      const catalog = ctx.repo.tv.entry(target.entry_id);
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
      if (!replacement.size || !tvSeasonPackPromotionTargets(ctx.repo).has(targetId)) return null;
      const ready = packSeasons.flatMap(season => {
        const scope = captureTvSeasonScope(ctx.repo, target, catalog, demand, active, season, retention);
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
      !!(batch.promotion && ctx.repo.tv.openJobs(targetId).some(row => row.active)) ||
      ctx.repo.tv.allocate(targetId, batch.requestId, batch.ids).joined.length > 0,
    store: ctx.repo.tv,
    upgrade: batch => !!batch.promotion,
    queue: (batch, reason) => queueTvAcquisition(ctx.repo, batch.requestId, reason, batch.ids),
    evidence: (batch, current, indexes, reasons) => ({
      ...(batch.promotion ? { seasonPromotion: batch.promotion } : {}),
      feedEvidence: {
        source: "release-inbox", sourceJobId: job.id, targetId: current.targetId, targetRevision: current.revision,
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
