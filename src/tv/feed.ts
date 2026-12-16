import { admitItem } from "@podible/engine/rules";
import { allocateItems } from "@podible/engine/demand";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { JobRow } from "../app-types";
import type { BooksRepo } from "../repo";
import { releaseOfferFromResult, type ReleaseOffer } from "../media/release-offer";
import { refreshFeedOffers } from "../media/feed-offers";
import { assertWorkerActive, durableStep, type WorkerContext } from "../worker/context";
import { queueTvAcquisition } from "./acquisition-input";
import { eligibleFeedSeason, episodeBatches, plausibleEpisodes, tvSeasonPackHint } from "@podible/tv/episodes";
import type { TvEntry, TvEpisode } from "./types";
import type { TvFeedInventory } from "./repo";
import { createTvFeedMatcher, seriesIdentity } from "./feed-agent";
import { matchFeedItems, readFeed } from "../worker/feed-matching";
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

const matchesSchema = z.array(z.object({
  targetId: z.number().int().positive(),
  releaseIndexes: z.array(z.number().int().nonnegative()).min(1).max(100),
  reason: z.string().trim().min(1).max(2000),
}).strict()).max(1000);
const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const isAired = (episode: TvEpisode) => Boolean(episode.airDate &&
  Number.isFinite(Date.parse(episode.airDate)) && Date.parse(episode.airDate) <= Date.now());

function publicOffer(offer: ReleaseOffer): TvFeedOffer {
  const attributes = Array.isArray(offer.attributes.attr) ? offer.attributes.attr
    : offer.attributes.attr ? [offer.attributes.attr] : [];
  return { title: offer.title.slice(0, 512), provider: offer.provider.slice(0, 120),
    sizeBytes: offer.sizeBytes, seeders: offer.seeders,
    attributes: attributes.filter((a): a is Record<string, unknown> => Boolean(a && typeof a === "object"))
      .filter(a => ["tvdb", "tvdbid", "tmdb", "tmdbid", "anidb", "anidbid", "anilist", "anilistid", "year", "category"]
        .includes(String(a.name).toLowerCase()))
      .slice(0, 20).map(a => ({ name: String(a.name).slice(0, 80), value: String(a.value).slice(0, 120) })) };
}

type Scope = TvFeedTarget & {
  requests: { requestId: number; episodeIds: number[]; promotion?: TvSeasonPromotion }[];
  revision: string;
};
function acquisitionBatches(target: Scope) {
  const reserved: { job: number; items: number[] }[] = [];
  return target.requests.flatMap(request => {
    const { needed } = allocateItems(request.episodeIds,reserved);
    const requested = new Set(needed);
    const selected = target.episodes.filter(ep => requested.has(ep.id));
    if (!selected.length) return [];
    if (!request.promotion) reserved.push({ job: request.requestId, items: needed });
    return (request.promotion ? [selected] : episodeBatches(selected)).map(episodes =>
      ({ ...request, episodes, ids:episodes.map(ep => ep.id) }));
  });
}

function scope(ctx: TvFeedContext, item: TvFeedInventory, seasons: readonly number[]): Scope | null {
  const { target,demand,active,retention } = item;
  const packSeasons = item.optedIn ? seasons : [];
  const targetId = target.id;
  if (!demand.length) return null;
  if (retention?.desiredPresence === "evicted") return null;
  const missing = demand.map(request => ({
    requestId: request.requestId,
    episodeIds: request.episodeIds.filter(id => admitItem({ item: { media: "tv", id }, claims: [request], evicted: false }, {
      available: active.has(id), allowReplacement: () => false,
    })),
  }));
  if (!packSeasons.length && !missing.some(request => request.episodeIds.length)) return null;
  const catalog = ctx.repo.tv.entry(target.entry_id);
  if (!catalog) throw new Error("TV target catalog entry is missing");
  const catalogEpisodes = new Map(catalog.episodes.map(episode => [episode.id, episode]));
  const requests = missing.map(request => ({ requestId: request.requestId, episodes: request.episodeIds
    .map(id => catalogEpisodes.get(id)).filter((episode): episode is TvEpisode => Boolean(episode && isAired(episode))) }))
    .filter(request => request.episodes.length);
  if (!requests.length) {
    const ready = packSeasons.flatMap(season => {
      const selected = captureTvSeasonScope(ctx.repo, target, catalog, demand, active, season, retention);
      return selected ? [selected] : [];
    });
    if (!ready.length) return null;
    const episodes = ready.flatMap(season => season.episodes).sort((a, b) => a.id - b.id);
    const cohorts = ready.map(({ requestId, intent }) => ({ requestId, episodeIds: intent.episodeIds, promotion: intent }));
    return { targetId, entry: { ...ready[0]!.entry, episodes }, episodes, requests: cohorts,
      promotionSeasons: ready.map(({ intent }) => intent.season), revision: hash(cohorts) };
  }
  const episodes = [...new Map(requests.flatMap(r => r.episodes).map(ep => [ep.id, ep])).values()]
    .sort((a, b) => a.id - b.id);
  const requestIds = requests.map(r => ({ requestId: r.requestId, episodeIds: r.episodes.map(ep => ep.id).sort((a, b) => a - b) }));
  // Do not expose unrequested episode metadata or let aggregate numbering define work identity.
  const entry = { ...catalog, episodes };
  return { targetId, entry, episodes, requests: requestIds,
    revision: hash([target.policy_json, target.revision, retention?.revision ?? 0, requestIds, entry]) };
}
function validateMatches(raw: unknown, targets: TvFeedTarget[], releaseCount: number): TvFeedMatch[] {
  const allowed = new Set(targets.map(t => t.targetId));
  const matches = matchesSchema.parse(raw);
  for (const match of matches) if (!allowed.has(match.targetId) || match.releaseIndexes.some(i => i >= releaseCount))
    throw new Error("TV RSS matcher returned an unknown target or release");
  return matches.map(m => ({ ...m, releaseIndexes: [...new Set(m.releaseIndexes)] }));
}

/** Shared feed intake only. No per-title search, quality decision, or publication occurs here. */
export async function matchTvFeed(ctx: TvFeedContext, job: JobRow, injectedMatcher?: TvFeedMatcher): Promise<"done"> {
  const feed = readFeed(ctx, job, ["tv"], "TV");
  const { entries, shareIdentity } = feed;
  const offers = entries.map(e => ({ ...releaseOfferFromResult(e.result), inboxId: e.id }));
  const seasonHints = offers.map(offer => tvSeasonPackHint(offer.title));
  const packSeasons = [...new Set(seasonHints.filter(season => season !== null))].sort((a, b) => a - b);
  const currentScope = (targetId: number) => {
    const item = ctx.repo.tv.feedInventory(packSeasons.length > 0, targetId).get(targetId);
    return item && scope(ctx,item,packSeasons);
  };
  const projectedOffers = offers.map(publicOffer);
  const releaseRevision = hash([offers.map(o => [o.inboxId, o.key]), projectedOffers]);
  const seen = (index: number, target: Scope) => Boolean(
    ctx.repo.releaseInbox.considered(entries[index]!.id, "tv", target.targetId, target.revision) ||
    ctx.repo.releaseInbox.consideredForDispatch(entries[index]!.id, "tv", target.targetId, job.id));
  const candidateTargets = await durableStep(ctx, `tv-rss:targets:${releaseRevision}`, () => {
    return [...ctx.repo.tv.feedInventory(packSeasons.length > 0).values()].flatMap(item => {
      const current = scope(ctx,item,packSeasons);
      return current && entries.some((_, i) => !seen(i, current)) ? [current] : [];
    });
  });
  // Only a replay with a promotion snapshot needs this extra live read; ordinary feed matching never does.
  const allowedAtMatch = candidateTargets.some(target => target.promotionSeasons) ?
    tvSeasonPackPromotionTargets(ctx.repo) : new Set<number>();
  const targets = candidateTargets.filter(target => !target.promotionSeasons || allowedAtMatch.has(target.targetId));
  const matcher = injectedMatcher ?? ctx.tvFeedMatcher ?? createTvFeedMatcher(ctx.getSettings(), ctx.modelProvider);
  const joint = shareIdentity && (injectedMatcher ?? ctx.tvFeedMatcher ?? createTvFeedMatcher(ctx.getSettings(), ctx.modelProvider, "joint"));
  const projection = (batch: Scope[]) => ({
    targets: batch.map(({ targetId, entry, episodes, promotionSeasons }) =>
      ({ targetId, entry, episodes, ...(promotionSeasons ? { promotionSeasons } : {}) })),
    offers: structuredClone(projectedOffers),
  });
  return matchFeedItems<Scope, TvFeedMatch, Scope>(ctx, {
    ...feed, prefix: "tv-rss", kind: () => "tv", items: targets, adapter: seriesIdentity,
    step: `tv-rss:${joint ? "joint" : "match"}:${releaseRevision}:`,
    match: async batch => joint
      ? z.array(matchesSchema.element.extend({ reuseOnly: z.boolean().optional() })).max(1000).parse(await joint(projection(batch)))
      : validateMatches(await matcher(projection(batch)), batch, entries.length),
    current: item => currentScope(item.targetId),
    async refresh(original, current) {
      if (current.revision === original.revision) return;
      const name = `tv-rss:rematch:${releaseRevision}:${current.targetId}:${current.revision}`;
      const rows = await durableStep(ctx, name, () => matcher(projection([structuredClone(current)])));
      assertWorkerActive(ctx);
      return validateMatches(rows, [current], entries.length);
    },
    plan(current, indexes, reasons) {
      const { targetId } = current;
      const routes = indexes.filter(i => eligibleFeedSeason(current.promotionSeasons, seasonHints[i] ?? null))
        .map(index => ({ index, members: plausibleEpisodes(offers[index]!.title, current.episodes) }));
      const batches = acquisitionBatches(current).flatMap(batch => {
        const matching = routes.filter(({ index, members }) => batch.promotion
          ? seasonHints[index] === batch.promotion.season
          : !members || batch.ids.some(id => members.has(id))).map(route => route.index);
        if (!matching.length) return [];
        return [{
          indexes: matching,
          busy: !!(batch.promotion && ctx.repo.tv.openJobs(targetId).some(row => row.active)) ||
            ctx.repo.tv.allocate(targetId, batch.requestId, batch.ids).joined.length > 0,
          enqueue() {
            const feedOffers = refreshFeedOffers(ctx.repo, "tv", matching.map(i => offers[i]!));
            const sources = matching.map(i => ({ inboxId: entries[i]!.id, feedId: entries[i]!.feed_id,
              releaseKey: entries[i]!.release_key, contentKey: entries[i]!.content_key, firstSeenAt: entries[i]!.first_seen_at }));
            const queued = queueTvAcquisition(ctx.repo, batch.requestId, batch.promotion ? "upgrade" : "recovery", batch.ids);
            if (queued.shared || queued.acquisition.job_id === null) throw new Error("TV acquisition became active before RSS dispatch");
            const saved = ctx.repo.tv.acquisition(queued.acquisition.id)!.decision_json;
            ctx.repo.tv.decision(queued.acquisition.id, { ...(saved ? JSON.parse(saved) : {}), feedOffers,
              ...(batch.promotion ? { seasonPromotion: batch.promotion } : {}), feedEvidence: {
                source: "release-inbox", sourceJobId: job.id, targetId, targetRevision: current.revision,
                entryKey: current.entry.key, requestId: batch.requestId, requestedEpisodeIds: batch.ids,
                episodes: batch.episodes.map(ep => ({ id: ep.id, key: ep.key, numbering: ep.numbering })),
                releases: sources, reasons,
              } });
            return queued.acquisition.job_id;
          },
        }];
      });
      return {
        // All seasons share one revision. Only one promotion can replace it.
        batches: current.promotionSeasons ? batches.slice(0, 1) : batches,
        note: acquisitionJobIds => JSON.stringify({ entryKey: current.entry.key,
          requestIds: current.requests.map(r => r.requestId), acquisitionJobIds, reasons }),
      };
    },
  });
}
