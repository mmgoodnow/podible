import { admitItem } from "@podible/engine/rules";
import { allocateItems, type RequestClaim } from "@podible/engine/demand";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { JobRow } from "../app-types";
import type { BooksRepo } from "../repo";
import { releaseOfferFromResult, type ReleaseOffer } from "../media/release-offer";
import { refreshFeedOffers } from "../media/feed-offers";
import { assertWorkerActive, durableStep, type WorkerContext } from "../worker/context";
import { queueTvAcquisition, tvAcquisitionBatch } from "./acquisition";
import type { TvEntry, TvEpisode, TvTarget } from "./types";
import { createTvFeedMatcher, seriesIdentity } from "./feed-agent";
import { feedBatch } from "../media/feed-identity";
import { matchFeedItems } from "../worker/feed-matching";
import { captureTvSeasonScope, eligibleFeedSeason, tvSeasonPackHint, type TvFeedDemand, type TvSeasonPromotion } from "./season-promotion";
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
function acquisitionBatches(target: Scope, shared: boolean) {
  const reserved: { job: number; items: number[] }[] = [];
  return target.requests.flatMap(request => {
    const { needed } = allocateItems(request.episodeIds,reserved);
    const requested = new Set(needed);
    const selected = target.episodes.filter(ep => requested.has(ep.id));
    const episodes = request.promotion ? selected : tvAcquisitionBatch(selected);
    const ids = episodes.map(ep => ep.id);
    if (shared && ids.length && !request.promotion) reserved.push({ job: request.requestId, items: ids });
    return episodes.length ? [{ ...request, episodes, ids }] : [];
  });
}

type FeedClaim = TvFeedDemand[number] & RequestClaim;
function scope(ctx: TvFeedContext, target: TvTarget, demand: FeedClaim[], packSeasons: readonly number[]): Scope | null {
  const targetId = target.id;
  if (!demand.length) return null;
  const retention = ctx.repo.retention.get({ namespace: "tv-target", id: String(targetId) });
  if (retention?.desiredPresence === "evicted") return null;
  const active = new Map(ctx.repo.tv.activeEpisodes(targetId).map(row => [row.episode_id, row]));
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
  const { releaseIds, shareIdentity } = feedBatch.parse(JSON.parse(job.payload_json ?? "{}"));
  const entries = ctx.repo.releaseInbox.entries(releaseIds);
  const wanted = new Set(releaseIds);
  if (entries.length !== wanted.size || entries.some(e => !wanted.has(e.id))) throw new Error("TV RSS inbox entries are missing");
  if (entries.some(e => e.result.mediaType !== "tv")) throw new Error("Not a TV feed batch");
  const offers = entries.map(e => ({ ...releaseOfferFromResult(e.result), inboxId: e.id }));
  const seasonHints = offers.map(offer => tvSeasonPackHint(offer.title));
  const packSeasons = [...new Set(seasonHints.filter(season => season !== null))].sort((a, b) => a - b);
  const currentScope = (targetId: number) => {
    const item = ctx.repo.tv.feedInventory(packSeasons.length > 0, targetId).get(targetId);
    return item && scope(ctx, item.target, item.demand, item.optedIn ? packSeasons : []);
  };
  const projectedOffers = offers.map(publicOffer);
  const releaseRevision = hash([offers.map(o => [o.inboxId, o.key]), projectedOffers]);
  const seen = (index: number, target: Scope) => Boolean(
    ctx.repo.releaseInbox.considered(entries[index]!.id, "tv", target.targetId, target.revision) ||
    ctx.repo.releaseInbox.consideredForDispatch(entries[index]!.id, "tv", target.targetId, job.id));
  const candidateTargets = await durableStep(ctx, `tv-rss:targets:${releaseRevision}`, () => {
    return [...ctx.repo.tv.feedInventory(packSeasons.length > 0).values()].flatMap(item => {
      const current = scope(ctx, item.target, item.demand, item.optedIn ? packSeasons : []);
      return current && entries.some((_, i) => !seen(i, current)) ? [current] : [];
    });
  });
  // Only a replay with a promotion snapshot needs this extra live read; ordinary feed matching never does.
  const allowedAtMatch = candidateTargets.some(target => target.promotionSeasons) ?
    tvSeasonPackPromotionTargets(ctx.repo) : new Set<number>();
  const targets = candidateTargets.filter(target => !target.promotionSeasons || allowedAtMatch.has(target.targetId));
  if (!targets.length && !shareIdentity) return "done";
  const matcher = injectedMatcher ?? ctx.tvFeedMatcher ?? createTvFeedMatcher(ctx.getSettings(), ctx.modelProvider);
  const runMatcher = async (batch: Scope[], name: string) => {
    const matches = await durableStep(ctx, name, () => matcher({
      targets: structuredClone(batch.map(({ targetId, entry, episodes, promotionSeasons }) =>
        ({ targetId, entry, episodes, ...(promotionSeasons ? { promotionSeasons } : {}) }))),
      offers: structuredClone(projectedOffers),
    }));
    assertWorkerActive(ctx);
    return validateMatches(matches, batch, entries.length);
  };
  // Complete and validate all semantic calls before dispatching anything; provider failure is not no-match.
  const matches: TvFeedMatch[] = [];
  if (shareIdentity) {
    const joint = injectedMatcher ?? ctx.tvFeedMatcher ?? createTvFeedMatcher(ctx.getSettings(), ctx.modelProvider, "joint");
    const routes = await matchFeedItems(ctx, {
      jobId: job.id, shareIdentity, step: `tv-rss:joint:${releaseRevision}:`, entries, items: targets,
      adapter: seriesIdentity,
      match: async batch => {
        const rows = await joint({
          targets: structuredClone(batch.map(({ targetId, entry, episodes, promotionSeasons }) =>
            ({ targetId, entry, episodes, ...(promotionSeasons ? { promotionSeasons } : {}) }))),
          offers: structuredClone(projectedOffers),
        });
        return z.array(matchesSchema.element.extend({ reuseOnly: z.boolean().optional() })).max(1000).parse(rows);
      },
    });
    matches.push(...routes.filter(row => !row.reuseOnly));
  } else {
    for (let start = 0; start < targets.length; start += 100)
      matches.push(...await runMatcher(targets.slice(start, start + 100), `tv-rss:match:${releaseRevision}:${start}`));
  }
  let pending = targets.map(t => t.targetId);
  for (let wave = 0; pending.length; wave++) {
    const busy: number[] = [];
    for (const targetId of pending) {
      assertWorkerActive(ctx);
      const current = currentScope(targetId);
      if (!current) continue;
      const original = targets.find(t => t.targetId === targetId)!;
      const matching = current.revision === original.revision
        ? matches.filter(m => m.targetId === targetId)
        : await runMatcher([current], `tv-rss:rematch:${releaseRevision}:${targetId}:${current.revision}`);
      const indexes = [...new Set(matching.flatMap(m => m.releaseIndexes))];
      const unseen = indexes.filter(i => !seen(i, current) &&
        eligibleFeedSeason(current.promotionSeasons, seasonHints[i] ?? null));
      if (!unseen.length) continue;
      const batches = acquisitionBatches(current,ctx.repo.tv.sharesBatches());
      const active = ctx.repo.tv.acquisitions(targetId).filter(a => !a.finished_at);
      const statuses = ctx.repo.getJobStatuses(active.flatMap(a => a.job_id === null ? [] : [a.job_id]));
      const unfinished = active.some(a => {
        if (a.job_id !== null && !["queued", "running"].includes(statuses.get(a.job_id) ?? "")) return false;
        if (current.promotionSeasons) return true;
        return batches.some(batch => {
          const reserved = ctx.repo.tv.reservation(a,batch.requestId);
          return reserved && (!reserved.items || batch.ids.some(id => reserved.items!.includes(id)));
        });
      });
      if (unfinished) { busy.push(targetId); continue; }
      await durableStep(ctx, `tv-rss:dispatch:${releaseRevision}:${targetId}:${current.revision}`, () => ctx.repo.transaction(() => {
        assertWorkerActive(ctx);
        const latest = currentScope(targetId);
        if (!latest) return;
        if (latest.revision !== current.revision) throw new Error("TV target changed while dispatching RSS candidates");
        if (latest.promotionSeasons && ctx.repo.tv.acquisitions(targetId).some(a => !a.finished_at &&
            (a.job_id === null || ["queued", "running"].includes(ctx.repo.getJob(a.job_id)?.status ?? ""))))
          throw new Error("TV acquisition became active before season pack dispatch");
        const stillUnseen = unseen.filter(i => !seen(i, latest));
        if (!stillUnseen.length) return;
        const reasons = matching.map(m => m.reason);
        const queuedJobs: number[] = [];
        const jobsByOffer = new Map<number, number>();
        for (const batch of batches) {
          const matchingOffers = stillUnseen.filter(index => !batch.promotion || seasonHints[index] === batch.promotion.season);
          if (!matchingOffers.length) continue;
          const feedOffers = refreshFeedOffers(ctx.repo, "tv", matchingOffers.map(i => offers[i]!));
          const sources = matchingOffers.map(i => ({ inboxId: entries[i]!.id, feedId: entries[i]!.feed_id,
            releaseKey: entries[i]!.release_key, contentKey: entries[i]!.content_key, firstSeenAt: entries[i]!.first_seen_at }));
          const queued = queueTvAcquisition(ctx.repo, batch.requestId, batch.promotion ? "upgrade" : "recovery", batch.ids);
          if (queued.shared || queued.acquisition.job_id === null) throw new Error("TV acquisition became active before RSS dispatch");
          const savedDecision = ctx.repo.tv.acquisition(queued.acquisition.id)!.decision_json;
          ctx.repo.tv.decision(queued.acquisition.id, { ...(savedDecision ? JSON.parse(savedDecision) : {}), feedOffers,
            ...(batch.promotion ? { seasonPromotion: batch.promotion } : {}), feedEvidence: {
            source: "release-inbox", sourceJobId: job.id, targetId, targetRevision: latest.revision,
            entryKey: latest.entry.key, requestId: batch.requestId, requestedEpisodeIds: batch.ids,
            episodes: batch.episodes.map(ep =>
              ({ id: ep.id, key: ep.key, numbering: ep.numbering })), releases: sources, reasons,
          } });
          queuedJobs.push(queued.acquisition.job_id);
          for (const index of matchingOffers) if (!jobsByOffer.has(index)) jobsByOffer.set(index, queued.acquisition.job_id);
          // The target revision is shared across seasons. Admit at most one promotion at a time.
          if (batch.promotion) break;
        }
        const note = JSON.stringify({ entryKey: latest.entry.key, requestIds: latest.requests.map(r => r.requestId),
          acquisitionJobIds: queuedJobs, reasons }).slice(0, 4000);
        for (const [index, jobId] of jobsByOffer)
          ctx.repo.releaseInbox.consider(entries[index]!.id, "tv", targetId, latest.revision, jobId, note, job.id);
      }));
    }
    if (!busy.length) break;
    ctx.deferProvider?.(60_000);
    if (!ctx.execution) throw new Error("Waiting for an active TV acquisition requires durable execution");
    await ctx.execution.sleep(`tv-rss:wait-for-targets:${releaseRevision}:${wave}`, 60_000);
    pending = busy;
  }
  return "done";
}
