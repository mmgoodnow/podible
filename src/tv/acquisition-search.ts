import { type Alternatives } from "@podible/engine/acquisition";
import { discover, searchPositions } from "@podible/engine/choices";
import { z } from "zod";
import { assertDownloadObservation, DOWNLOAD_STALL_MS } from "../media/download-lifecycle";
import { durableStep } from "../worker/context";
import { providerStep, waitForIndexers } from "../worker/provider-step";
import { reviewedSelection } from "../worker/video-selection";
import type { TvDecider } from "./agents";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import { isExecutionInterruption } from "../runtime/execution-control";
import { refreshFeedOffers } from "../media/feed-offers";
import { completeTvSource, reusableTvSources, tvSourceSchema, type TvSource } from "./source-reuse";
import { TorrentNotFoundError, type TorrentSnapshot } from "../media/torrent-client";

import type { TvRun } from "./acquisition-input";

export function splitMissingEpisodes(scoped: readonly number[], missing: ReadonlySet<number>) {
  const ids = scoped.filter(id => missing.has(id));
  if (ids.length < 2) return [];
  const midpoint = Math.ceil(ids.length / 2);
  return [ids.slice(0, midpoint), ids.slice(midpoint)];
}

export function search(run: TvRun) {
  const {
    ctx, services, acquisition, repo, target, entry, intake, promotion, settings,
    active, emit, promotionScope, stopPromotion, sharedSearch, snapshot, episodes,
    packProbes, policy, excluded, retry, excludedHashes, history, stalledPacks,
  } = run;
  const choices = reviewedSelection(ctx.repo,history,{media:"tv",targetId:target.id},acquisition.id,
    [ctx.repo.jobExecutionGeneration(run.job.id),run.expected,snapshot.episodeIds,policy,promotion?.fingerprint,intake.feedOffers?.map(o => o.key)],
    z.object({ reason: z.string(), matchingOffers: releaseOfferSchema.array().optional() }));
  const splitStalledBatch = async () => {
    if (promotion || !stalledPacks.length || intake.stalledPacks || retry.capacityProblem || episodes.length < 2) return false;
    const handedOff = await durableStep(ctx, "tv:split-stalled-pack", () => ctx.repo.transaction(() => {
      active();
      const prior = repo.acquisition(acquisition.id);
      // The app transaction may have committed before the workflow saved its step.
      if (prior?.finished_at) return Boolean(JSON.parse(prior.decision_json ?? "{}").splitStalledPack);
      const missing = new Set(run.missing().map(ep => ep.id));
      const groups = splitMissingEpisodes(episodes.map(ep => ep.id), missing);
      if (!groups.length) return false;
      repo.decision(acquisition.id, { ...intake, splitStalledPack: true });
      repo.finishAcquisition(acquisition.id);
      for (const group of groups) run.recover(group,stalledPacks);
      repo.event(target.id, acquisition.id, `tv-acquisition:${acquisition.id}:pack-fallback`, "replacing",
        "Pack downloads stalled; searching for the remaining episodes in smaller groups");
      return true;
    }));
    if (handedOff) ctx.onAcquisitionChange?.();
    return handedOff;
  };
  const coverPack = async (name: string, pack: TvSource) => durableStep(ctx, name, async () => {
    active();
    try {
      const match = services.decider(entry).matchPack;
      if (!match) return [];
      const ids = await match({ entry, episodes, title: pack.title, files: pack.manifest.files });
      return [...new Set(ids)].filter(id => snapshot.episodeIds.includes(id));
    } catch {
      return [];
    }
  });
  const observePack = async (pack: TvSource) => {
    active();
    try {
      const seen = await services.client.inspect(pack.ref);
      assertDownloadObservation(seen, pack.ref, pack.location);
      return seen.sizeBytes === pack.manifest.size && !seen.integrityError ? seen : null;
    } catch (error) {
      if (error instanceof TorrentNotFoundError) return null;
      throw error;
    }
  };
  const livePacks = () => {
    const rows = repo.siblingPackEvidence(target.id, acquisition.id).map(row =>
      ({ id:row.torrent_id, evidence:row.source_json, jobs:JSON.parse(row.job_ids_json) as number[] }));
    const statuses = ctx.repo.getJobStatuses(rows.flatMap(row => row.jobs));
    return rows.map(row => ({...row,jobs:row.jobs.filter(id => ["queued","running"].includes(statuses.get(id) ?? ""))}))
      .filter(row => row.jobs.length);
  };
  // A paused add may still be waiting for its writer to start it.
  const canWaitForPack = (seen: TorrentSnapshot) =>
    !seen.complete && seen.state !== "seeding" && !seen.seedOnly && !seen.integrityError && seen.errorKind !== "storage";
  const stallDeadlineMs = services.timing?.stallMs ?? DOWNLOAD_STALL_MS;
  const attempts = [
    ...snapshot.reuseSources.map(({ source, skipFileIndexes }, attempt) => ({ source: source as TvSource | null, skipFileIndexes, attempt, prefix: `tv:reuse:${attempt}` })),
    ...searchPositions.map((attempt: number) => ({ source: null as TvSource | null, skipFileIndexes: [] as number[], attempt, prefix: `tv:attempt:${attempt}` })),
  ];
  const triedSources=new Set(snapshot.reuseSources.map(item=>`${item.source.ref.clientId}:${item.source.ref.nativeId}`));
  let reuseSequence=snapshot.reuseSources.length;

  const exhausted = async () => {
    if (promotion) return stopPromotion("No complete non-regressing TV season pack found in this feed batch");
    if (await splitStalledBatch()) return "done" as const;
    emit("blocked", "blocked", retry.capacityProblem ?? "TV acquisition alternatives exhausted; current episodes and completed torrent data retained");
    repo.finishAcquisition(acquisition.id); return "done" as const;
  };

  type Attempt = (typeof attempts)[number];
  async function reviewPromotion(offers: ReleaseOffer[]) {
    const eligible = offers.filter(offer => !excluded.has(offer.key) &&
      !(offer.infoHash && excludedHashes.has(offer.infoHash.toLowerCase())) &&
      (offer.sizeBytes ?? 0) <= (settings.tv.maximumReleaseBytes ?? Infinity));
    const offer = eligible[0] ?? null;
    const pick = { offer, reason: "Checking season pack from the release inbox" };
    if (!offer || eligible.length < 2) return pick;

    // Feed order owns the attempt. Review only this batch, without title search
    // or permission to promote a copy or ranked alternative into the attempt.
    try {
      const review = await services.decider(entry, "feed-only").select({ entry, episodes, policy, offers: eligible, allowDecisions: false,
        excludedHashes: [...excludedHashes], maximumReleaseBytes: settings.tv.maximumReleaseBytes ?? undefined });
      if (!review.offer || !review.matchingOffers?.length) return pick;
      const group = new Set([review.offer, ...review.matchingOffers].map(candidate => candidate.key));
      if (!group.has(offer.key)) return pick;
      return { ...pick, matchingOffers: eligible.filter(candidate => candidate.key !== offer.key && group.has(candidate.key)) };
    } catch (error) {
      if (isExecutionInterruption(error)) throw error;
      // Optional copy evidence cannot block independent pack verification.
      return pick;
    }
  }

  const select = async (plan: Attempt, alternatives: Alternatives<Attempt>) => {
    const { source: reusable, attempt, prefix } = plan;
    if (promotion && !promotionScope()) return stopPromotion("TV season pack is no longer opted in or in scope; existing episodes retained");
    if (reusable) {
      if (history.find(reusable.offerKey,reusable.ref.nativeId)) return "retry" as const;
      return { kind: "reuse" as const, plan, reusable };
    }
    const probe = packProbes[attempt];
    if (packProbes.length && !probe) return exhausted();
    const saved = choices.restoreChoice(attempt, offer => !promotion && !excluded.has(offer.key) &&
      !(offer.infoHash && excludedHashes.has(offer.infoHash.toLowerCase())) &&
      (offer.sizeBytes === null || offer.sizeBytes <= (settings.tv.maximumReleaseBytes ?? Infinity)));
    if (saved === "skip" || (saved && (excluded.has(saved.offer.key) ||
        (saved.offer.infoHash && excludedHashes.has(saved.offer.infoHash.toLowerCase()))))) return "retry" as const;
    if (saved) return {kind:"new" as const,plan,offer:saved.offer,reason:saved.review.reason,restored:true};
    const searchEpisodes = probe ? [probe] : episodes;
    emit(`${attempt}:searching`, "searching", `Searching releases for ${entry.title}`);
    const selection = await discover({
      search: wave => wave
        ? providerStep(ctx, `${prefix}:search-wave:${wave-1}`, () => sharedSearch(`${attempt}:retry:${wave-1}`, attempt > 0, searchEpisodes))
        : providerStep(ctx, `${prefix}:search`, () => promotion || (attempt === 0 && intake.feedOffers?.length)
          ? Promise.resolve({ offers: refreshFeedOffers(ctx.repo, "tv", intake.feedOffers!), warnings: [] })
          : sharedSearch(`${attempt}:initial`, attempt > 0, searchEpisodes)),
      async review(search, wave) {
        const selection = await durableStep(ctx, `${prefix}:select:${wave}`, async () => {
          const offers = search.offers.filter(offer => !history.find(offer.key,offer.infoHash) && !ctx.repo.releaseHealth.isOfferBlocked(offer));
          const result: Awaited<ReturnType<TvDecider["select"]>> = promotion
            ? await reviewPromotion(offers)
            : await services.decider(entry).select({ entry, episodes, policy, excludedOfferKeys: [...excluded],
              excludedHashes: [...excludedHashes],
              maximumReleaseBytes: settings.tv.maximumReleaseBytes ?? undefined, offers,
              allowDecisions: attempt === 0 && wave === 0 && !intake.feedOffers?.length && !search.deferred?.length && !search.warnings.length });
          if (result.offer && excluded.has(result.offer.key)) throw new Error("TV selector repeated a retained failed release");
          ctx.repo.transaction(() => {
            active();
            if (result.offer) {
              const copies = (result.matchingOffers ?? []).filter(copy =>
                !excluded.has(copy.key) && !history.find(copy.key,copy.infoHash) && !ctx.repo.releaseHealth.isOfferBlocked(copy) &&
                (copy.sizeBytes === null || copy.sizeBytes <= (settings.tv.maximumReleaseBytes ?? Infinity)));
              if (promotion) {
                // Keep matches private to the ranking until the whole pack is promoted.
                intake.promotionRankingId = choices.save(attempt, result.offer,
                  { reason: result.reason, matchingOffers: copies }, "defer");
              } else choices.save(attempt, result.offer, { reason: result.reason }, copies, result.alternatives);
            }
            repo.decision(acquisition.id, { ...intake, selection: { title: result.offer?.title ?? null, provider: result.offer?.provider ?? null, reason: result.reason }, attempt });
          });
          return result;
        });
        return {result:selection, picked:!!selection.offer, deferred:selection.deferred};
      },
      wait: (deferred, wave) => waitForIndexers(ctx, `${prefix}:indexer-wait:${wave}`, deferred, wave),
    });
    if (!selection.offer) {
      if (promotion) return stopPromotion("No complete non-regressing TV season pack found in this feed batch");
      const followSource = (source: TvSource, skipFileIndexes: number[] = []) => {
        triedSources.add(`${source.ref.clientId}:${source.ref.nativeId}`);
        const next = reuseSequence++;
        return { source, skipFileIndexes, attempt: next, prefix: `tv:reuse:${next}` };
      };
      active();
      const retained = await reusableTvSources(ctx.repo, target.id, acquisition.id, snapshot.episodeIds);
      const available = retained.sources.filter(({source}) =>
        !triedSources.has(`${source.ref.clientId}:${source.ref.nativeId}`) && !excludedHashes.has(source.ref.nativeId));
      if (available.length) {
        alternatives.insert(...available.map(item => followSource(item.source, item.skipFileIndexes)));
        return "retry" as const;
      }
      const pack = await durableStep(ctx, `${prefix}:pack-candidate-v2`, async () => {
        active();
        const viable = [];
        for (const row of livePacks()) {
          const parsed = tvSourceSchema.safeParse(JSON.parse(row.evidence));
          if (!parsed.success) continue;
          const source = parsed.data;
          if (ctx.repo.releaseHealth.isOfferBlocked({ key: source.offerKey, infoHash: source.ref.nativeId }) ||
              source.ref.clientId !== services.client.id || triedSources.has(`${source.ref.clientId}:${source.ref.nativeId}`) ||
              excludedHashes.has(source.ref.nativeId)) continue;
          const seen = await observePack(source);
          if (seen && !seen.seedOnly && (completeTvSource(source, seen) || canWaitForPack(seen)))
            viable.push({ ...row, source });
        }
        return viable;
      });
      for (const { id, source, evidence, jobs } of pack) {
        if (ctx.repo.releaseHealth.isOfferBlocked({ key: source.offerKey, infoHash: source.ref.nativeId })) continue;
        const coverage = await coverPack(`${prefix}:pack-coverage:${id}`, source);
        if (coverage.length !== episodes.length) continue;
        // A live sibling is an attachment to this attempt, not a wait
        // inside discovery. Save its identity before yielding the worker.
        return { kind:"sibling" as const, plan, source, downloadId:id, evidence, jobs, reason:selection.reason };
      }
      // A scoped search can find results buried under a shared show-wide lookup.
      if (attempt === 0 && (intake.searchGroup || intake.feedOffers?.length)) return "retry" as const;
      if (attempt + 1 < packProbes.length) return "retry" as const;
      if (await splitStalledBatch()) return "done" as const;
      repo.decision(acquisition.id, { ...intake, selection: { title: null, reason: selection.reason },
        blockedCode: retry.capacityProblem ? "stopped" : "no-match" });
      emit("blocked", "blocked", retry.capacityProblem ?? selection.reason); repo.finishAcquisition(acquisition.id); return "done" as const;
    }
    const offer = selection.offer;
    return { kind: "new" as const, plan, offer, reason: selection.reason };
  };

  return { attempts, select, exhausted, coverPack, canWaitForPack, stallDeadlineMs, livePacks, readRanking: choices.readRanking };
}
