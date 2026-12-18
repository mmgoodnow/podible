import { RejectedRelease, type Alternatives } from "@podible/engine/acquisition";
import type { Discovery } from "@podible/engine/choices";
import { z } from "zod";
import { assertDownloadObservation, DOWNLOAD_STALL_MS } from "../media/download-lifecycle";
import { durableStep } from "../worker/context";
import { reviewedSelection } from "../worker/video-selection";
import { capacityStop } from "../media/download-capacity";
import { releaseOfferSchema, type ReleaseOffer } from "../media/release-offer";
import { isExecutionInterruption } from "../runtime/execution-control";
import { completeTvSource, reusableTvSources, tvSourceSchema, type TvSource } from "./source-reuse";
import { TorrentNotFoundError, type TorrentSnapshot } from "../media/torrent-client";

import type { TvRun } from "./acquisition-input";

export type Attempt = {source:TvSource | null; skipFileIndexes:number[]; attempt:number; prefix:string};

export function search(run: TvRun) {
  const {
    ctx, services, acquisition, repo, target, entry, intake, promotion, settings,
    active, emit, promotionScope, stopPromotion, sharedSearch, snapshot, episodes,
    packProbes, policy, history,
  } = run;
  const choices = reviewedSelection(ctx.repo,history,{media:"tv",targetId:target.id},acquisition.id,
    [ctx.repo.jobExecutionGeneration(run.job.id),run.expected,snapshot.episodeIds,policy,promotion?.fingerprint,intake.feedOffers?.map(o => o.key)],
    z.object({ reason: z.string(), matchingOffers: releaseOfferSchema.array().optional() }));
  const splitStalledBatch = async () => {
    const handedOff = await durableStep(ctx, "tv:split-stalled-pack", () => ctx.repo.transaction(() => {
      active();
      const prior = repo.acquisition(acquisition.id);
      // The app transaction may have committed before the workflow saved its step.
      if (prior?.finished_at) return Boolean(JSON.parse(prior.decision_json ?? "{}").splitStalledPack);
      const missing = new Set(run.missing().map(ep => ep.id));
      const split = history.splitAfterStall(promotion ? "fixed" : intake.stalledPacks ? "already-split" : "splittable",
        snapshot.episodeIds, missing);
      if (!split) return false;
      repo.decision(acquisition.id, { ...intake, splitStalledPack: true });
      repo.finishAcquisition(acquisition.id);
      for (const group of split.groups) run.recover(group,split.stalled);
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
  const discovery: Discovery<Attempt> = {
    retained: snapshot.reuseSources.map(({source,skipFileIndexes},attempt) =>
      ({source,skipFileIndexes,attempt,prefix:`tv:reuse:${attempt}`})),
    attempt: attempt => ({source:null,skipFileIndexes:[],attempt,prefix:`tv:attempt:${attempt}`}),
    end: packProbes.length || undefined,
  };
  const triedSources=new Set(snapshot.reuseSources.map(item=>`${item.source.ref.clientId}:${item.source.ref.nativeId}`));
  let reuseSequence=snapshot.reuseSources.length;

  const exhausted = async () => {
    if (promotion) return stopPromotion("No complete non-regressing TV season pack found in this feed batch");
    if (await splitStalledBatch()) return "done" as const;
    emit("blocked", "blocked", history.capacityBlocked ? capacityStop : "TV acquisition alternatives exhausted; current episodes and completed torrent data retained");
    repo.finishAcquisition(acquisition.id); return "done" as const;
  };

  async function reviewPromotion(eligible: ReleaseOffer[]) {
    const offer = eligible[0] ?? null;
    const pick = { offer, reason: "Checking season pack from the release inbox" };
    if (!offer || eligible.length < 2) return pick;

    // Feed order owns the attempt. Review only this batch, without title search
    // or permission to promote a copy or ranked alternative into the attempt.
    try {
      const review = await services.decider(entry, "feed-only").select({ entry, episodes, policy, offers: eligible, allowDecisions: false,
        excludedHashes: history.excludedTransfers, maximumReleaseBytes: settings.tv.maximumReleaseBytes ?? undefined });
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

  const options = ({attempt,prefix}:Attempt, replacing=false, wanted=episodes):Parameters<typeof choices.choose>[0] => {
    const probe = packProbes[attempt];
    const searchEpisodes = probe ? [probe] : episodes;
    return {
      ctx, prefix, position:attempt, active, maximumBytes:settings.tv.maximumReleaseBytes,
      input:intake.feedOffers?.length ? {kind:promotion ? "feed-only" : "feed",offers:intake.feedOffers} : {kind:"search"},
      starting:() => emit(`${attempt}:searching`, "searching", `Searching releases for ${entry.title}`),
      search:wave => sharedSearch(wave ? `${attempt}:retry:${wave-1}` : `${attempt}:initial`, replacing || attempt > 0, searchEpisodes),
      async review(offers,{allowDecisions,limited,discovered}) {
        if (promotion) {
          const result = await reviewPromotion(offers);
          return {...result,review:{reason:result.reason}};
        }
        const result = await services.decider(entry,limited ? "feed-only" : undefined).select({
          entry,episodes:wanted,policy,offers,allowDecisions,discovered,excludedOfferKeys:history.excludedOfferKeys,
          excludedHashes:history.excludedTransfers,maximumReleaseBytes:settings.tv.maximumReleaseBytes ?? undefined,
        });
        return {...result,review:{reason:result.reason}};
      },
      // Keep cross-seed evidence private until the whole pack is promoted.
      deferCopies:promotion ? (review,matchingOffers) => ({...review,matchingOffers}) : undefined,
      record({offer,review},rankingId) {
        if (promotion && rankingId) intake.promotionRankingId = rankingId;
        repo.decision(acquisition.id,{...intake,selection:{
          title:offer?.title ?? null,provider:offer?.provider ?? null,reason:review.reason,
        },attempt});
      },
    };
  };
  const select = async (plan: Attempt, alternatives: Alternatives<Attempt>) => {
    const { source: reusable, attempt, prefix } = plan;
    if (promotion && !promotionScope()) return stopPromotion("TV season pack is no longer opted in or in scope; existing episodes retained");
    if (reusable) {
      if (history.excludes(reusable.offerKey,reusable.ref.nativeId)) return "retry" as const;
      return { kind: "reuse" as const, plan, reusable };
    }
    const choice = await choices.choose(options(plan));
    if (choice === "retry" || choice instanceof RejectedRelease) return choice;
    const {offer,review:selection} = choice;
    if (!offer) {
      if (promotion) return stopPromotion("No complete non-regressing TV season pack found in this feed batch");
      const followSource = (source: TvSource, skipFileIndexes: number[] = []) => {
        triedSources.add(`${source.ref.clientId}:${source.ref.nativeId}`);
        const next = reuseSequence++;
        return { source, skipFileIndexes, attempt: next, prefix: `tv:reuse:${next}` };
      };
      active();
      const retained = await reusableTvSources(ctx.repo, target.id, acquisition.id, snapshot.episodeIds);
      const available = retained.sources.filter(({source}) =>
        !triedSources.has(`${source.ref.clientId}:${source.ref.nativeId}`) && !history.excludes(source.offerKey,source.ref.nativeId));
      if (available.length) {
        alternatives.insertRetained(...available.map(item => followSource(item.source, item.skipFileIndexes)));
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
              history.excludes(source.offerKey,source.ref.nativeId)) continue;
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
      if (attempt === 0 && intake.searchGroup && !intake.feedOffers?.length) return "retry" as const;
      if (attempt + 1 < packProbes.length) return "retry" as const;
      if (await splitStalledBatch()) return "done" as const;
      repo.decision(acquisition.id, { ...intake, selection: { title: null, reason: selection.reason },
        blockedCode: history.capacityBlocked ? "stopped" : "no-match" });
      emit("blocked", "blocked", history.capacityBlocked ? capacityStop : selection.reason); repo.finishAcquisition(acquisition.id); return "done" as const;
    }
    return { kind:"new" as const,plan,offer,reason:selection.reason,restored:choice.restored };
  };

  const canReplace = (plan:Attempt,hash:string) => plan.attempt+1 < (discovery.end ?? Infinity) &&
    choices.canReplace(options(plan,true),hash,() => true,episodes.length < 2 ? undefined : async (eligible,proposed) => {
      // Normal TV selection may fulfill just part of a request. Don't drop a
      // live pack unless we have an alternative for each outstanding episode.
      let full = !!proposed;
      const missing = run.missing();
      if (!missing.length) return false;
      for (const episode of missing) {
        const review = options(plan,true,[episode]).review;
        const rules = {allowDecisions:false,limited:false,repair:null};
        if (proposed && (await review([proposed],rules)).offer?.key === proposed.key) continue;
        full = false;
        if (intake.stalledPacks) return false;
        const batch = await sharedSearch("stall",true,[episode]);
        const offers = batch.offers.filter(eligible);
        if (!offers.length) return false;
        const pick = await review(offers,rules);
        if (!offers.some(offer => offer.key === pick.offer?.key)) return false;
      }
      return full ? "full" : "split";
    });
  return { discovery, select, exhausted, coverPack, canWaitForPack, stallDeadlineMs, livePacks, readRanking: choices.readRanking, canReplace };
}
