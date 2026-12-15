import { type Alternatives } from "@podible/engine/acquisition";
import { discover, searchPositions } from "@podible/engine/choices";
import { z } from "zod";
import { matchesTorrent, DOWNLOAD_STALL_MS } from "../media/download-lifecycle";
import { waitForTorrentCompletion } from "../worker/media-completion";
import path from "node:path";
import { durableStep } from "../worker/context";
import { providerStep, waitForIndexers } from "../worker/provider-step";
import { reviewedSelection } from "../worker/video-selection";
import { type TvDecider } from "./agents";
import { refreshFeedOffers } from "../media/feed-offers";
import { completeTvSource, reusableTvSources, tvSourceSchema, type TvSource } from "./source-reuse";
import type { TorrentSnapshot } from "../media/torrent-client";
import { readCanonicalDownload, sealCanonicalDownload } from "../media/canonical-download";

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
    roots, active, emit, promotionScope, stopPromotion, sharedSearch, snapshot, episodes,
    packProbes, policy, excluded, retry, excludedHashes, history, stalledPacks,
  } = run;
  const choices = reviewedSelection(ctx.repo,history,{media:"tv",targetId:target.id},acquisition.id,
    [ctx.repo.jobExecutionGeneration(run.job.id),run.expected,snapshot.episodeIds,policy,promotion?.fingerprint,intake.feedOffers?.map(o => o.key)],
    z.object({reason:z.string()}));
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
      return matchesTorrent(seen, pack.ref, pack.location) &&
        seen.sizeBytes === pack.manifest.size && !seen.integrityError ? seen : null;
    } catch { return null; }
  };
  const canWaitForPack = (seen: TorrentSnapshot) =>
    (seen.state === "downloading" || seen.state === "checking") && !seen.seedOnly && seen.errorKind !== "storage";
  const stallDeadlineMs = services.timing?.stallMs ?? DOWNLOAD_STALL_MS;
  const waitForPack = async (name: string, source: TvSource, observation: TorrentSnapshot, coverage: number[], reason: string) => {
    if (completeTvSource(source, observation)) return true;
    if (!ctx.execution && !(ctx.transferWait && name.endsWith(":shared-pack"))) return false;
    await durableStep(ctx, `${name}:wait-state`, () => {
      active();
      repo.decision(acquisition.id, { ...intake, selection: { title: source.title, reason },
        waitingForSources: true, waitingPack: { title: source.title, episodeCount: coverage.length } });
    });
    const result = await waitForTorrentCompletion(ctx, name, {
      ref: source.ref, location: source.location, initial: observation,
      stallMs: stallDeadlineMs, pollMs: services.timing?.pollMs,
      observe: () => observePack(source), isComplete: seen => completeTvSource(source, seen),
    });
    return result.complete;
  };
  const attempts = [
    ...(snapshot.sourceReuse ? snapshot.reuseSources ?? [] : []).map(({ source, skipFileIndexes }, attempt) => ({ source: source as TvSource | null, skipFileIndexes, attempt, prefix: `tv:reuse:${attempt}` })),
    ...searchPositions.map((attempt: number) => ({ source: null as TvSource | null, skipFileIndexes: [] as number[], attempt, prefix: `tv:attempt:${attempt}` })),
  ];
  const triedSources=new Set((snapshot.reuseSources??[]).map(item=>`${item.source.ref.clientId}:${item.source.ref.nativeId}`));
  let reuseSequence=(snapshot.reuseSources??[]).length;

  const exhausted = async () => {
    if (promotion) return stopPromotion("No complete non-regressing TV season pack found in this feed batch");
    if (await splitStalledBatch()) return "done" as const;
    emit("blocked", "blocked", retry.capacityProblem ?? "TV acquisition alternatives exhausted; current episodes and completed torrent data retained");
    repo.finishAcquisition(acquisition.id); return "done" as const;
  };

  type Attempt = (typeof attempts)[number];
  const select = async (plan: Attempt, alternatives: Alternatives<Attempt>) => {
    const { source: reusable, attempt, prefix } = plan;
    if (promotion && !promotionScope()) return stopPromotion("TV season pack is no longer opted in or in scope; existing episodes retained");
    if (reusable) {
      if (history.find(reusable.offerKey,reusable.ref.nativeId)) return "retry" as const;
      return { kind: "reuse" as const, plan, reusable };
    }
    const probe = packProbes[attempt];
    if (packProbes.length && !probe) return exhausted();
    const saved = choices.restoreChoice(attempt);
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
            ? { offer: offers.find(offer => !excluded.has(offer.key) && (offer.sizeBytes ?? 0) <= (settings.tv.maximumReleaseBytes ?? Infinity)) ?? null,
              reason: "Checking season pack from the release inbox" }
            : await services.decider(entry).select({ entry, episodes, policy, excludedOfferKeys: [...excluded],
              excludedHashes: [...excludedHashes],
              maximumReleaseBytes: settings.tv.maximumReleaseBytes ?? undefined, offers,
              allowDecisions: attempt === 0 && wave === 0 && !intake.feedOffers?.length && !search.deferred?.length && !search.warnings.length });
          if (result.offer && excluded.has(result.offer.key)) throw new Error("TV selector repeated a retained failed release");
          ctx.repo.transaction(() => {
            active();
            if (result.offer) {
              const copies = promotion ? [] : (result.matchingOffers ?? []).filter(copy =>
                !excluded.has(copy.key) && !history.find(copy.key,copy.infoHash) && !ctx.repo.releaseHealth.isOfferBlocked(copy) &&
                (copy.sizeBytes === null || copy.sizeBytes <= (settings.tv.maximumReleaseBytes ?? Infinity)));
              choices.save(attempt,result.offer,result,copies);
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
      // Preserve the handoff sequence for runs already checkpointed on the old loop.
      let handoff = false;
      for (let wave = 0; wave < 20_000; wave++) {
        const retained = await durableStep(ctx, `${prefix}:sibling-sources:${wave}`, async () => {
          active();
          const found = await reusableTvSources(ctx.repo, target.id, acquisition.id, snapshot.episodeIds);
          return { sources: found.sources.filter(item => !triedSources.has(`${item.source.ref.clientId}:${item.source.ref.nativeId}`)
            && (!retry.scopedRecovery || !excludedHashes.has(item.source.ref.nativeId))), pending: false };
        });
        if (retained.sources.length) {
          alternatives.insert(...retained.sources.map(item => followSource(item.source, item.skipFileIndexes)));
          handoff = true;
          break;
        }
        if (!retained.pending || !ctx.execution) break;
        await ctx.execution.sleep(`${prefix}:sibling-wait:${wave}`, services.timing?.pollMs ?? 5000);
      }
      if (handoff) return "retry" as const;
      const pack = await durableStep(ctx, `${prefix}:pack-candidate-v2`, async () => {
        active();
        const candidates = repo.siblingPackEvidence(target.id, acquisition.id);
        const statuses = ctx.repo.getJobStatuses(candidates.flatMap(row => JSON.parse(row.job_ids_json) as number[]));
        const viable: { id: number; source: TvSource; observation: TorrentSnapshot }[] = [];
        for (const row of candidates) {
          if (!(JSON.parse(row.job_ids_json) as number[]).some(id => ["queued", "running"].includes(statuses.get(id) ?? ""))) continue;
          const parsed = tvSourceSchema.safeParse(JSON.parse(row.source_json));
          if (!parsed.success) continue;
          const source = parsed.data;
          if (ctx.repo.releaseHealth.isOfferBlocked({ key: source.offerKey, infoHash: source.ref.nativeId }) ||
              source.ref.clientId !== services.client.id || triedSources.has(`${source.ref.clientId}:${source.ref.nativeId}`) ||
              (retry.scopedRecovery && excludedHashes.has(source.ref.nativeId))) continue;
          const seen = await observePack(source);
          if (seen && (completeTvSource(source, seen) || canWaitForPack(seen))) viable.push({ id: row.torrent_id, source, observation: seen });
        }
        return viable;
      });
      for (const { id, source, observation } of pack) {
        if (ctx.repo.releaseHealth.isOfferBlocked({ key: source.offerKey, infoHash: source.ref.nativeId })) continue;
        const coverage = await coverPack(`${prefix}:pack-coverage:${id}`, source);
        if (coverage.length !== episodes.length) continue;
        if (!await waitForPack(`${prefix}:sibling-pack:${id}`, source, observation, coverage, selection.reason)) continue;
        await durableStep(ctx, `${prefix}:pack-seal:${id}`, async () => {
          const directory = path.join(settings.tv.managedRoot, "downloads", source.location.relativePath);
          const reservation = await readCanonicalDownload(roots.contentRoot, directory);
          if (reservation && !reservation.sealed)
            await sealCanonicalDownload(roots.contentRoot, directory, services.client, source.ref, active);
        });
        alternatives.insert(followSource(source));
        handoff = true;
        break;
      }
      await durableStep(ctx, `${prefix}:pack-wait-clear`, () => {
        active(); repo.decision(acquisition.id, { ...intake, selection: { title: null, reason: selection.reason } });
      });
      if (handoff) return "retry" as const;
      // Give a parked pre-change run a fresh attempt without rewriting its cached selections.
      if (!retry.scopedRecovery) {
        const rejected = await durableStep(ctx, `${prefix}:scoped-recovery-fence`, () => {
          active(); return repo.episodeRejections(target.id, snapshot.episodeIds)
            .filter(row => !snapshot.lossRecoveryHashes?.includes(row.native_id));
        });
        excluded.clear();
        excludedHashes.clear();
        for (const row of rejected) { excluded.add(row.offer_key); excludedHashes.add(row.native_id); }
        for (const stalled of intake.stalledPacks ?? []) { excluded.add(stalled.key); excludedHashes.add(stalled.hash); }
        for (const failure of history.entries) run.reject(failure.key,failure.hash);
        retry.scopedRecovery = true;
        alternatives.replace({ source: null, skipFileIndexes: [], attempt: 3, prefix: "tv:attempt:3" });
        return "retry" as const;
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

  return { attempts, select, exhausted, coverPack, observePack, canWaitForPack, waitForPack, stallDeadlineMs };
}
