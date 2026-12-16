import { publishWhenVerified, videoPublicationInventory } from "../worker/media-completion";
import { reconcileBatch, type PublicationBatch } from "@podible/engine/activation";
import { recordPublicationLatency, recordViewLatency, savedCompletionTime } from "../media/acquisition-latency";
import { durableStep } from "../worker/context";
import { publishTvVersion, TvDemandChanged, TvPromotionRejected, type TvPublicationGuard } from "./publication";
import { dispatchVideoCopies, runCopyDispatch, scheduleVideoCopies } from "../media/reuse-dispatch";
import { rememberSelectedCopies } from "../media/selected-copies";
import type { search } from "./acquisition-search";
import { completeTvSource, tvSourceFiles, tvSourceSchema } from "./source-reuse";
import type { TorrentRef } from "../media/torrent-client";
import { eligibleTvSeasonVersion, type TvSeasonSelection } from "./season-promotion";

import type { TvRun } from "./acquisition-input";

export function publication(run: TvRun, readRanking: ReturnType<typeof search>["readRanking"]) {
  const {
    ctx, services, acquisition, repo, target, intake, promotion, settings, roots,
    recordedVersion, active, emit, promotionSelection, stopPromotion, verifyRoster,
  } = run;
  const publish = async ({prefix,versionId,ref}: {prefix:string;versionId:number;ref:TorrentRef}) => {
    const completeAt = savedCompletionTime(repo.torrent(ref.clientId, ref.nativeId)?.observation_json);
    const version = repo.version(versionId)!;
    const facts = version.facts as { selectedOfferKey?: string; source?: { offerKey?: string } } | undefined;
    const wanted = () => {
      const batch = repo.batchDemand(acquisition);
      if (!batch) return undefined;
      return [...new Set(version.files.flatMap(file => file.episodeIds.every(id => batch.get(id)?.length) ? file.episodeIds : []))];
    };
    const selectedKey = facts?.selectedOfferKey ?? facts?.source?.offerKey;
    const key = (id: number) => `tv:${target.id}:${id}`;
    const members = new Map((intake.batchEpisodeIds ?? repo.requestedEpisodeIds(run.requestId)).map(id => [key(id),id]));
    const batch: PublicationBatch = {
      inventory: await videoPublicationInventory(ctx,repo,roots.contentRoot,versionId,{
        ref, offerKey:tvSourceSchema.parse(facts?.source).offerKey,
      }),
      scope: [...members.keys()],
      finish() { active(); repo.finishAcquisition(acquisition.id); },
      partial: promotion ? undefined : {
        joined: intake.batchEpisodeIds ? undefined : () => {
          // An unbounded reservation follows the request until settlement.
          for (const id of repo.requestedEpisodeIds(run.requestId)) members.set(key(id),id);
          return [...members.keys()];
        },
        missing() {
          const now = Date.now();
          return run.missing().filter(ep => ep.airDate && Date.parse(ep.airDate) <= now).map(ep => key(ep.id));
        },
        enqueue(ids) { run.recover(ids.map(id => members.get(id)!), intake.stalledPacks); },
      },
    };
    const scope = { media: "tv" as const, targetId: target.id };
    if (selectedKey && !promotion) await durableStep(ctx, `${prefix}:cross-seed-copies`, () => {
      active();
      dispatchVideoCopies(ctx.repo, scope, acquisition.id, selectedKey);
    });
    let dispatchId: string | undefined;
    const eventKey = prefix.startsWith("tv:attempt:") ? prefix.slice("tv:attempt:".length) : prefix;
    emit(`${eventKey}:publishing`, "publishing", "Publishing an isolated TV view and verifying each episode in Plex");
    const onReconcile = (ms: number) => recordViewLatency(ctx.repo, "tv", ms);
    let validatedSelection: TvSeasonSelection | undefined;
    const guard: TvPublicationGuard | undefined = promotion ? {
      expectedRevision: promotion.revision,
      validate() {
        const selection = promotionSelection(), version = repo.version(versionId);
        if (!selection || !version || version.acquisitionId !== acquisition.id ||
            !eligibleTvSeasonVersion(selection, version))
          throw new TvPromotionRejected("TV season opt-in, scope, selection, or quality changed; existing episodes retained");
        validatedSelection = selection;
      },
      async verifyRoster() {
        // The transaction still checks the persisted roster after this external proof.
        if (!validatedSelection || !await verifyRoster(validatedSelection)) return false;
        const source = tvSourceSchema.parse(facts?.source);
        const observation = await services.client.inspect(source.ref);
        if (observation.integrityError || !completeTvSource(source, observation))
          throw new TvPromotionRejected("TV season pack is no longer fully complete");
        try { await tvSourceFiles(source, services.client, settings.tv.managedRoot); }
        catch { throw new TvPromotionRejected("TV season pack files changed before promotion"); }
        return true;
      },
      onPromote() {
        if (!selectedKey) throw new Error("Missing TV promotion offer");
        // Older in-flight acquisitions already recorded their selection at search time.
        if (intake.promotionRankingId) {
          const { offer, review } = readRanking(selectedKey, intake.promotionRankingId);
          rememberSelectedCopies(ctx.repo, scope, acquisition.id, offer, review.matchingOffers);
        }
        dispatchId = scheduleVideoCopies(ctx.repo, scope, acquisition.id, selectedKey);
      },
    } : undefined;
    let skipped = false;
    let retained = false;
    const publishAttempt = async (scan?: boolean, pendingIsExpected = false, retry = true): Promise<boolean> => {
      try {
        return await publishTvVersion({ repo, roots, library: services.library, targetId: target.id, versionId,
          assertActive: active, scan, pendingIsExpected, onReconcile, guard, batch, wanted: promotion ? undefined : wanted });
      } catch (error) {
        if (error instanceof TvDemandChanged) {
          // Verification can race a withdrawal. Never promote a different set than Plex checked.
          skipped = ctx.repo.transaction(() => {
            active();
            const projection = wanted();
            if (!projection || projection.length) return false;
            reconcileBatch(batch, {withdrawn:true});
            return true;
          });
          if (skipped) return true;
          if (retry) return publishAttempt(true,pendingIsExpected,false);
        }
        if (!guard || !(error instanceof TvPromotionRejected)) throw error;
        stopPromotion(error.message);
        retained = true;
        return true;
      }
    };
    await publishWhenVerified(ctx, {
      inventory: batch.inventory,
      identity: { acquisitionId: acquisition.id, versionId, configuration: run.destination, items: run.snapshot.episodeIds,
        ...(promotion && { promotion:run.expected }) },
      section: settings.tv.plexSectionId, timing: services.timing, assertActive: active,
      isStaged: () => repo.publications().some(entry => entry.target_id === target.id && entry.version_id === versionId),
      failure: "Plex did not verify the TV episodes; existing episodes remain selected",
      async attempt(scan, pendingIsExpected) {
        if (repo.publications().some(item => item.target_id === target.id && item.version_id !== versionId)) return false;
        active();
        return publishAttempt(scan, pendingIsExpected);
      },
    });
    if (retained) return "done" as const;
    if (dispatchId) runCopyDispatch(ctx.repo, dispatchId);
    if (!skipped) recordPublicationLatency(ctx.repo, { media: "tv", acquisitionId: acquisition.id, queuedAt: acquisition.created_at,
      completeAt, publishingEvent: `tv-acquisition:${acquisition.id}:${eventKey}:publishing`,
      publicationEvent: `tv-published:${target.id}:${versionId}` });
    ctx.onAcquisitionChange?.();
    return "done" as const;
  };
  async function stagedVersion() {
    if (!recordedVersion) return;
    const recorded = repo.version(recordedVersion);
    const facts = recorded?.facts as { source?: unknown; attemptKey?: string } | undefined;
    if (recorded && facts?.attemptKey && /^tv:(?:attempt|reuse):\d+$/.test(facts.attemptKey) && tvSourceSchema.safeParse(facts.source).success) {
      const source = tvSourceSchema.parse(facts.source);
      active();
      // Old waits without a file seal still need the original transfer proof.
      // Season promotions always validate the entire pack in their guard.
      if (!promotion && !ctx.publicationWait?.sealed) {
        if (!completeTvSource(source, await services.client.inspect(source.ref))) throw new Error("Recorded TV source is no longer complete and owned");
        await tvSourceFiles(source, services.client, settings.tv.managedRoot);
      }
      await durableStep(ctx, `${facts.attemptKey}:version`, () => recorded.id);
      return {prefix:facts.attemptKey, versionId:recorded.id, ref:source.ref};
    }
    throw new Error("Cannot prove the recorded TV publication source");
  }
  return { publish, stagedVersion };
}
