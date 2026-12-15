import { publishWhenVerified } from "../worker/media-completion";
import { recordPublicationLatency, recordViewLatency, savedCompletionTime } from "../media/acquisition-latency";
import { durableStep } from "../worker/context";
import { publishTvVersion, TvDemandChanged, TvPromotionRejected, type TvPublicationGuard } from "./publication";
import { dispatchVideoCopies } from "../media/reuse-dispatch";
import { completeTvSource, tvSourceFiles, tvSourceSchema } from "./source-reuse";
import type { TorrentRef } from "../media/torrent-client";
import { eligibleTvSeasonVersion, type TvSeasonSelection } from "./season-promotion";

import type { TvRun } from "./acquisition-input";

export function publication(run: TvRun) {
  const {
    ctx, services, acquisition, repo, target, intake, promotion, settings, roots,
    resumed, active, emit, promotionScope, promotionSelection, stopPromotion, verifyRoster,
    snapshot,
  } = run;
  const publish = async (prefix: string, versionId: number, ref: TorrentRef) => {
    const completeAt = savedCompletionTime(repo.torrent(ref.clientId, ref.nativeId)?.observation_json);
    const version = repo.version(versionId)!;
    const facts = version.facts as { selectedOfferKey?: string; source?: { offerKey?: string } } | undefined;
    const wanted = () => {
      const batch = repo.batchDemand(acquisition);
      if (!batch) return undefined;
      return [...new Set(version.files.flatMap(file => file.episodeIds.every(id => batch.get(id)?.length) ? file.episodeIds : []))];
    };
    const selectedKey = facts?.selectedOfferKey ?? facts?.source?.offerKey;
    if (selectedKey && !promotion) await durableStep(ctx, `${prefix}:cross-seed-copies`, () => {
      active();
      dispatchVideoCopies(ctx.repo, { media: "tv", targetId: target.id }, acquisition.id, selectedKey);
    });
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
    } : undefined;
    let skipped = false;
    const publishAttempt = async (scan?: boolean, pendingIsExpected = false, retry = true): Promise<boolean> => {
      try {
        return await publishTvVersion({ repo, roots, library: services.library, targetId: target.id, versionId,
          assertActive: active, scan, pendingIsExpected, onReconcile, guard, wanted: promotion ? undefined : wanted });
      } catch (error) {
        if (error instanceof TvDemandChanged) {
          // Verification can race a withdrawal. Never promote a different set than Plex checked.
          if (wanted()?.length === 0) { skipped = true; return true; }
          if (retry) return publishAttempt(true,pendingIsExpected,false);
        }
        if (!guard || !(error instanceof TvPromotionRejected)) throw error;
        stopPromotion(error.message);
        return true;
      }
    };
    await publishWhenVerified(ctx, prefix, {
      section: settings.tv.plexSectionId, timing: services.timing, assertActive: active,
      isStaged: () => repo.publications().some(entry => entry.target_id === target.id && entry.version_id === versionId),
      failure: "Plex did not verify the TV episodes; existing episodes remain selected",
      async attempt(scan, pendingIsExpected) {
        if (repo.publications().some(item => item.target_id === target.id && item.version_id !== versionId)) return false;
        active();
        return publishAttempt(scan, pendingIsExpected);
      },
    });
    if (promotion && repo.acquisition(acquisition.id)?.finished_at) return "done" as const;
    if (!skipped) recordPublicationLatency(ctx.repo, { media: "tv", acquisitionId: acquisition.id, queuedAt: acquisition.created_at,
      completeAt, publishingEvent: `tv-acquisition:${acquisition.id}:${eventKey}:publishing`,
      publicationEvent: `tv-published:${target.id}:${versionId}` });
    await durableStep(ctx, "tv:finish", () => ctx.repo.transaction(() => {
      active(); repo.finishAcquisition(acquisition.id);
      if (promotion) return;
      const remaining = run.missing().filter(episode =>
        (!intake.batchEpisodeIds || intake.batchEpisodeIds.includes(episode.id)) && episode.airDate && Date.parse(episode.airDate) <= Date.now());
      if (remaining.length) run.recover(remaining.map(ep => ep.id),intake.stalledPacks);
    }));
    ctx.onAcquisitionChange?.();
    return "done" as const;
  };
  async function resume(): Promise<"done" | undefined> {
    // Old running jobs have neither this flag nor new source facts: retain their exact receipt sequence.
    if (snapshot.sourceReuse) {
      const id = repo.attemptVersionId(acquisition.id);
      const recorded = id ? repo.version(id) : null;
      const facts = recorded?.facts as { source?: unknown; attemptKey?: string } | undefined;
      if (recorded && facts?.attemptKey && /^tv:(?:attempt|reuse):\d+$/.test(facts.attemptKey) && tvSourceSchema.safeParse(facts.source).success) {
        const source = tvSourceSchema.parse(facts.source);
        active();
        if (!promotion) {
          if (!completeTvSource(source, await services.client.inspect(source.ref))) throw new Error("Recorded TV source is no longer complete and owned");
          await tvSourceFiles(source, services.client, settings.tv.managedRoot);
        }
        await durableStep(ctx, `${facts.attemptKey}:version`, () => recorded.id);
        return publish(facts.attemptKey, recorded.id, source.ref);
      }
      if (recorded) throw new Error("Cannot prove the recorded TV version's source attempt");
    } else if (repo.attemptVersionId(acquisition.id)) {
      throw new Error("Cannot prove the recorded legacy TV version's source attempt");
    }
    if (promotion) {
      const selection = promotionSelection();
      // Resumed operations already passed admission for the pinned roster.
      // Publication independently checks the live catalog and local selection.
      if (!selection || (!resumed && !await durableStep(ctx, "tv:promotion-roster", () => verifyRoster(selection))) || !promotionScope())
        return stopPromotion("Complete authoritative TV season scope could not be verified; existing episodes retained");
    }
  }
  return { publish, resume };
}
