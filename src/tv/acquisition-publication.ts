import { publishVersion } from "../worker/publish-versions";
import { durableStep } from "../worker/context";
import { publishTvVersion, TvDemandChanged, TvPromotionRejected } from "./publication";
import type { search } from "./acquisition-search";
import { completeTvSource, tvSourceFiles, tvSourceSchema } from "./source-reuse";
import type { TorrentRef } from "../media/torrent-client";
import { eligibleTvSeasonVersion, type TvSeasonSelection } from "./season-promotion";

import type { TvRun } from "./acquisition-input";

export function publication(run: TvRun, readRanking: ReturnType<typeof search>["readRanking"]) {
  const {
    ctx, services, acquisition, repo, target, intake, promotion, settings, roots,
    recordedVersion, active, promotionSelection, stopPromotion, verifyRoster,
  } = run;
  const publish = async ({prefix,versionId,ref}: {prefix:string;versionId:number;ref:TorrentRef}) => {
    const version = repo.version(versionId)!;
    const facts = version.facts as { selectedOfferKey?: string; source?: { offerKey?: string } } | undefined;
    const wanted = () => {
      const batch = repo.batchDemand(acquisition);
      if (!batch) return undefined;
      return [...new Set(version.files.flatMap(file => file.episodeIds.every(id => batch.get(id)?.length) ? file.episodeIds : []))];
    };
    const source = tvSourceSchema.parse(facts?.source);
    const selectedKey = facts?.selectedOfferKey ?? source.offerKey;
    const rankingId = intake.promotionRankingId;
    const key = (id: number) => `tv:${target.id}:${id}`;
    const members = new Map((intake.batchEpisodeIds ?? repo.requestedEpisodeIds(run.requestId)).map(id => [key(id),id]));
    const event = prefix.replace(/^tv:attempt:/, "") + ":publishing";
    let validatedSelection: TvSeasonSelection | undefined;
    return publishVersion(run, {
      media: "tv", section: settings.tv.plexSectionId,
      identity: { acquisitionId: acquisition.id, versionId, configuration: run.destination, items: run.snapshot.episodeIds,
        ...(promotion && { promotion: run.expected }) },
      source: { ref, offerKey: source.offerKey },
      copies: selectedKey ? { prefix, key: selectedKey } : undefined,
      event, message: "Publishing an isolated TV view and verifying each episode in Plex",
      publishingEvent: `tv-acquisition:${acquisition.id}:${event}`,
      publicationEvent: `tv-published:${target.id}:${versionId}`,
      failure: "Plex did not verify the TV episodes; existing episodes remain selected",
      publish: options => publishTvVersion({ repo, roots, library: services.library, ...options }),
      demand: promotion ? undefined : { wanted, changed: TvDemandChanged },
      scope: [...members.keys()],
      partial: {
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
      promotion: promotion ? {
        rejected: TvPromotionRejected, retain: stopPromotion,
        ranking: rankingId ? key => readRanking(key, rankingId) : undefined,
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
          const observation = await services.client.inspect(source.ref);
          if (observation.integrityError || !completeTvSource(source, observation))
            throw new TvPromotionRejected("TV season pack is no longer fully complete");
          try { await tvSourceFiles(source, services.client, settings.tv.managedRoot); }
          catch { throw new TvPromotionRejected("TV season pack files changed before promotion"); }
          return true;
        },
      } : undefined,
    });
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
