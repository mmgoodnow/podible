import type { PublicationBatch } from "@podible/engine/activation";
import { evaluateVideoQuality } from "@podible/video/quality";
import { savedCompletionTime } from "../media/acquisition-latency";
import type { ReleaseOffer } from "../media/release-offer";
import type { TorrentRef } from "../media/torrent-client";
import { readMovieIntake } from "../movies/acquisition-state";
import type { MovieRun, TvRun } from "./video-attempt";
import { PromotionRejected, type PublicationGuard } from "../media/publication";
import { eligibleTvSeasonVersion, type TvSeasonSelection } from "../tv/season-promotion";
import { completeTvSource, tvSourceFiles, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { plexSubscription, videoPublicationInventory } from "./media-completion";

type ReadRanking = (key: string, id: string) => { offer: ReleaseOffer; review: { matchingOffers?: ReleaseOffer[] } };
type Projection = {
  event: string;
  message: string;
  source?: { ref: TorrentRef; offerKey: string; downloadId?: number; selectedOfferKey?:string };
  wanted?(): number[] | undefined;
  guard?: PublicationGuard & {
    fingerprint:string; retain(message:string):void; rankingId():string|undefined; readRanking:ReadRanking;
  };
};
type Destination = {
  media: "movie" | "tv";
  configuration: string;
  items: number[];
  scope(): string[];
  partial?: PublicationBatch["partial"];
  failure: string;
  project(versionId:number,resuming:boolean): Projection | Promise<Projection>;
};

function publication(run: MovieRun | TvRun, destination: Destination) {
  const { ctx, repo, roots, active, acquisition, target, services } = run;
  const { media, configuration, items } = destination;
  const eventPrefix = media === "movie" ? "" : "tv-";
  const section = run.settings.plexSectionId;
  const acquisitionId = acquisition.id, targetId = target.id;

  async function publish({versionId,resuming=false}:{versionId:number;resuming?:boolean}) {
    active();
    const {event,message,source,guard,wanted} = await destination.project(versionId,resuming);
    const copyKey = source?.selectedOfferKey ?? source?.offerKey;
    const reserved = destination.scope();
    const inventory = await videoPublicationInventory(ctx.publicationWait.assertSeal, repo, roots.contentRoot, versionId, source);
    active();
    const batch = {
      inventory, scope: reserved, partial: guard ? undefined : destination.partial,
      finish() { active(); repo.finishAcquisition(acquisitionId); },
    } satisfies PublicationBatch;
    if (guard && !copyKey) throw Error("Missing TV promotion offer");
    if (copyKey) {
      if (guard) guard.onPromote = () => ctx.approveCopies(copyKey, {
        rankingId:guard.rankingId, readRanking:guard.readRanking,
      });
      else ctx.approveCopies(copyKey);
    }
    run.emit(event, "publishing", message);
    const completeAt = source && savedCompletionTime(repo.torrent(source.ref.clientId, source.ref.nativeId)?.observation_json);
    let withdrawn = false;
    const wait = ctx.publicationWait;
    const cursor = {
      ...plexSubscription({onPlexChange:(_,wake)=>ctx.listen(wake)},section,{
        acquisitionId, versionId, configuration, items, ...(guard && { promotion: guard.fingerprint }),
      },services.timing),
      batch,assertActive:active,isStaged:()=>ctx.stagedVersion()===versionId,failure:destination.failure,
    };
    try {
      await ctx.assertStorage();
      await ctx.publish({versionId,batch,assertActive:active,guard,wanted,
        verification:attempt=>wait.verify(cursor,attempt),onWithdrawn:()=>{withdrawn=true;},
        onReconcile:ctx.viewLatency});
    } catch (error) {
      if (!guard || !(error instanceof PromotionRejected)) throw error;
      guard.retain(error.message);
      return "done" as const;
    }
    if (!withdrawn) ctx.publicationLatency({ completeAt,
      publishingEvent: `${eventPrefix}acquisition:${acquisitionId}:${event}`,
      publicationEvent: `${eventPrefix}published:${targetId}:${versionId}` });
    ctx.onAcquisitionChange?.();
    return "done" as const;
  }
  return {publish,async stagedVersion() {
    if (run.recordedVersion) return {versionId:run.recordedVersion,resuming:true};
  }};
}

export function bestReusableVersion(candidates: { id: number; quality: ReturnType<typeof evaluateVideoQuality> }[]) {
  return candidates.filter(({ quality }) => quality.eligibility === "eligible")
    .sort((a, b) => b.quality.tier! - a.quality.tier! || b.quality.preferenceScore - a.quality.preferenceScore || a.id - b.id)[0]?.id ?? null;
}

export function moviePublication(run: MovieRun) {
  const {repo,acquisition,target,configuration,current,manual} = run;
  const stages = publication(run, {
    media: "movie", configuration,
    items: [target.id], scope: () => ["movie:" + target.id],
    failure: "Plex did not verify the published movie; previous version retained",
    project(versionId) {
      const evidence = readMovieIntake(repo.acquisition(acquisition.id)!.decision_json);
      if (evidence?.reusedVersionId !== undefined) {
        if (evidence.reusedVersionId !== versionId) throw Error("Pending movie publication changed identity");
        return {event:"existing:publish",message:"Adding the existing matching version to this target; no new download"};
      }
      const intent = evidence?.publication;
      const download = intent && repo.downloads(target.id,acquisition.id).find(row=>row.id===intent.downloadId);
      if (!download || !intent || intent.versionId!==versionId || download.client_id!==run.services.client.id ||
          intent.configuration!==configuration || intent.acquisitionId!==acquisition.id || intent.targetId!==target.id ||
          intent.jobId!==run.job.id || repo.importedVersion(acquisition.id)!==versionId ||
          (intent.revision!==target.revision && target.active_version_id!==versionId))
        throw Error("Movie publication no longer matches its saved import");
      return {event:intent.attempt+":publish",message:"Publishing to Plex; the previous version stays available until verification",
        source:{ref:{clientId:download.client_id,nativeId:download.native_id},offerKey:intent.offerKey,downloadId:intent.downloadId}};
    },
  });
  function* reusableVersions() {
    const versionId = current || manual.manualOffer || manual.feedOffers ? null : bestReusableVersion(
        repo.publishedVersionsForMovie(run.movie.id).map(({ id, facts }) => ({ id, quality: evaluateVideoQuality(run.policy, facts) })));
    if (versionId === null) return;
    run.active();
    repo.decision(acquisition.id, { reusedVersionId: versionId,
      importDecision: { reason: "An already published canonical version satisfies this target; no download needed" } });
    yield {versionId};
  }
  return { ...stages, reusableVersions };
}

function seasonGuard(run: TvRun, versionId: number, source: TvSource, readRanking:ReadRanking): NonNullable<Projection["guard"]> {
  let validated: TvSeasonSelection | undefined;
  return {
    fingerprint:run.expected, retain:run.stopPromotion, rankingId:() => run.intake.promotionRankingId, readRanking,
    expectedRevision: run.promotion!.revision,
    validate() {
      const current = run.promotionSelection();
      const candidate = run.repo.version(versionId);
      if (!current || candidate?.acquisitionId !== run.acquisition.id || !eligibleTvSeasonVersion(current, candidate))
        throw new PromotionRejected("TV season opt-in, scope, selection, or quality changed; existing episodes retained");
      validated = current;
    },
    async verifyRoster() {
      if (!validated || !await run.verifyRoster(validated)) return false;
      const { client } = run.services;
      const observed = await client.inspect(source.ref);
      if (observed.integrityError || !completeTvSource(source, observed))
        throw new PromotionRejected("TV season pack is no longer fully complete");
      try { await tvSourceFiles(source, client, run.settings.managedRoot); }
      catch { throw new PromotionRejected("TV season pack files changed before promotion"); }
      return true;
    },
  };
}

export function tvPublication(run: TvRun, readRanking: ReadRanking) {
  const { repo, intake, promotion, settings } = run;
  const key = (id: number) => `tv:${run.target.id}:${id}`;
  const requested = () => repo.requestedEpisodeIds(run.requestId);
  const members = new Map<string, number>();
  function include(ids: number[]) {
    for (const id of ids) members.set(key(id), id);
    return [...members.keys()];
  }
  return publication(run, {
    media: "tv", configuration: run.destination,
    items: run.snapshot.episodeIds, scope: () => include(intake.batchEpisodeIds ?? requested()),
    failure: "Plex did not verify the TV episodes; existing episodes remain selected",
    partial: {
      joined: intake.batchEpisodeIds ? undefined : () => include(requested()),
      missing() {
        const now = Date.now();
        return run.missing().flatMap(ep => ep.airDate && Date.parse(ep.airDate) <= now ? [key(ep.id)] : []);
      },
      enqueue(ids) { run.recover(ids.map(id => members.get(id)!), intake.stalledPacks); },
    },
    async project(versionId,resuming) {
      const {files,facts} = repo.version(versionId)!;
      const metadata = facts as {source?:unknown;attemptKey?:string;selectedOfferKey?:string};
      const prefix = metadata.attemptKey;
      const parsed = tvSourceSchema.safeParse(metadata.source);
      if (!parsed.success || !prefix || !/^tv:(?:attempt|reuse):\d+$/.test(prefix)) throw Error("Cannot prove the recorded TV publication source");
      const source = parsed.data;
      if (resuming && !promotion && !run.ctx.publicationWait.sealed) {
        const {client} = run.services;
        if (!completeTvSource(source,await client.inspect(source.ref))) throw Error("Recorded TV source is no longer complete and owned");
        await tvSourceFiles(source,client,settings.managedRoot);
        run.active();
      }
      return {
        event: prefix.replace(/^tv:attempt:/, "") + ":publishing",
        message: "Publishing an isolated TV view and verifying each episode in Plex",
        source: { ref:source.ref, offerKey: source.offerKey, selectedOfferKey:metadata.selectedOfferKey },
        guard: promotion ? seasonGuard(run, versionId, source, readRanking) : undefined,
        wanted: promotion ? undefined : () => {
          const claims = repo.batchDemand(run.acquisition);
          if (!claims) return;
          // A combined file can only be projected as a unit.
          const ids = files.flatMap(({ episodeIds }) => episodeIds.every(id => claims.get(id)?.length) ? episodeIds : []);
          return [...new Set(ids)];
        },
      };
    },
  });
}
