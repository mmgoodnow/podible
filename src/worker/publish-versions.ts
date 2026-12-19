import { publicationFiles, publicationSubset, type PublicationBatch } from "@podible/engine/activation";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import { fingerprint } from "../media/ranking";
import { RejectedRelease } from "@podible/engine/acquisition";
import { fileClaims } from "@podible/engine/rules";
import { downloadLocation } from "../media/transfer-controls";
import { assessChoice, inspectRegisteredMembers } from "./member-import";
import type { CompletedChoice, OrderedInput, OrderedOffers } from "./acquisition-input";
import type { PublicationWait } from "./publication-wait";
import { baseline, checkBaseline } from "./selection";
import { evaluateVideoQuality } from "@podible/video/quality";
import { recordPublicationLatency, recordViewLatency, savedCompletionTime } from "../media/acquisition-latency";
import { dispatchVideoCopies, runCopyDispatch, scheduleVideoCopies } from "../media/reuse-dispatch";
import { rememberSelectedCopies } from "../media/selected-copies";
import type { ReleaseOffer } from "../media/release-offer";
import type { TorrentRef } from "../media/torrent-client";
import { assertVideoStorage } from "../media/video-storage";
import type { MovieRun } from "../movies/acquisition-input";
import { publishMovieVersion } from "../movies/publication";
import type { TvRun } from "../tv/acquisition-input";
import { publishTvVersion } from "../tv/publication";
import { PromotionRejected, publishProjection, type PublicationGuard } from "../media/publication";
import { eligibleTvSeasonVersion, type TvSeasonSelection } from "../tv/season-promotion";
import { completeTvSource, tvSourceFiles, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { plexSubscription, videoPublicationInventory } from "./media-completion";

const receiptSchema = z.strictObject({
  v:z.literal(4),versionId:z.string(),baseline,seal:z.string().regex(/^[a-f0-9]{64}$/),
});

// Keep one seal for the full staged version, including members temporarily
// withdrawn. A change in demand can shrink the projection, not rewrite files.
export function publicationSnapshot(repo:BooksRepo, writer:number, acquisition:string, version:string, items:readonly string[]) {
  const jobs = repo.itemJobs;
  const sources = jobs.store.versionSources(version,acquisition);
  const coverage = jobs.versionFiles(version,items);
  const files = fingerprint([version,sources.length === 1 ? sources[0]!.source : sources,coverage]);
  const choice = repo.acquisitionParts.proof(version,sources.map(({source,fileIds}) => ({
    writer, release:source.key, transfer:source.transferId, nativeId:source.infoHash, files:fileIds,
  })));
  if (!choice) throw new Error("Publication changed: incomplete ordered choice");
  const seal = sources.length === 1 ? files : fingerprint([files,choice.id,writer]);
  const { bindings } = publicationFiles(coverage.map(({itemId,files}) => ({
    itemId, identity:seal, files:files.map(({id,path,sizeBytes}) => ({id,path,size:sizeBytes})),
  })));
  return { sources, coverage, seal, bindings };
}

export function orderedDestination(input:OrderedInput,{plan,current,guard}:OrderedOffers) {
  const {turn:{ctx:{repo},job,journal},services,subject,jobs,command:{id:acquisitionId}} = input;
  const {items} = subject;
  const versionId = "version:"+acquisitionId;
  return {
    async inspect({choice,sources}:CompletedChoice) {
      const parts = [];
      for (const [index,part] of choice.parts.entries()) {
        const files = await inspectRegisteredMembers(services,part,sources[index]!,()=>{
          guard();
          jobs.assertDownload(acquisitionId,part,downloadLocation(part.transfer));
        });
        parts.push({transferId:part.transfer.id,releaseId:part.release.id,files});
      }
      const files = parts.flatMap(part=>part.files);
      const claim = fileClaims(items,files,file=>file.id,{multipart:true});
      // Registered publishers use the item key as their durable receipt key.
      // A policy cannot redirect one item's staged grant onto a sibling.
      const coverage = claim.complete(subject.coverage(files,undefined).map(row=>{
        const itemId = subject.publication(row.itemId,row.itemId,undefined);
        if (itemId!==row.itemId) throw Error("Publisher changed the registered item identity");
        return {itemId,fileIds:row.fileIds};
      }));
      const assignment = claim.sources(parts);
      if (assignment.unused) return new RejectedRelease("coverage",assignment.unused.releaseId);
      return assessChoice(input,choice,coverage) ?? {
        transferId:parts[0]!.transferId,releaseId:parts[0]!.releaseId,items:coverage,
        sources:parts.length>1 ? assignment.sources : undefined,
      };
    },
    async claim(evidence:Omit<Parameters<typeof jobs.store.stage>[0],"versionId"|"acquisitionId">) {
      return repo.transaction(()=>{
        guard();
        const parts = current();
        if (parts.length>1) jobs.assertPartPrefix(acquisitionId,parts,parts.length-1,plan.ordered);
        for (const part of parts) {
          jobs.assertDownload(acquisitionId,part,downloadLocation(part.transfer));
          repo.releaseHealth.assertEligible(part.release.id,part.transfer.nativeId);
        }
        jobs.store.stage({acquisitionId,versionId,...evidence});
        if (plan.ordered) repo.acquisitionParts.linkVersion(plan.ordered.id,job.id,versionId);
        const {seal} = publicationSnapshot(repo,job.id,acquisitionId,versionId,items);
        const receipt = {v:4,versionId,baseline:plan.baseline,seal};
        journal.staged(receipt);
        return receipt;
      });
    },
  };
}

type PublicationInput = Pick<OrderedInput,"services"|"command"|"assertActive"> & {
  family:Pick<OrderedInput["family"],"position">;
  turn:{ctx:{repo:BooksRepo};job:{id:number};waits:{publicationWait:PublicationWait};commit(write:()=>void):void};
};

export function orderedPublisher({turn,command,services,assertActive:active,family:{position}}:PublicationInput) {
  const {ctx:{repo},job:{id:writer},waits:{publicationWait:wait}} = turn;
  const jobs = repo.itemJobs;
  return {async publish(raw:unknown) {
    const receipt = receiptSchema.parse(raw);
    const version = "version:"+command.id;
    if (receipt.versionId!==version) throw Error("Publication changed identity");
    const read = () => jobs.scope(command,"reconcile",position);
    const scope = read();
    const items = Object.freeze(scope.items.map(item=>item.id));
    const requested = (s:typeof scope)=>s.items.filter(item=>item.wanted).map(item=>item.id);
    const done = "done" as const, failure = "Publication not verified";
    await publishProjection<ReturnType<typeof publicationSnapshot>,typeof done,void>({
        verification:attempt=>wait.verify({
          source:"publication:"+version,identity:receipt,seal:receipt.seal,assertActive:active,failure,
        },attempt),
        batch:{scope:requested(scope)},assertActive:active,failure,
        transaction:commit=>turn.commit(()=>repo.transaction(commit)),
        current() {
          const current = read();
          checkBaseline(current,receipt.baseline);
          jobs.store.assertStaged(command.id,version);
          return requested(current);
        },
        evidence() {
          const value = publicationSnapshot(repo,writer,command.id,version,items);
          return {bindings:value.bindings,value,seal:value.seal};
        },
        seal:receipt.seal,
        eligible({sources}) {
          for (const {source} of sources) repo.releaseHealth.assertEligible(source.key,source.infoHash);
        },
        receipts:{
          scope:items,submitted:()=>services.submitted(version,items),
          retract:ids=>services.retract(version,ids),
          cancel(){ jobs.store.cancelStaged(command.id,version); return done; },
        },
        submit:({coverage},ids)=>services.publish(version,publicationSubset(coverage,ids)),
        verify:({coverage},ids)=>services.verify(version,publicationSubset(coverage,ids)),
        promote(verified) {
          const first = jobs.store.activate(version,verified);
          if (first.length) repo.notifications.delivery.fulfilled("items:"+version,
            {title:"Available in Podible",message:command.workId},first.map(item=>({item,title:item})),"Podible");
          return done;
        },
    });
    return done;
  }};
}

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
type Destination<V> = {
  media: "movie" | "tv";
  configuration: string;
  items: number[];
  scope(): string[];
  partial?: PublicationBatch["partial"];
  failure: string;
  saved(staged?: number): Promise<V | undefined>;
  project(version: V): Projection;
  apply(options: Omit<Parameters<typeof publishTvVersion>[0], "repo" | "roots" | "library">): Promise<boolean>;
};

function publication<V extends { versionId: number }>(run: MovieRun | TvRun, destination: Destination<V>) {
  const { ctx, repo, roots, active, acquisition, target, services } = run;
  const { media, configuration, items } = destination;
  const eventPrefix = media === "movie" ? "" : "tv-";
  const section = run.settings[media === "movie" ? "movies" : "tv"].plexSectionId;
  const acquisitionId = acquisition.id, targetId = target.id;
  const scope = { media, targetId };
  const staged = () => repo.publications().find(row => row.target_id === targetId)?.version_id;

  async function publish(version: V) {
    const { versionId } = version;
    const { event, message, source, guard, wanted } = destination.project(version);
    const copyKey = source?.selectedOfferKey ?? source?.offerKey;
    const reserved = destination.scope();
    const inventory = await videoPublicationInventory(ctx, repo, roots.contentRoot, versionId, source);
    active();
    const batch = {
      inventory, scope: reserved, partial: guard ? undefined : destination.partial,
      finish() { active(); repo.finishAcquisition(acquisitionId); },
    } satisfies PublicationBatch;
    let dispatchId: string | undefined;
    if (guard) {
      // Persist inside the promotion transaction; dispatch only after commit.
      guard.onPromote = () => {
        if (!copyKey) throw new Error("Missing TV promotion offer");
        const rankingId = guard.rankingId();
        if (rankingId) {
          const { offer, review } = guard.readRanking(copyKey, rankingId);
          rememberSelectedCopies(ctx.repo, scope, acquisitionId, offer, review.matchingOffers);
        }
        dispatchId = scheduleVideoCopies(ctx.repo, scope, acquisitionId, copyKey);
      };
    } else if (copyKey !== undefined) {
      active();
      dispatchVideoCopies(ctx.repo, scope, acquisitionId, copyKey);
    }
    run.emit(event, "publishing", message);
    const completeAt = source && savedCompletionTime(repo.torrent(source.ref.clientId, source.ref.nativeId)?.observation_json);
    let withdrawn = false;
    const wait = ctx.publicationWait;
    if (!wait) throw Error("Publication requires a worker claim");
    const cursor = {
      ...plexSubscription(ctx,section,{
        acquisitionId, versionId, configuration, items, ...(guard && { promotion: guard.fingerprint }),
      },services.timing),
      batch,assertActive:active,isStaged:()=>staged()===versionId,failure:destination.failure,
    };
    try {
      await assertVideoStorage(ctx.repo,roots.contentRoot);
      await destination.apply({targetId,versionId,batch,assertActive:active,guard,wanted,
        verification:attempt=>wait.verify(cursor,attempt),pendingIsExpected:true,onWithdrawn:()=>{withdrawn=true;},
        onReconcile:ms=>recordViewLatency(ctx.repo,media,ms)});
    } catch (error) {
      if (!guard || !(error instanceof PromotionRejected)) throw error;
      guard.retain(error.message);
      return "done" as const;
    }
    if (dispatchId) runCopyDispatch(ctx.repo, dispatchId);
    if (!withdrawn) recordPublicationLatency(ctx.repo, { media, acquisitionId, queuedAt: acquisition.created_at, completeAt,
      publishingEvent: `${eventPrefix}acquisition:${acquisitionId}:${event}`,
      publicationEvent: `${eventPrefix}published:${targetId}:${versionId}` });
    ctx.onAcquisitionChange?.();
    return "done" as const;
  }
  return { stagedVersion:() => destination.saved(staged()), publish };
}

export function bestReusableVersion(candidates: { id: number; quality: ReturnType<typeof evaluateVideoQuality> }[]) {
  return candidates.filter(({ quality }) => quality.eligibility === "eligible")
    .sort((a, b) => b.quality.tier! - a.quality.tier! || b.quality.preferenceScore - a.quality.preferenceScore || a.id - b.id)[0]?.id ?? null;
}

type Single = { versionId: number } & ({ attempt: number; offerKey: string; ref: TorrentRef } | { reused: true });

export function moviePublication(run: MovieRun) {
  const { ctx, repo, acquisition, target, pinned, configuration, current, manual } = run;
  const intent = pinned.publication;
  const stages = publication<Single>(run, {
    media: "movie", configuration,
    items: [target.id], scope: () => ["movie:" + target.id],
    failure: "Plex did not verify the published movie; previous version retained",
    apply: options => publishMovieVersion({ repo, roots: run.roots, library: run.services.library, publisherId: acquisition.id, ...options }),
    async saved(staged) {
      const mismatch = "Movie publication no longer matches its saved import";
      const id = intent?.versionId ?? pinned.reusedVersionId;
      if (staged && (staged !== id || repo.publicationAcquisitionId(target.id) !== acquisition.id)) throw new Error(mismatch);
      if (!intent) {
        if (!staged && !ctx.publicationWait?.pending) return;
        if (!id || (!staged && current)) throw new Error("Missing saved movie publication");
        run.active();
        return { versionId: id, reused: true };
      }
      const { versionId, attempt, offerKey, downloadId, revision } = intent;
      const download = repo.downloads(target.id, acquisition.id).find(row => row.id === downloadId);
      if (!download || download.client_id !== run.services.client.id || intent.configuration !== configuration ||
          intent.acquisitionId !== acquisition.id || intent.targetId !== target.id || intent.jobId !== run.job.id ||
          repo.importedVersion(acquisition.id) !== versionId || (revision !== target.revision && target.active_version_id !== versionId))
        throw new Error(mismatch);
      run.active();
      return { versionId, attempt, offerKey, ref: { clientId: download.client_id, nativeId: download.native_id } };
    },
    project(version) {
      if ("reused" in version) return { event: "existing:publish", message: "Adding the existing matching version to this target; no new download" };
      const { attempt, ref, offerKey } = version;
      return { event: attempt + ":publish", message: "Publishing to Plex; the previous version stays available until verification",
        source: { ref, offerKey, downloadId: intent?.downloadId } };
    },
  });
  function* reusableVersions(): Iterable<Single> {
    const versionId = current || manual.manualOffer || manual.feedOffers ? null : bestReusableVersion(
        repo.publishedVersionsForMovie(run.movie.id).map(({ id, facts }) => ({ id, quality: evaluateVideoQuality(run.policy, facts) })));
    if (versionId === null) return;
    run.active();
    repo.decision(acquisition.id, { reusedVersionId: versionId,
      importDecision: { reason: "An already published canonical version satisfies this target; no download needed" } });
    yield { versionId, reused: true };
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
      try { await tvSourceFiles(source, client, run.settings.tv.managedRoot); }
      catch { throw new PromotionRejected("TV season pack files changed before promotion"); }
      return true;
    },
  };
}

export function tvPublication(run: TvRun, readRanking: ReadRanking) {
  const { repo, intake, promotion, recordedVersion, settings } = run;
  const key = (id: number) => `tv:${run.target.id}:${id}`;
  const requested = () => repo.requestedEpisodeIds(run.requestId);
  const members = new Map<string, number>();
  function include(ids: number[]) {
    for (const id of ids) members.set(key(id), id);
    return [...members.keys()];
  }
  return publication<{ versionId: number; prefix: string; ref: TorrentRef }>(run, {
    media: "tv", configuration: run.destination,
    items: run.snapshot.episodeIds, scope: () => include(intake.batchEpisodeIds ?? requested()),
    failure: "Plex did not verify the TV episodes; existing episodes remain selected",
    apply: options => publishTvVersion({ repo, roots: run.roots, library: run.services.library, ...options }),
    partial: {
      joined: intake.batchEpisodeIds ? undefined : () => include(requested()),
      missing() {
        const now = Date.now();
        return run.missing().flatMap(ep => ep.airDate && Date.parse(ep.airDate) <= now ? [key(ep.id)] : []);
      },
      enqueue(ids) { run.recover(ids.map(id => members.get(id)!), intake.stalledPacks); },
    },
    async saved() {
      if (!recordedVersion) return;
      const facts = repo.version(recordedVersion)?.facts as { source?: unknown; attemptKey?: string } | undefined;
      const prefix = facts?.attemptKey;
      const parsed = tvSourceSchema.safeParse(facts?.source);
      if (!parsed.success || !prefix || !/^tv:(?:attempt|reuse):\d+$/.test(prefix))
        throw new Error("Cannot prove the recorded TV publication source");
      // Old unsealed waits need transfer proof. Promotions prove the full pack at commit.
      run.active();
      if (!promotion && !run.ctx.publicationWait?.sealed) {
        const {client} = run.services;
        if (!completeTvSource(parsed.data,await client.inspect(parsed.data.ref)))
          throw new Error("Recorded TV source is no longer complete and owned");
        await tvSourceFiles(parsed.data,client,settings.tv.managedRoot);
        run.active();
      }
      return { versionId:recordedVersion, ref:parsed.data.ref, prefix };
    },
    project({ versionId, prefix, ref }) {
      const { files, facts } = repo.version(versionId)!;
      const metadata = facts as { source?: unknown; selectedOfferKey?: string };
      const source = tvSourceSchema.parse(metadata.source);
      return {
        event: prefix.replace(/^tv:attempt:/, "") + ":publishing",
        message: "Publishing an isolated TV view and verifying each episode in Plex",
        source: { ref, offerKey: source.offerKey, selectedOfferKey:metadata.selectedOfferKey },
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
