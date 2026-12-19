import { publicationFiles, PublicationDemandChanged, reconcileBatch, type PublicationBatch } from "@podible/engine/activation";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import { fingerprint } from "../media/ranking";
import type { Coverage, ItemCommand, ItemServices } from "../media/item-family";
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

// Publisher adapters must not change the bindings being proved, including
// the order of files within a track or a file shared by multiple tracks.
function freezeCoverage(coverage: Coverage) {
  for (const row of coverage) {
    for (const file of row.files) Object.freeze(file);
    Object.freeze(row.files);
    Object.freeze(row);
  }
  Object.freeze(coverage);
  return coverage;
}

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

// The staged version is the durable intent. Only the publisher can say
// which writes took effect before a crash; its search index can lag both ways.
export function reconcilePublication(repo: BooksRepo, writer:number, command: ItemCommand, services: ItemServices,
  raw: unknown, active: () => void, wait: PublicationWait, position?:(itemId:string)=>number) {
  const jobs = repo.itemJobs;
  const scope = jobs.scope(command,"reconcile",position);
  const receipt = receiptSchema.parse(raw);
  const versionId = "version:" + command.id;
  const items = Object.freeze(scope.items.map(item => item.id));
  if (receipt.versionId !== versionId) throw new Error("Publication changed identity");
  const requested = (current: typeof scope) => current.items.filter(item => item.wanted).map(item => item.id);
  const wanted = requested(scope);
  const done = {to:"done"} as const;
  const failure = "Publication not verified";
  // Inventory and evidence come from one ordered read per fence. Keep the
  // full seal even when the publisher only needs a subset of the files.
  let staged:ReturnType<typeof publicationSnapshot>;
  const batch = {
    scope:wanted,
    inventory:{
      seal:receipt.seal,
      read() {
        staged = publicationSnapshot(repo,writer,command.id,versionId,items);
        return staged.seal;
      },
    },
  };
  const desired = new Set(wanted);
  return wait.verify({
    source:"publication:" + versionId, identity:receipt, batch, assertActive:active, failure,
  }, subscribe => publishProjection<typeof staged,typeof done,()=>typeof done>({
    batch, assertActive:active, failure,
    // The operation acknowledges this deferred commit in its write transaction.
    transaction:commit => () => repo.transaction(commit),
    current() {
      const current = jobs.scope(command,"reconcile",position);
      checkBaseline(current,receipt.baseline);
      jobs.store.assertStaged(command.id,versionId);
      return requested(current);
    },
    evidence() {
      const bindings = staged.bindings.filter(row => desired.has(row.itemId));
      const coverage = freezeCoverage(staged.coverage.filter(row => desired.has(row.itemId)));
      return {bindings,value:{...staged,coverage,bindings}};
    },
    eligible({sources}) {
      for (const {source} of sources) repo.releaseHealth.assertEligible(source.key,source.infoHash);
    },
    submit({coverage},ids) {
      const missing = coverage.filter(row => ids.includes(row.itemId));
      Object.freeze(missing);
      return services.publish(versionId,missing);
    },
    receipts:{
      scope:items,
      submitted:() => services.submitted(versionId,items),
      retract:ids => services.retract(versionId,ids),
      cancel() {
        jobs.store.cancelStaged(command.id,versionId);
        return done;
      },
    },
    subscribe:() => subscribe().pending,
    verify:({coverage}) => services.verify(versionId,coverage),
    promote(verified) {
      const first = verified.filter(item => !jobs.store.item(item).active);
      jobs.store.activate(versionId,verified);
      if (first.length) repo.notifications.delivery.fulfilled("items:" + versionId,
        { title:"Available in Podible",message:command.workId },
        first.map(item => ({item,title:item})),"Podible");
      return done;
    },
  }));
}

type ReadRanking = (key: string, id: string) => { offer: ReleaseOffer; review: { matchingOffers?: ReleaseOffer[] } };
type Projection = {
  event: string;
  message: string;
  source?: { ref: TorrentRef; offerKey: string; downloadId?: number };
  copies?: { key: string };
  wanted?(): number[] | undefined;
  guard?: PublicationGuard;
};
type Destination<V> = {
  media: "movie" | "tv";
  configuration: string;
  section: string;
  items: number[];
  scope(): string[];
  partial?: PublicationBatch["partial"];
  eventPrefix: string;
  failure: string;
  promotion?: { fingerprint: string; retain(message: string): void; rankingId(): string | undefined; readRanking: ReadRanking };
  saved(staged?: number): { version: V; proof?: { source: TvSource; root: string } } | undefined;
  project(version: V): Projection;
  apply(options: Omit<Parameters<typeof publishTvVersion>[0], "repo" | "roots" | "library">): Promise<boolean>;
};

function publication<V extends { versionId: number }>(run: MovieRun | TvRun, destination: Destination<V>) {
  const { ctx, repo, roots, active, acquisition, target, services } = run;
  const { media, configuration, items, promotion, eventPrefix } = destination;
  const acquisitionId = acquisition.id, targetId = target.id;
  const scope = { media, targetId };
  const staged = () => repo.publications().find(row => row.target_id === targetId)?.version_id;

  async function stagedVersion() {
    const saved = destination.saved(staged());
    if (!saved) return;
    active();
    if (saved.proof) {
      const { source, root } = saved.proof;
      // Old unsealed waits need transfer proof. Promotions prove the full pack at commit.
      if (!promotion && !ctx.publicationWait?.sealed) {
        const observation = await services.client.inspect(source.ref);
        if (!completeTvSource(source, observation)) throw new Error("Recorded TV source is no longer complete and owned");
        await tvSourceFiles(source, services.client, root);
      }
      active();
    }
    return saved.version;
  }

  async function publish(version: V) {
    const { versionId } = version;
    const { event, message, source, copies, guard, wanted } = destination.project(version);
    const reserved = destination.scope();
    const inventory = await videoPublicationInventory(ctx, repo, roots.contentRoot, versionId, source);
    active();
    const batch = {
      inventory, scope: reserved, partial: promotion ? undefined : destination.partial,
      finish() { active(); repo.finishAcquisition(acquisitionId); },
    } satisfies PublicationBatch;
    let dispatchId: string | undefined;
    if (!!guard !== !!promotion) throw new Error("Missing publication promotion guard");
    if (guard && promotion) {
      // Persist inside the promotion transaction; dispatch only after commit.
      guard.onPromote = () => {
        if (!copies) throw new Error("Missing TV promotion offer");
        const rankingId = promotion.rankingId();
        if (rankingId) {
          const { offer, review } = promotion.readRanking(copies.key, rankingId);
          rememberSelectedCopies(ctx.repo, scope, acquisitionId, offer, review.matchingOffers);
        }
        dispatchId = scheduleVideoCopies(ctx.repo, scope, acquisitionId, copies.key);
      };
    } else if (copies) {
      active();
      dispatchVideoCopies(ctx.repo, scope, acquisitionId, copies.key);
    }
    run.emit(event, "publishing", message);
    const completeAt = source && savedCompletionTime(repo.torrent(source.ref.clientId, source.ref.nativeId)?.observation_json);
    let retained = false, withdrawn = false;
    if (!ctx.publicationWait) throw Error("Publication requires a worker claim");
    await ctx.publicationWait.verify({
      ...plexSubscription(ctx,destination.section,{
        acquisitionId, versionId, configuration, items, ...(promotion && { promotion: promotion.fingerprint }),
      },services.timing),
      batch, assertActive:active,
      isStaged: () => staged() === versionId, failure: destination.failure,
    }, async subscribe => {
      const {scan} = subscribe();
      const pending = staged();
      if ((wanted || guard) && pending !== undefined && pending !== versionId) return false;
      active();
      try {
        await assertVideoStorage(ctx.repo, roots.contentRoot);
        return await destination.apply({ targetId, versionId, batch, assertActive: active, guard, wanted,
          scan, pendingIsExpected:true, onReconcile: ms => recordViewLatency(ctx.repo, media, ms) });
      } catch (error) {
        if (promotion && error instanceof PromotionRejected) {
          promotion.retain(error.message);
          retained = true;
          return true;
        }
        if (!wanted || !(error instanceof PublicationDemandChanged)) throw error;
        // Recheck under lock. Changed nonempty coverage needs a fresh scan.
        withdrawn = ctx.repo.transaction(() => {
          active();
          if (wanted()?.length !== 0) return false;
          reconcileBatch(batch, { withdrawn: true });
          return true;
        });
        if (withdrawn) return true;
        throw error;
      }
    });
    if (retained) return "done" as const;
    if (dispatchId) runCopyDispatch(ctx.repo, dispatchId);
    if (!withdrawn) recordPublicationLatency(ctx.repo, { media, acquisitionId, queuedAt: acquisition.created_at, completeAt,
      publishingEvent: `${eventPrefix}acquisition:${acquisitionId}:${event}`,
      publicationEvent: `${eventPrefix}published:${targetId}:${versionId}` });
    ctx.onAcquisitionChange?.();
    return "done" as const;
  }
  return { stagedVersion, publish };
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
    media: "movie", eventPrefix: "", section: run.settings.movies.plexSectionId, configuration,
    items: [target.id], scope: () => ["movie:" + target.id],
    failure: "Plex did not verify the published movie; previous version retained",
    apply: options => publishMovieVersion({ repo, roots: run.roots, library: run.services.library, publisherId: acquisition.id, ...options }),
    saved(staged) {
      const mismatch = "Movie publication no longer matches its saved import";
      const id = intent?.versionId ?? pinned.reusedVersionId;
      if (staged && (staged !== id || repo.publicationAcquisitionId(target.id) !== acquisition.id)) throw new Error(mismatch);
      if (!intent) {
        if (!staged && !ctx.publicationWait?.pending) return;
        if (!id || (!staged && current)) throw new Error("Missing saved movie publication");
        return { version: { versionId: id, reused: true } };
      }
      const { versionId, attempt, offerKey, downloadId, revision } = intent;
      const download = repo.downloads(target.id, acquisition.id).find(row => row.id === downloadId);
      if (!download || download.client_id !== run.services.client.id || intent.configuration !== configuration ||
          intent.acquisitionId !== acquisition.id || intent.targetId !== target.id || intent.jobId !== run.job.id ||
          repo.importedVersion(acquisition.id) !== versionId || (revision !== target.revision && target.active_version_id !== versionId))
        throw new Error(mismatch);
      return { version: { versionId, attempt, offerKey, ref: { clientId: download.client_id, nativeId: download.native_id } } };
    },
    project(version) {
      if ("reused" in version) return { event: "existing:publish", message: "Adding the existing matching version to this target; no new download" };
      const { attempt, ref, offerKey } = version;
      return { event: attempt + ":publish", message: "Publishing to Plex; the previous version stays available until verification",
        source: { ref, offerKey, downloadId: intent?.downloadId }, copies: { key: offerKey } };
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

function seasonGuard(run: TvRun, versionId: number, source: TvSource): PublicationGuard {
  let validated: TvSeasonSelection | undefined;
  return {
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
    media: "tv", eventPrefix: "tv-", section: settings.tv.plexSectionId, configuration: run.destination,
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
    promotion: promotion ? { fingerprint: run.expected, retain: run.stopPromotion, rankingId: () => intake.promotionRankingId, readRanking } : undefined,
    saved() {
      if (!recordedVersion) return;
      const facts = repo.version(recordedVersion)?.facts as { source?: unknown; attemptKey?: string } | undefined;
      const prefix = facts?.attemptKey;
      const parsed = tvSourceSchema.safeParse(facts?.source);
      if (!parsed.success || !prefix || !/^tv:(?:attempt|reuse):\d+$/.test(prefix))
        throw new Error("Cannot prove the recorded TV publication source");
      return { version: { versionId: recordedVersion, ref: parsed.data.ref, prefix },
        proof: { source: parsed.data, root: settings.tv.managedRoot } };
    },
    project({ versionId, prefix, ref }) {
      const { files, facts } = repo.version(versionId)!;
      const metadata = facts as { source?: unknown; selectedOfferKey?: string };
      const source = tvSourceSchema.parse(metadata.source);
      return {
        event: prefix.replace(/^tv:attempt:/, "") + ":publishing",
        message: "Publishing an isolated TV view and verifying each episode in Plex",
        source: { ref, offerKey: source.offerKey }, copies: { key: metadata.selectedOfferKey ?? source.offerKey },
        guard: promotion ? seasonGuard(run, versionId, source) : undefined,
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
