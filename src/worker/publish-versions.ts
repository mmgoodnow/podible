import { reconcileBatch, type PublicationBatch } from "@podible/engine/activation";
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
import { publishTvVersion, TvDemandChanged, TvPromotionRejected, type TvPublicationGuard } from "../tv/publication";
import { eligibleTvSeasonVersion, type TvSeasonSelection } from "../tv/season-promotion";
import { completeTvSource, tvSourceFiles, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { durableStep } from "./context";
import { publishWhenVerified, videoPublicationInventory } from "./media-completion";

type ReadRanking = (key: string, id: string) => { offer: ReleaseOffer; review: { matchingOffers?: ReleaseOffer[] } };
type Projection = {
  event: string;
  message: string;
  source?: { ref: TorrentRef; offerKey: string; downloadId?: number };
  copies?: { prefix: string; key: string };
  wanted?(): number[] | undefined;
  guard?: TvPublicationGuard;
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
  saved(staged?: number): { version: V; proof?: { source: TvSource; prefix: string; root: string } } | undefined;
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
      const { source, prefix, root } = saved.proof;
      // Old unsealed waits need transfer proof. Promotions prove the full pack at commit.
      if (!promotion && !ctx.publicationWait?.sealed) {
        const observation = await services.client.inspect(source.ref);
        if (!completeTvSource(source, observation)) throw new Error("Recorded TV source is no longer complete and owned");
        await tvSourceFiles(source, services.client, root);
      }
      await durableStep(ctx, prefix + ":version", () => saved.version.versionId);
    }
    return saved.version;
  }

  async function publish(version: V) {
    const { versionId } = version;
    const { event, message, source, copies, guard, wanted } = destination.project(version);
    const reserved = destination.scope();
    const inventory = await videoPublicationInventory(ctx, repo, roots.contentRoot, versionId, source);
    active();
    const batch: PublicationBatch = {
      inventory, scope: reserved, partial: promotion ? undefined : destination.partial,
      finish() { active(); repo.finishAcquisition(acquisitionId); },
    };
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
    } else if (copies) await durableStep(ctx, copies.prefix + ":cross-seed-copies", () => {
      active();
      dispatchVideoCopies(ctx.repo, scope, acquisitionId, copies.key);
    });
    run.emit(event, "publishing", message);
    const completeAt = source && savedCompletionTime(repo.torrent(source.ref.clientId, source.ref.nativeId)?.observation_json);
    let retained = false, withdrawn = false;
    await publishWhenVerified(ctx, {
      inventory, section: destination.section, timing: services.timing, assertActive: active,
      identity: { acquisitionId, versionId, configuration, items, ...(promotion && { promotion: promotion.fingerprint }) },
      isStaged: () => staged() === versionId, failure: destination.failure,
      async attempt(scan, pendingIsExpected) {
        const pending = staged();
        if ((wanted || guard) && pending !== undefined && pending !== versionId) return false;
        active();
        for (let retry = false; ; retry = true) {
          try {
            await assertVideoStorage(ctx.repo, roots.contentRoot);
            return await destination.apply({ targetId, versionId, batch, assertActive: active, guard, wanted,
              scan: scan || retry, pendingIsExpected, onReconcile: ms => recordViewLatency(ctx.repo, media, ms) });
          } catch (error) {
            if (promotion && error instanceof TvPromotionRejected) {
              promotion.retain(error.message);
              retained = true;
              return true;
            }
            if (!wanted || !(error instanceof TvDemandChanged)) throw error;
            // Recheck under lock. Changed nonempty coverage needs a fresh scan.
            withdrawn = ctx.repo.transaction(() => {
              active();
              if (wanted()?.length !== 0) return false;
              reconcileBatch(batch, { withdrawn: true });
              return true;
            });
            if (withdrawn) return true;
            if (retry) throw error;
          }
        }
      },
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
        source: { ref, offerKey, downloadId: intent?.downloadId }, copies: { prefix: "movie:attempt:" + attempt, key: offerKey } };
    },
  });
  async function reusableVersion(): Promise<Single | undefined> {
    const versionId = await durableStep(ctx, "movie:existing-version", () =>
      current || manual.manualOffer || manual.feedOffers ? null : bestReusableVersion(
        repo.publishedVersionsForMovie(run.movie.id).map(({ id, facts }) => ({ id, quality: evaluateVideoQuality(run.policy, facts) }))));
    if (versionId === null) return;
    run.active();
    repo.decision(acquisition.id, { reusedVersionId: versionId,
      importDecision: { reason: "An already published canonical version satisfies this target; no download needed" } });
    return { versionId, reused: true };
  }
  return { ...stages, reusableVersion };
}

function seasonGuard(run: TvRun, versionId: number, source: TvSource): TvPublicationGuard {
  let validated: TvSeasonSelection | undefined;
  return {
    expectedRevision: run.promotion!.revision,
    validate() {
      const current = run.promotionSelection();
      const candidate = run.repo.version(versionId);
      if (!current || candidate?.acquisitionId !== run.acquisition.id || !eligibleTvSeasonVersion(current, candidate))
        throw new TvPromotionRejected("TV season opt-in, scope, selection, or quality changed; existing episodes retained");
      validated = current;
    },
    async verifyRoster() {
      if (!validated || !await run.verifyRoster(validated)) return false;
      const { client } = run.services;
      const observed = await client.inspect(source.ref);
      if (observed.integrityError || !completeTvSource(source, observed))
        throw new TvPromotionRejected("TV season pack is no longer fully complete");
      try { await tvSourceFiles(source, client, run.settings.tv.managedRoot); }
      catch { throw new TvPromotionRejected("TV season pack files changed before promotion"); }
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
        proof: { source: parsed.data, prefix, root: settings.tv.managedRoot } };
    },
    project({ versionId, prefix, ref }) {
      const { files, facts } = repo.version(versionId)!;
      const metadata = facts as { source?: unknown; selectedOfferKey?: string };
      const source = tvSourceSchema.parse(metadata.source);
      return {
        event: prefix.replace(/^tv:attempt:/, "") + ":publishing",
        message: "Publishing an isolated TV view and verifying each episode in Plex",
        source: { ref, offerKey: source.offerKey }, copies: { prefix, key: metadata.selectedOfferKey ?? source.offerKey },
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
