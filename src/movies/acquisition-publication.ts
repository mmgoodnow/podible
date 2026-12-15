import path from "node:path";
import { promises as fs } from "node:fs";
import { durableStep } from "../worker/context";
import { publishWhenVerified } from "../worker/media-completion";
import { recordPublicationLatency, recordViewLatency, savedCompletionTime } from "../media/acquisition-latency";
import { assertVideoStorage } from "../media/video-storage";
import { evaluateVideoQuality } from "@podible/video/quality";
import { publishMovieVersion } from "./publication";
import { dispatchVideoCopies } from "../media/reuse-dispatch";

import type { MovieRun } from "./acquisition-input";
import type { TorrentRef } from "../media/torrent-client";

type Version = {versionId: number} & (
  {attempt:number; offerKey:string; ref:TorrentRef} | {reused:true}
);

export function bestReusableVersion(candidates: { id: number; quality: ReturnType<typeof evaluateVideoQuality> }[]) {
  const eligible = candidates.filter(candidate => candidate.quality.eligibility === "eligible");
  eligible.sort((a, b) => (b.quality.tier! - a.quality.tier!) ||
    b.quality.preferenceScore - a.quality.preferenceScore || a.id - b.id);
  return eligible[0]?.id ?? null;
}

export function publication(run: MovieRun) {
  const {
    ctx, job, services, repo, acquisition, target, movie, settings, roots, configuration,
    active, manual, pinned, policy, current, emit,
  } = run;
  const publishToLibrary = async (versionId: number, eventKey: string, completeAt?: string | null) => {
    const onReconcile = (ms: number) => recordViewLatency(ctx.repo, "movie", ms);
    await publishWhenVerified(ctx, {
      identity: { acquisitionId: acquisition.id, versionId, configuration, items: [target.id] },
      section: settings.movies.plexSectionId, timing: services.timing, assertActive: active,
      isStaged: () => repo.publications().some(entry => entry.target_id === target.id && entry.version_id === versionId),
      failure: "Plex did not verify the published movie; previous version retained",
      async attempt(scan, pendingIsExpected) {
        await assertVideoStorage(ctx.repo, roots.contentRoot);
        return publishMovieVersion({ repo, roots, library: services.library, targetId: target.id, versionId,
          batch: { scope:["movie:" + target.id], finish() { active(); repo.finishAcquisition(acquisition.id); } },
          publisherId: acquisition.id, assertActive: active, scan, pendingIsExpected, onReconcile });
      },
    });
    recordPublicationLatency(ctx.repo, { media: "movie", acquisitionId: acquisition.id, queuedAt: acquisition.created_at,
      completeAt, publishingEvent: `acquisition:${acquisition.id}:${eventKey}`,
      publicationEvent: `published:${target.id}:${versionId}` });
  };
  const checkFiles = async (versionId: number) => {
    const version = repo.version(versionId);
    if (!version?.files.length) throw new Error("Reusable movie version disappeared");
    for (const file of version.files) {
      const canonical = path.resolve(roots.contentRoot, file.relativePath);
      if (!canonical.startsWith(`${path.resolve(roots.contentRoot)}${path.sep}`) || await fs.realpath(canonical) !== canonical)
        throw new Error("Reusable movie content escaped its canonical root");
      const stat = await fs.lstat(canonical);
      if (!stat.isFile() || stat.isSymbolicLink() || stat.size !== file.sizeBytes)
        throw new Error("Reusable movie content no longer matches its recorded file");
    }
  };
  const publish = async (version: Version) => {
    if ("reused" in version) {
      emit("existing:publish", "publishing", "Adding the existing matching version to this target; no new download");
      await publishToLibrary(version.versionId, "existing:publish");
      ctx.onAcquisitionChange?.();
      return "done" as const;
    }
    const { versionId, attempt, offerKey, ref } = version;
    const prefix = `movie:attempt:${attempt}`;
    await durableStep(ctx, `${prefix}:cross-seed-copies`, () => {
      active();
      dispatchVideoCopies(ctx.repo, { media: "movie", targetId: target.id }, acquisition.id, offerKey);
    });
    emit(
      `${attempt}:publish`,
      "publishing",
      "Publishing to Plex; the previous version stays available until verification",
    );
    await publishToLibrary(versionId, `${attempt}:publish`, savedCompletionTime(repo.torrent(ref.clientId, ref.nativeId)?.observation_json));
    ctx.onAcquisitionChange?.();
    return "done" as const;
  };
  async function stagedVersion(): Promise<Version | undefined> {
    const staged = repo.publications().find(row => row.target_id === target.id);
    if (staged && (repo.publicationAcquisitionId(target.id) !== acquisition.id ||
        staged.version_id !== (pinned.publication?.versionId ?? pinned.reusedVersionId)))
      throw new Error("Movie publication no longer matches its saved import");
    if (pinned.publication) {
      const intent = pinned.publication;
      const download = repo.downloads(target.id, acquisition.id).find(d => d.id === intent.downloadId);
      if (intent.jobId !== job.id || intent.acquisitionId !== acquisition.id || intent.targetId !== target.id ||
          intent.configuration !== configuration || repo.importedVersion(acquisition.id) !== intent.versionId ||
          !download || download.client_id !== services.client.id ||
          (target.revision !== intent.revision && target.active_version_id !== intent.versionId))
        throw new Error("Movie publication no longer matches its saved import");
      await checkFiles(intent.versionId);
      active();
      ctx.repo.releaseHealth.bindMovieVersionSource(intent.versionId, download.id, intent.offerKey);
      return { versionId:intent.versionId, attempt:intent.attempt, offerKey:intent.offerKey,
        ref:{clientId:download.client_id,nativeId:download.native_id} };
    }
    if (staged) {
      await checkFiles(staged.version_id);
      return {versionId:staged.version_id, reused:true};
    }
    if (ctx.publicationWait?.pending) {
      // The worker can stop between recording the intent and staging the links.
      if (current || !pinned.reusedVersionId) throw new Error("Missing saved movie publication");
      await checkFiles(pinned.reusedVersionId);
      return {versionId:pinned.reusedVersionId, reused:true};
    }
  }
  async function reusableVersion(): Promise<Version | undefined> {
    const reusable = await durableStep(ctx, "movie:existing-version", () => {
      if (current || manual.manualOffer || manual.feedOffers) return null;
      const candidates = repo.publishedVersionsForMovie(movie.id).map(version => ({
        id: version.id, quality: evaluateVideoQuality(policy, version.facts),
      }));
      return bestReusableVersion(candidates);
    });
    if (reusable !== null) {
      active();
      await checkFiles(reusable);
      active();
      repo.decision(acquisition.id, { reusedVersionId: reusable,
        importDecision: { reason: "An already published canonical version satisfies this target; no download needed" } });
      return {versionId:reusable, reused:true};
    }
  }
  return { publish, stagedVersion, reusableVersion };
}
