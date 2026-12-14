import { addIntent, publicationIntent, readMovieIntake, transferIntent } from "./acquisition-state";
import { fileClaims, acceptCandidate } from "@podible/engine/rules";
import path from "node:path";
import { attachDownload, restoreDownload } from "../worker/attach-download";
import { acquire, receiveDownload, type Evidence } from "@podible/engine/acquisition";
import { promises as fs } from "node:fs";
import { randomUUID, createHash } from "node:crypto";
import { z } from "zod";
import type { JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import { publishWhenVerified, finishAttachedDownload } from "../worker/media-completion";
import { recordPublicationLatency, recordViewLatency, savedCompletionTime } from "../media/acquisition-latency";
import { assertVideoStorage, prepareVideoStorage } from "../media/video-storage";
import { adoptContentFile } from "../media/content-store";
import { inspectMetainfo } from "../media/metainfo";
import {
  assessVideoUpgrade,
  evaluateVideoQuality,
  videoQualityPolicySchema,
} from "@podible/video/quality";
import { factsFromVideoProbe } from "@podible/video/probe";
import { publishMovieVersion } from "./publication";
import { registrationReference, type ReleaseSearch } from "../media/offers";
import type { MovieServices, MovieFileCandidate } from "./operations";
import { readTransmissionIdentity } from "../media/managed-transmission";
import { providerStep } from "../worker/provider-step";
import { refreshFeedOffer } from "../media/feed-offers";
import { recoverMissingTorrentSource } from "../media/recovery-source";
import { assessConfirmedNukeReplacement } from "../media/release-health";
import { rememberSelectedCopies } from "../media/selected-copies";
import { dispatchVideoCopies } from "../media/reuse-dispatch";
import { inspectVideoMembers } from "../media/video-members";
import { playableVideoMember } from "@podible/video/containers";

export const movieAcquisitionPayloadSchema = z.object({
  acquisitionId: z.number().int().positive(),
});
export function movieRoots(root: string, serverViewRoot: string) {
  if (!path.isAbsolute(root) || !path.isAbsolute(serverViewRoot))
    throw new Error("Movie roots must be absolute paths");
  return {
    contentRoot: path.join(root, "objects"),
    viewRoot: path.join(root, "views", "plex", "movies"),
    serverViewRoot,
  };
}
export function movieConfigurationIdentity(ctx: WorkerContext): string {
  const settings = ctx.getSettings();
  return createHash("sha256")
    .update(
      JSON.stringify([
        settings.movies.managedRoot,
        ctx.movieServices?.client.id ??
          `transmission:${readTransmissionIdentity().id}`,
        settings.movies.plexUrl,
        settings.movies.plexSectionId,
        settings.movies.plexViewPath,
      ]),
    )
    .digest("hex");
}

export async function acquireMovie(
  ctx: WorkerContext,
  job: JobRow,
  services: MovieServices,
): Promise<"done"> {
  const payload = movieAcquisitionPayloadSchema.parse(
    JSON.parse(job.payload_json ?? "{}"),
  );
  const repo = ctx.repo.movies;
  const acquisition = repo.acquisition(payload.acquisitionId);
  const target = acquisition && repo.target(acquisition.target_id);
  const movie = target && repo.movie(target.movie_id);
  if (!acquisition || !target || !movie || acquisition.job_id !== job.id)
    throw new Error("Invalid movie acquisition identity");
  const settings = ctx.getSettings();
  const roots = movieRoots(
    settings.movies.managedRoot,
    settings.movies.plexViewPath,
  );
  const configuration = await durableStep(ctx, "movie:configuration", () =>
    movieConfigurationIdentity(ctx),
  );
  const active = () => {
    ctx.assertOperationActive?.();
    ctx.execution?.assertActive();
    if (movieConfigurationIdentity(ctx) !== configuration)
      throw new Error(
        "Movie storage/client configuration changed; start a new acquisition",
      );
    if (!repo.activeRequestCount(target.id))
      throw new Error("All requests for this target were withdrawn");
    if (ctx.repo.retention.get({ namespace: "movie-target", id: String(target.id) })?.desiredPresence === "evicted")
      throw new Error("Movie target is intentionally evicted; only an explicit re-request restores demand");
  };
  active();
  const { adding: savedAdd, transfer: savedTransfer, ...manual } = readMovieIntake(acquisition.decision_json) ?? {};
  const initial = await durableStep(ctx, "movie:target-snapshot", () => {
    const retry = new Set(ctx.repo.contentLoss.retryDownloads({ namespace: "movie-target", id: String(target.id) }).map(d => d.offer_key));
    return {
    policy: JSON.parse(target.policy_json),
    // Pin the branch: old runs still visit their original journal checkpoints.
    resume: manual.publication ?? null,
    transfer: savedTransfer ?? null,
    adding: savedAdd ?? null,
    current: target.active_version_id
      ? repo.version(target.active_version_id)!.facts
      : null,
    currentVersionId: target.active_version_id,
    priorKeys: repo.downloads(target.id).map((download) => download.offer_key).filter(key => !retry.has(key)),
    lossRecoveryKeys: [...retry],
  }; });
  const policy = videoQualityPolicySchema.parse(initial.policy);
  const current = initial.current;
  const replacingNukedCurrent = () => Boolean(current &&
    ctx.repo.releaseHealth.currentMovieNuke(target.id)?.versionId ===
      (initial.currentVersionId ?? target.active_version_id));
  const improvesOrRepairs = (facts: Parameters<typeof evaluateVideoQuality>[1]) => !current ||
    (replacingNukedCurrent()
      ? assessConfirmedNukeReplacement(policy, current, facts).allowed
      : assessVideoUpgrade(policy, current, facts).upgrade);
  await durableStep(ctx, "movie:storage", async () => {
    active();
    await prepareVideoStorage(ctx.repo, roots.contentRoot);
  });
  await assertVideoStorage(ctx.repo, roots.contentRoot);
  const emit = (
    key: string,
    stage: Parameters<typeof repo.event>[3],
    message: string,
  ) => {
    active();
    repo.event(
      target.id,
      acquisition.id,
      `acquisition:${acquisition.id}:${key}`,
      stage,
      message,
    );
    ctx.onAcquisitionChange?.();
  };
  const publish = async (versionId: number, prefix: string, eventKey: string, completeAt?: string | null) => {
    const onReconcile = (ms: number) => recordViewLatency(ctx.repo, "movie", ms);
    await publishWhenVerified(ctx, prefix, {
      section: settings.movies.plexSectionId, timing: services.timing, assertActive: active,
      isStaged: () => repo.publications().some(entry => entry.target_id === target.id && entry.version_id === versionId),
      failure: "Plex did not verify the published movie; previous version retained",
      async attempt(scan, pendingIsExpected) {
        await assertVideoStorage(ctx.repo, roots.contentRoot);
        return publishMovieVersion({ repo, roots, library: services.library, targetId: target.id, versionId,
          assertActive: active, scan, pendingIsExpected, onReconcile });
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
  const publishImport = async (versionId: number, attempt: number, offerKey: string,
      ref: { clientId: string; nativeId: string }) => {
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
    await publish(versionId, prefix, `${attempt}:publish`, savedCompletionTime(repo.torrent(ref.clientId, ref.nativeId)?.observation_json));
    await durableStep(ctx, "movie:finish", () => {
      active();
      repo.finishAcquisition(acquisition.id);
    });
    ctx.onAcquisitionChange?.();
    return "done" as const;
  };
  if (initial.resume) {
    const intent = publicationIntent.parse(initial.resume);
    const download = repo.downloads(target.id, acquisition.id).find(d => d.id === intent.downloadId);
    if (intent.jobId !== job.id || intent.acquisitionId !== acquisition.id || intent.targetId !== target.id ||
        intent.configuration !== configuration || repo.importedVersion(acquisition.id) !== intent.versionId ||
        !download || download.client_id !== services.client.id ||
        (target.revision !== intent.revision && target.active_version_id !== intent.versionId))
      throw new Error("Movie publication no longer matches its saved import");
    await checkFiles(intent.versionId);
    active();
    ctx.repo.releaseHealth.bindMovieVersionSource(intent.versionId, download.id);
    return publishImport(intent.versionId, intent.attempt, intent.offerKey,
      { clientId: download.client_id, nativeId: download.native_id });
  }
  const reusable = await durableStep(ctx, "movie:existing-version", () => {
    if (initial.transfer || initial.adding || current || manual?.manualOffer || manual?.feedOffers) return null;
    const candidates = repo.publishedVersionsForMovie(movie.id).map(version => ({
      id: version.id, quality: evaluateVideoQuality(policy, version.facts),
    })).filter(candidate => candidate.quality.eligibility === "eligible");
    candidates.sort((a, b) => (b.quality.tier! - a.quality.tier!) ||
      b.quality.preferenceScore - a.quality.preferenceScore || a.id - b.id);
    return candidates[0]?.id ?? null;
  });
  if (reusable !== null) {
    active();
    await checkFiles(reusable);
    active();
    repo.decision(acquisition.id, { reusedVersionId: reusable,
      importDecision: { reason: "An already published canonical version satisfies this target; no download needed" } });
    emit("existing:publish", "publishing", "Adding the existing matching version to this target; no new download");
    await publish(reusable, "movie:existing", "existing:publish");
    await durableStep(ctx, "movie:finish", () => { active(); repo.finishAcquisition(acquisition.id); });
    ctx.onAcquisitionChange?.();
    return "done";
  }
  const priorKeys = new Set(initial.priorKeys);
  const excluded = new Set<string>();
  let capacityProblem: string | undefined;
  let feedDownloadFailed = false;

  const select = async (attempt: number) => {
    const prefix = `movie:attempt:${attempt}`;
    const useFeed = Boolean(
      manual?.feedOffers &&
        (!feedDownloadFailed ||
          manual.feedOffers.some((offer) => !excluded.has(offer.key))),
    );
    emit(
      `${attempt}:search`,
      useFeed ? "selecting" : "searching",
      useFeed
        ? "Considering releases received from indexer feeds"
        : feedDownloadFailed
          ? "Searching for a replacement after a failed feed download"
          : attempt
            ? "Searching for another release; previous downloads are retained"
            : "Searching movie releases",
    );
    const { offer, selection, selectedInfoHash } = await (async () => {
      for (let wave = 0; ; wave++) {
        const phase = wave ? `${prefix}:indexer-wave:${wave}` : prefix;
        const search = await providerStep<ReleaseSearch>(
          ctx,
          `${phase}:search`,
          async () =>
            useFeed && manual?.feedOffers
              ? { offers: manual.feedOffers, warnings: [] }
              : attempt === 0 && manual?.manualOffer
                ? { offers: [manual.manualOffer], warnings: [] }
                : services.search(movie),
        );
        const candidates = search.offers
          .map((offer) => refreshFeedOffer(ctx.repo, "movie", offer))
          .filter(
            (offer) =>
              !excluded.has(offer.key) &&
              !ctx.repo.releaseHealth.isOfferBlocked(offer) &&
              (!priorKeys.has(offer.key) ||
                manual?.manualOffer?.key === offer.key),
          )
          .filter(
            (offer) =>
              offer.sizeBytes === null ||
              offer.sizeBytes <= (settings.movies.maximumReleaseBytes ?? Infinity),
          );
        if (
          attempt === 0 &&
          manual?.manualOffer &&
          !ctx.repo.releaseHealth.isOfferBlocked(manual.manualOffer) &&
          !candidates.some((offer) => offer.key === manual.manualOffer!.key)
        )
          candidates.push(manual.manualOffer);
        emit(
          `${attempt}:select`,
          "selecting",
          "Checking movie identity, cut and quality",
        );
        const repairVersion = replacingNukedCurrent()
          ? (initial.currentVersionId ?? target.active_version_id) : null;
        const selection = await durableStep(
          ctx,
          `${phase}:select${repairVersion === null ? "" : `:nuke:${repairVersion}`}`,
          async () => {
            const selected = await services.decider.select({
              movie,
              policy,
              offers: candidates.map((offer) =>
                refreshFeedOffer(ctx.repo, "movie", offer),
              ),
              // Equal quality may repair a trusted nuke; local gates still prohibit downgrades.
              current: repairVersion === null ? current : null,
              allowDecisions: attempt === 0 && wave === 0 && repairVersion === null && !useFeed && !manual?.manualOffer &&
                candidates.length === search.offers.length && !search.deferred?.length && !search.warnings.length,
            });
            if (
              manual?.manualOffer &&
              attempt === 0 &&
              selected.offerKey !== manual.manualOffer.key
            )
              throw new Error(
                "The selected manual release did not pass semantic review",
              );
            if (
              selected.offerKey &&
              !candidates.some((offer) => offer.key === selected.offerKey)
            )
              throw new Error("Selection references an unknown release");
            if (selected.offerKey) {
              active();
              const selectedOffer = candidates.find(offer => offer.key === selected.offerKey)!;
              const copies = (selected.matchingOffers ?? []).map(copy => {
                const known = candidates.find(offer => offer.key === copy.key);
                if (!known) throw new Error("Selection copy references an unknown release");
                return known;
              });
              rememberSelectedCopies(ctx.repo, { media: "movie", targetId: target.id }, acquisition.id, selectedOffer, copies);
            }
            repo.decision(acquisition.id, {
              ...manual,
              selection: selected,
              attempt,
            });
            return selected;
          },
        );
        // A report arriving during selection invalidates the old "no upgrade" decision.
        if (!selection.offerKey && repairVersion === null && replacingNukedCurrent())
          continue;
        const offer = candidates.find(
          (entry) => entry.key === selection.offerKey,
        );
        if (!offer && search.deferred?.length) {
          active();
          const retryAt = Math.min(
            ...search.deferred
              .map((source) => Date.parse(source.retryAt))
              .filter(Number.isFinite),
          );
          const delay = Math.max(
            1000,
            Math.min(3_600_000, retryAt - Date.now() || 60_000),
          );
          emit(
            `${attempt}:waiting-indexers:${wave}`,
            "searching",
            `Waiting for deferred indexers: ${search.deferred.map((source) => source.provider).join(", ")}`,
          );
          ctx.deferProvider?.(delay);
          if (ctx.execution)
            await ctx.execution.sleep(`${phase}:wait-indexers`, delay);
          else {
            if (wave >= 2)
              throw new Error("Indexer retry requires durable execution");
            await Bun.sleep(delay);
          }
          continue;
        }
        return { offer, selection, selectedInfoHash: search.offers.find((entry) => entry.key === selection.offerKey)?.infoHash ?? offer?.infoHash ?? null };
      }
    })();
    if (selection.offerKey && ctx.repo.releaseHealth.isOfferBlocked({ key: selection.offerKey, infoHash: selectedInfoHash })) {
      excluded.add(selection.offerKey);
      emit(`${attempt}:nuked-selection`, "replacing", "Confirmed defective release excluded; looking for another source");
      return "retry" as const;
    }
    if (!offer) {
      emit(
        "blocked",
        current ? "retained" : capacityProblem ? "blocked" : "waiting",
        capacityProblem ?? (current ? selection.reason : "No matching release has been found yet. Watching incoming indexer releases automatically."),
      );
      await durableStep(ctx, "movie:finish-no-candidate", () =>
        repo.finishAcquisition(acquisition.id),
      );
      return "done" as const;
    }
    const provisional = evaluateVideoQuality(policy, selection.facts);
    if (!acceptCandidate("release", {
      eligibility: provisional.eligibility,
      improvesOrRepairs: () => improvesOrRepairs(selection.facts),
    })) {
      excluded.add(offer.key);
      emit(
        `${attempt}:reject`,
        "retained",
        provisional.reasons.join("; ") ||
          "Release does not improve the current version",
      );
      return "retry" as const;
    }
    return { attempt, prefix, offer, selection };
  };

  const layout = { rootId: "movies", owner: "Podible Movies", contentRoot: roots.contentRoot,
    downloadRoot: path.join(settings.movies.managedRoot, "downloads") };
  type Resuming = z.infer<typeof addIntent> & { prefix: string };
  const attach = async (release: Evidence<typeof select> | Resuming) => {
    const { attempt, prefix, offer } = release;
    const encoded = "cache" in release
      ? ctx.repo.registrationCache.resolve(release.cache, release.offer.provider)
      : await providerStep(ctx, `${prefix}:metainfo`, async () => {
          const current = refreshFeedOffer(ctx.repo, "movie", release.offer);
          return Buffer.from(await services.fetchMetainfo(current)).toString("base64");
        });
    const metainfo = typeof encoded === "string" ? Buffer.from(encoded, "base64") : encoded;
    const metadata = inspectMetainfo(metainfo);
    active();
    if (ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: metadata.infoHash })) {
      excluded.add(offer.key);
      emit(`${attempt}:nuked-metainfo`, "replacing", "Torrent identity belongs to a confirmed defective release; trying another source");
      return "retry" as const;
    }
    if (metadata.size > (settings.movies.maximumReleaseBytes ?? Infinity)) {
      excluded.add(offer.key);
      emit(`${attempt}:oversize`, "replacing", "Release exceeds the configured size limit; trying another release");
      return "retry" as const;
    }
    const registered = await attachDownload(ctx, {
      prefix, attempt, client: services.client, records: repo, layout,
      acquisitionId: acquisition.id, offerKey: offer.key, metainfo, metadata, assertActive: active,
      checkStorage: () => assertVideoStorage(ctx.repo, roots.contentRoot),
      currentMetainfo: () => ctx.repo.trackerAnnounces.currentMetainfo(offer.provider, metainfo),
      beforeAdd: location => {
        if ("cache" in release) {
          if (location.rootId !== release.location.rootId || location.relativePath !== release.location.relativePath)
            throw new Error("Movie registration moved before reconciliation");
          return;
        }
        active();
        ctx.repo.transaction(() => {
          const cache = registrationReference(ctx.repo, release.offer, metainfo, metadata.infoHash);
          const adding = addIntent.parse({ v: 1, jobId: job.id, acquisitionId: acquisition.id, targetId: target.id,
            revision: target.revision, configuration, clientId: services.client.id, location, cache,
            attempt, offer, selection: release.selection });
          repo.decision(acquisition.id, { ...manual, attempt, selection: release.selection, adding });
        });
      },
      recordPick: (_ref, location, downloadId) => {
        ctx.repo.releaseInbox.recordPick(offer.inboxId, "movie", target.id, acquisition.reason);
        const transfer = transferIntent.parse({ v: 1, jobId: job.id, acquisitionId: acquisition.id,
          targetId: target.id, downloadId, configuration, revision: target.revision, attempt, fileId: randomUUID(),
          shared: repo.hasOtherUnfinishedDownload(downloadId, acquisition.id), location, offer,
          selection: release.selection, metadata });
        repo.decision(acquisition.id, { ...manual, attempt, selection: release.selection, transfer });
      },
    });
    if ("promotionSkipped" in registered) throw new Error("Unexpected reuse requirement for a movie download");
    if ("noSpace" in registered) {
      capacityProblem = registered.noSpace;
      excluded.add(offer.key);
      emit(`${attempt}:disk-space`, "replacing", registered.noSpace);
      return "retry" as const;
    }
    return { attempt, prefix, offer, selection: release.selection, ...registered, metadata };
  };

  type Attachment = Omit<Evidence<typeof attach>, "offer"> & { offer: { key: string; title: string } };
  const download = async (attachment: Attachment) => {
    const { offer, attempt, prefix, sourceRoot, control, metadata } = attachment;
    if (initial.lossRecoveryKeys?.includes(offer.key))
      await recoverMissingTorrentSource({ ctx, client: services.client, claim: control, sourceRoot, metadata, prefix });
    emit(`${attempt}:download`, "downloading", `Downloading ${offer.title}`);
    const complete = await finishAttachedDownload(ctx, prefix, {
      client: services.client, claim: control, contentRoot: roots.contentRoot, sourceRoot,
      shared: attachment.shared, stallStep: "stall", stallMs: services.timing?.stallMs,
      pollMs: services.timing?.pollMs ?? Math.max(5000, settings.polling.rtorrentMs),
    });
    if (!complete) {
      feedDownloadFailed = Boolean(manual?.feedOffers);
      excluded.add(offer.key);
      emit(
        `${attempt}:replacing`,
        "replacing",
        "Download stopped making progress; retained its data and looking for a different release",
      );
      return "retry" as const;
    }
    return attachment;
  };

  const inspect = async (source: Evidence<typeof download>) => {
    const { attempt, prefix, ref, sourceRoot, metadata, offer, selection } = source;
    emit(
      `${attempt}:verify`,
      "verifying",
      "Probing completed media and checking the selected movie",
    );
    const files = await durableStep(ctx, `${prefix}:probe`, async () => {
      const clientFiles = await services.client.files(ref);
      await inspectVideoMembers({ managedRoot: settings.movies.managedRoot, sourceRoot,
        files: clientFiles, manifest: metadata.files });
      const result: MovieFileCandidate[] = [];
      for (const file of clientFiles) {
        const expected = metadata.files[file.index]!;
        if (!playableVideoMember(path.extname(file.path))) continue;
        active();
        try {
          result.push({
            index: file.index,
            name: expected.path,
            sizeBytes: expected.size,
            probe: await services.probe(file.path),
          });
        } catch {
          /* A bad sample must not prevent inspecting the main movie. */
        }
      }
      return result;
    });
    const inspected = await durableStep(ctx, `${prefix}:inspect`, async () => {
      const result = await services.decider.inspect({
        movie,
        policy,
        offer,
        files,
        selection,
        allowDecisions: attempt === 0 && !current && !manual?.manualOffer && !replacingNukedCurrent() &&
          metadata.files.filter(file => playableVideoMember(file.path)).length === 1,
      });
      active();
      repo.decision(acquisition.id, {
        ...manual,
        selection,
        transfer: readMovieIntake(repo.acquisition(acquisition.id)!.decision_json)?.transfer,
        importDecision: result,
        attempt,
      });
      return result;
    });
    if (!files.some(file => file.index === inspected.fileIndex)) {
      feedDownloadFailed = Boolean(manual?.feedOffers);
      excluded.add(offer.key);
      emit(
        `${attempt}:invalid-content`,
        "replacing",
        inspected.reason || "No verified main movie in this release",
      );
      return "retry" as const;
    }
    const item = { media: "movie", id: movie.id };
    const chosen = fileClaims([item], files, file => file.index)(inspected.fileIndex!, [item]);
    const facts = factsFromVideoProbe(chosen.probe, inspected.facts);
    const assessed = evaluateVideoQuality(policy, facts);
    if (!acceptCandidate("imported", {
      eligibility: assessed.eligibility, improvesOrRepairs: () => improvesOrRepairs(facts),
      blocked: ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: metadata.infoHash }),
    })) {
      if (assessed.eligibility !== "eligible")
        feedDownloadFailed = Boolean(manual?.feedOffers);
      excluded.add(offer.key);
      emit(
        `${attempt}:invalid-quality`,
        "retained",
        assessed.reasons.join("; ") ||
          "Probed release is not an improvement; kept the current movie",
      );
      return "retry" as const;
    }
    return { prefix, attempt, ref, sourceRoot, chosen, facts, offer, downloadId: source.control.downloadId };
  };

  const claim = async (inspection: Evidence<typeof inspect>) => {
    const { prefix, attempt, ref, sourceRoot, chosen, facts, offer, downloadId } = inspection;
    const fileIdentity = await durableStep(ctx, `${prefix}:file-identity`, () => {
      const receipt = readMovieIntake(repo.acquisition(acquisition.id)!.decision_json)?.transfer;
      return receipt?.downloadId === downloadId ? receipt.fileId : randomUUID();
    });
    const content = await durableStep(ctx, `${prefix}:adopt`, async () => {
      active();
      await assertVideoStorage(ctx.repo, roots.contentRoot);
      const file = (await services.client.files(ref)).find(
        (entry) => entry.index === chosen.index,
      );
      if (!file) throw new Error("Selected client file disappeared");
      return adoptContentFile({
        contentRoot: roots.contentRoot,
        sourceRoot,
        sourcePath: file.path,
        fileId: fileIdentity,
        expectedSize: chosen.sizeBytes,
        assertActive: active,
      });
    });
    const versionId = await durableStep(ctx, `${prefix}:version`, () => {
      active();
      return ctx.repo.transaction(() => {
        const versionId = repo.recordVersion(acquisition.id, facts, [
          { ...content, probe: chosen.probe },
        ]);
        if (!repo.version(versionId)?.files.some((file) => file.id === content.id))
          throw new Error("Movie version belongs to another import attempt; source identity was not changed");
        ctx.repo.releaseHealth.bindMovieVersionSource(versionId, downloadId);
        const publication = publicationIntent.parse({ v: 1, jobId: job.id, acquisitionId: acquisition.id,
          targetId: target.id, versionId, downloadId, offerKey: offer.key, configuration, attempt, revision: target.revision });
        const decision = repo.acquisition(acquisition.id)!.decision_json;
        repo.decision(acquisition.id, { ...JSON.parse(decision ?? "{}"), transfer: undefined, publication });
        return versionId;
      });
    });
    return { prefix, attempt, ref, versionId, offer };
  };

  const stages = {
    items: [{ media: "movie" as const, id: movie.id }], assertActive: active, download, inspect, claim,
    publish: ({ attempt, ref, versionId, offer }: Evidence<typeof claim>) => publishImport(versionId, attempt, offer.key, ref),
  };
  const adding = initial.adding;
  if (adding) {
    if (adding.jobId !== job.id || adding.acquisitionId !== acquisition.id || adding.targetId !== target.id ||
        adding.clientId !== services.client.id || adding.configuration !== configuration || adding.revision !== target.revision)
      throw new Error("Movie registration no longer matches its request");
    const attached = await attach({ ...adding, prefix: `movie:attempt:${adding.attempt}` });
    if (attached === "retry") throw new Error("Cannot reconcile pending movie registration");
    if (await receiveDownload(stages, attached) === "done") return "done";
    excluded.add(adding.offer.key);
  }
  const pending = initial.transfer;
  if (pending) {
    if (pending.configuration !== configuration || pending.revision !== target.revision ||
        pending.jobId !== job.id || pending.acquisitionId !== acquisition.id || pending.targetId !== target.id)
      throw new Error("Movie transfer no longer matches its request");
    const { attempt, metadata, selection, offer } = pending;
    const attachment = await restoreDownload({
      records: repo, client: services.client, layout, acquisitionId: acquisition.id, assertActive: active,
      linked: () => repo.downloads(target.id, acquisition.id), downloadId: pending.downloadId,
      location: pending.location, infoHash: metadata.infoHash, shared: pending.shared,
    });
    if (!ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: metadata.infoHash })) {
      const outcome = await receiveDownload(stages, {
        ...attachment, attempt, metadata, selection, offer, prefix: `movie:attempt:${attempt}`,
      });
      if (outcome === "done") return "done";
    }
    excluded.add(offer.key);
  }

  return acquire({
    ...stages,
    attempts: [0, 1, 2].slice((pending?.attempt ?? adding?.attempt ?? -1) + 1), select, attach,
    async exhausted() {
      emit(
        "blocked",
        current ? "retained" : "blocked",
        capacityProblem ?? "Acquisition attempts exhausted; inspect releases or retry to search again",
      );
      await durableStep(ctx, "movie:finish-exhausted", () =>
        repo.finishAcquisition(acquisition.id),
      );
      return "done";
    },
  });
}
