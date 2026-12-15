import { addIntent, transferIntent } from "./acquisition-state";
import path from "node:path";
import { attachDownload, pinRegistration } from "../worker/attach-download";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { randomUUID } from "node:crypto";
import { z } from "zod";
import { finishAttachedDownload } from "../worker/media-completion";
import { assertVideoStorage } from "../media/video-storage";
import { downloadDescriptor } from "../media/release-retrieval";
import { recoverMissingTorrentSource } from "../media/recovery-source";

import type { MovieRun } from "./acquisition-input";
import type { search } from "./acquisition-search";

export function transfer(run: MovieRun) {
  const {
    ctx, job, services, repo, acquisition, target, settings, roots, configuration, active,
    manual, initial, emit,
  } = run;
  const layout = { rootId: "movies", owner: "Podible Movies", contentRoot: roots.contentRoot,
    downloadRoot: path.join(settings.movies.managedRoot, "downloads") };
  type Resuming = z.infer<typeof addIntent> & { prefix: string };
  const attach = async (release: Evidence<ReturnType<typeof search>["select"]> | Resuming) => {
    const { attempt, prefix, offer } = release;
    const { metainfo, metadata } = await downloadDescriptor(ctx, "movie", prefix, release,
      current => services.fetchMetainfo(current), manual.manualOffer ? undefined : () => services.search(run.movie));
    active();
    if (!("cache" in release)) {
      const previous = run.excluded.find(offer.key,metadata.infoHash);
      if (previous) return new RejectedRelease(previous.reason,offer.key,metadata.infoHash);
    }
    if (!("cache" in release) && ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: metadata.infoHash })) {
      emit(`${attempt}:nuked-metainfo`, "replacing", "Torrent identity belongs to a confirmed defective release; trying another source");
      return new RejectedRelease("blocked", offer.key, metadata.infoHash);
    }
    if (metadata.size > (settings.movies.maximumReleaseBytes ?? Infinity)) {
      emit(`${attempt}:oversize`, "replacing", "Release exceeds the configured size limit; trying another release");
      return new RejectedRelease("oversize", offer.key, metadata.infoHash);
    }
    const registered = await attachDownload(ctx, {
      prefix, attempt, client: services.client, records: repo, layout,
      acquisitionId: acquisition.id, offerKey: offer.key, metainfo, metadata, assertActive: active,
      pinned:"cache" in release ? release.location : undefined,
      checkStorage: () => assertVideoStorage(ctx.repo, roots.contentRoot),
      currentMetainfo: () => ctx.repo.trackerAnnounces.currentMetainfo(offer.provider, metainfo),
      beforeAdd: location => {
        active();
        pinRegistration(ctx.repo, release, location, metainfo, metadata.infoHash, cache => {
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
    if (registered instanceof RejectedRelease) return registered;
    if ("promotionSkipped" in registered) throw new Error("Unexpected reuse requirement for a movie download");
    if ("noSpace" in registered) {
      emit(`${attempt}:disk-space`, "replacing", registered.noSpace);
      return new RejectedRelease("capacity", offer.key, metadata.infoHash, registered.noSpace);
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
      pollMs: services.timing?.pollMs,
    });
    if (!complete) {
      emit(
        `${attempt}:replacing`,
        "replacing",
        "Download stopped making progress; retained its data and looking for a different release",
      );
      return new RejectedRelease("stalled", offer.key, attachment.ref.nativeId);
    }
    return attachment;
  };

  return { layout, attach, download };
}
