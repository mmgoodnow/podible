import { continueTransfer, RejectedRelease } from "@podible/engine/acquisition";
import { bookImportStages } from "./imports";
import { bookDownloadClient, type BookTorrentBinding } from "../media/book-torrents";
import type { TorrentSnapshot } from "../media/torrent-client";
import { downloadRemainingBytes } from "../media/download-lifecycle";
import { waitForTorrentCompletion } from "./media-completion";
import type { JobRow, ReleaseRow } from "../app-types";
import { requestedForJob } from "./book-demand";
import { assertWorkerActive, type WorkerContext } from "./context";

type DownloadJobPayload = {
  infoHash?: string;
  preferAgentImport?: boolean;
  manifestationId?: number | null;
  sequenceInManifestation?: number | null;
  repairReviewJobId?: number;
  audioEditionRequestId?: number;
  telemetry?: {
    lastBytesDone?: number | null;
    stagnantSince?: string | null;
  };
};

export function bookDownloadAction(repo: WorkerContext["repo"], job: JobRow, release: ReleaseRow) {
  const action = repo.downloadAction(job);
  if (action !== null) return action;
  // A manual choice can join an automatic download after the lease was taken.
  const live = repo.getJob(job.id);
  if (!live || live.release_id !== release.id || live.book_id !== release.book_id)
    throw new Error("Missing download authorization");
  return !repo.requiresRequest(live) || requestedForJob(repo,job.id,release.book_id,release.media_type)
    ? "keep" : "cancel";
}

export class DownloadNotWanted extends Error {}

export function initialDownloadProgress(telemetry:DownloadJobPayload["telemetry"], seen:TorrentSnapshot) {
  const since = Date.parse(telemetry?.stagnantSince ?? "");
  if (Number.isFinite(since)) return {
    lastBytes:telemetry?.lastBytesDone ?? seen.bytesDone ?? -1, progressedAt:since, startedAt:since,
  };
}

export async function processDownloadJob(ctx: WorkerContext, job: JobRow,
  progress?: { inspecting: boolean; observe?():Promise<TorrentSnapshot>;
    inspect(binding: BookTorrentBinding | null): void; cancelled(): void }): Promise<"done"> {
  if (!job.release_id) {
    throw new Error("Download job missing release_id");
  }
  const release = ctx.repo.bookReleases.get(job.release_id);
  if (!release) {
    throw new Error(`Release ${job.release_id} not found`);
  }

  const settings = ctx.getSettings();
  const payload:DownloadJobPayload = {
    ...JSON.parse(job.payload_json ?? "{}"), ...ctx.repo.acquisitionParts?.requireDestination(job),
  };
  if (job.book_id !== release.book_id) throw new Error("Download job does not own this book");
  ctx.repo.bookChoice(job);
  const active = () => assertWorkerActive(ctx);
  const assertWanted = () => {
    if (bookDownloadAction(ctx.repo,job,release) !== "keep") throw new DownloadNotWanted("Download no longer requested");
  };
  const hash = release.info_hash;
  if (payload.infoHash && payload.infoHash.toLowerCase() !== hash.toLowerCase())
    throw new Error("Download identity changed");
  const stages = bookImportStages(ctx, job, release, {
    preferAgentFirst: payload.preferAgentImport, manifestationId: payload.manifestationId,
    sequenceInManifestation: payload.sequenceInManifestation, repairReviewJobId: payload.repairReviewJobId,
    audioEditionRequestId: payload.audioEditionRequestId,
  },progress?.cancelled,assertWanted);
  const committed = ctx.repo.assets.findAssetByProducer(job.id);
  if (!committed && progress) assertWanted();
  const source = {key:String(release.id),infoHash:hash};
  await continueTransfer({
    ...stages,
    async download(binding) {
      const client = bookDownloadClient(ctx.repo, settings, ctx.bookTorrentClient, release.id);
      const resume = () => client.resumeDownload(hash, () => { active(); if (progress) assertWanted(); });
      const { complete, seen: state } = await waitForTorrentCompletion(ctx, "download", {
        ref: { clientId: binding?.client_id ?? "legacy-rtorrent", nativeId: binding?.info_hash ?? hash },
        location: { rootId: binding?.root_id ?? "legacy", relativePath: binding?.relative_path ?? hash },
        observe: progress?.observe ?? (() => client.inspect(hash)),
        onObservation: seen => {
          if (progress) assertWanted();
          if (!seen.complete && ctx.repo.bookReleases.get(release.id)?.status === "snatched")
            ctx.repo.bookReleases.setStatus(release.id, "downloading");
          ctx.onAcquisitionChange?.();
        },
        // Historical rTorrent records are observable but not restartable.
        resume: binding ? resume : undefined,
        resumeWhenStable: binding ? resume : undefined,
        initialProgress: seen => initialDownloadProgress(payload.telemetry,seen),
      });
      if (progress) assertWanted();
      if (!state) throw new Error("Missing book download observation");
      if (!complete) return new RejectedRelease("stalled", String(release.id), hash,
        `Torrent stopped making progress; state=${state.state}; leftBytes=${downloadRemainingBytes(state)}`);
      return ctx.repo.transaction(() => {
        active();
        const current = ctx.repo.bookReleases.get(release.id);
        if (!current || current.info_hash !== hash || current.status === "imported")
          throw new Error("Download changed before inspection");
        progress?.inspect(binding);
        return ctx.repo.bookReleases.setStatus(release.id, "downloaded");
      });
    },
  }, {
    // A lost acknowledgement must finish the committed import, not replace
    // it. Book release IDs are local; match health by torrent, not by ID.
    isBlocked: () => !committed && ctx.repo.releaseHealth.isOfferBlocked({key:"",infoHash:hash}),
  }, committed || progress?.inspecting
    ? {...source,read:() => release}
    : {...source,attachment:ctx.repo.bookTorrents.get(hash)});
  return "done";
}
