import { continueTransfer, RejectedRelease } from "@podible/engine/acquisition";
import { bookImportStages } from "./imports";
import { bookDownloadClient, type BookTorrentBinding } from "../media/book-torrents";
import { downloadRemainingBytes } from "../media/download-lifecycle";
import { waitForTorrentCompletion } from "./media-completion";
import type { JobRow } from "../app-types";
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

export async function processDownloadJob(ctx: WorkerContext, job: JobRow,
  progress?: { inspecting: boolean; assertWanted(): void; inspect(binding: BookTorrentBinding | null): void; cancelled(): void }): Promise<"done"> {
  if (!job.release_id) {
    throw new Error("Download job missing release_id");
  }
  const release = ctx.repo.bookReleases.get(job.release_id);
  if (!release) {
    throw new Error(`Release ${job.release_id} not found`);
  }

  const settings = ctx.getSettings();
  const payload = job.payload_json ? (JSON.parse(job.payload_json) as DownloadJobPayload) : {};
  if (job.book_id !== release.book_id) throw new Error("Download job does not own this book");
  const active = () => assertWorkerActive(ctx);
  const hash = release.info_hash;
  if (payload.infoHash && payload.infoHash.toLowerCase() !== hash.toLowerCase())
    throw new Error("Download identity changed");
  const stages = bookImportStages(ctx, job, release, {
    preferAgentFirst: payload.preferAgentImport, manifestationId: payload.manifestationId,
    sequenceInManifestation: payload.sequenceInManifestation, repairReviewJobId: payload.repairReviewJobId,
    audioEditionRequestId: payload.audioEditionRequestId,
  },progress?.cancelled);
  const committed = ctx.repo.assets.findAssetByImportKey(`import:${job.id}`);
  if (!committed && !progress?.inspecting) progress?.assertWanted();
  const source = {key:String(release.id),infoHash:hash};
  await continueTransfer({
    ...stages,
    async download(binding) {
      const client = bookDownloadClient(ctx.repo, settings, ctx.bookTorrentClient, release.id);
      const stagnantSince = Date.parse(payload.telemetry?.stagnantSince ?? "");
      const resume = () => client.resumeDownload(hash, () => { active(); progress?.assertWanted(); });
      const { complete, seen: state } = await waitForTorrentCompletion(ctx, "download", {
        ref: { clientId: binding?.client_id ?? "legacy-rtorrent", nativeId: binding?.info_hash ?? hash },
        location: { rootId: binding?.root_id ?? "legacy", relativePath: binding?.relative_path ?? hash },
        observe: () => client.inspect(hash),
        onObservation: seen => {
          progress?.assertWanted();
          if (!seen.complete && ctx.repo.bookReleases.get(release.id)?.status === "snatched")
            ctx.repo.bookReleases.setStatus(release.id, "downloading");
          ctx.onAcquisitionChange?.();
        },
        resume,
        resumeWhenStable: binding ? resume : undefined,
        initialProgress: seen => Number.isFinite(stagnantSince) ? {
          lastBytes: payload.telemetry?.lastBytesDone ?? seen.bytesDone ?? -1,
          progressedAt: stagnantSince, startedAt: stagnantSince,
        } : undefined,
      });
      progress?.assertWanted();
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
