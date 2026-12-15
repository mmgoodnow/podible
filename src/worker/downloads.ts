import { importVersion, receiveDownload, RejectedRelease } from "@podible/engine/acquisition";
import { bookImportStages } from "./imports";
import { bookDownloadClient, legacyBookSnapshot } from "../media/book-torrents";
import { downloadRemainingBytes } from "../media/download-lifecycle";
import { waitForTorrentCompletion } from "./media-completion";
import type { TorrentSnapshot } from "../media/torrent-client";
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

// Old download:poll checkpoints wrapped the snapshot and sometimes predate Transmission.
function decodeBookPoll(value: unknown, hash: string) {
  if (!value || typeof value !== "object" || !("issue" in value)) return;
  const receipt = value as { state: TorrentSnapshot | Parameters<typeof legacyBookSnapshot>[0];
    issue: { action: "continue" | "recover" } };
  const seen = "observedAt" in receipt.state ? receipt.state : legacyBookSnapshot(receipt.state, hash);
  return { seen, action: receipt.issue.action };
}

export async function processDownloadJob(ctx: WorkerContext, job: JobRow,
  progress?: { inspecting: boolean; assertWanted(): void; inspect(): void }): Promise<"done"> {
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
  });
  if (progress?.inspecting || ctx.repo.assets.findAssetByImportKey(`import:${job.id}`)) {
    await importVersion(stages, release);
    return "done";
  }
  progress?.assertWanted();
  const client = bookDownloadClient(ctx.repo, settings, ctx.bookTorrentClient, release.id);
  await receiveDownload({
    ...stages,
    async download(binding) {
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
        legacyPoll: value => decodeBookPoll(value, hash),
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
        progress?.inspect();
        return ctx.repo.bookReleases.setStatus(release.id, "downloaded");
      });
    },
  }, ctx.repo.bookTorrents.get(hash));
  return "done";
}
