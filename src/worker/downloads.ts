import { bookJobs } from "../media/formats";
import { receiveDownload } from "@podible/engine/acquisition";
import { bookDownloadClient, legacyBookSnapshot } from "../media/book-torrents";
import { downloadRemainingBytes, downloadPollDecision, downloadRecovery } from "../media/download-lifecycle";
import { waitForTorrentCompletion } from "./media-completion";
import type { TorrentSnapshot } from "../media/torrent-client";
import type { JobRow, MediaType } from "../app-types";
import { durableStep, type WorkerContext } from "./context";
import { recordAudioEditionPart } from "../library/audio-editions";

const FAST_POLL_MS = 500;
const EBOOK_MAX_POLL_MS = 1_000;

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

function logMessage(ctx: WorkerContext, message: string): void {
  if (ctx.onLog) {
    ctx.onLog(message);
    return;
  }
  console.log(message);
}

// Old download:poll checkpoints wrapped the snapshot and sometimes predate Transmission.
function decodeBookPoll(value: unknown, hash: string) {
  if (!value || typeof value !== "object" || !("issue" in value)) return;
  const receipt = value as { state: TorrentSnapshot | Parameters<typeof legacyBookSnapshot>[0];
    issue: { action: "continue" | "recover" } };
  const seen = "observedAt" in receipt.state ? receipt.state : legacyBookSnapshot(receipt.state, hash);
  return { seen, action: receipt.issue.action };
}

export function selectDownloadPollMs(state: TorrentSnapshot, configuredPollMs: number): number {
  return downloadPollDecision(state, configuredPollMs).pollMs;
}

export function pollMsForMedia(mediaType: MediaType, configuredPollMs: number): number {
  const normalized = Math.max(FAST_POLL_MS, Math.trunc(configuredPollMs || 5000));
  if (mediaType === "ebook") {
    return Math.min(normalized, EBOOK_MAX_POLL_MS);
  }
  return normalized;
}

export async function processDownloadJob(ctx: WorkerContext, job: JobRow,
  onCommit?: (handoff: () => void) => void): Promise<"done"> {
  if (!job.release_id) {
    throw new Error("Download job missing release_id");
  }
  const release = ctx.repo.bookReleases.get(job.release_id);
  if (!release) {
    throw new Error(`Release ${job.release_id} not found`);
  }

  const settings = ctx.getSettings();
  const payload = job.payload_json ? (JSON.parse(job.payload_json) as DownloadJobPayload) : {};
  const client = bookDownloadClient(ctx.repo, settings, ctx.bookTorrentClient);

  const active = ctx.assertOperationActive ?? (() => ctx.execution?.assertActive());
  const hash = release.info_hash;
  const outcome = await receiveDownload({
    items: [{ media: release.media_type, id: release.book_id }],
    assertActive: active,
    async download(binding) {
      const stagnantSince = Date.parse(payload.telemetry?.stagnantSince ?? "");
      const resume = () => client.resumeDownload(hash, active);
      const { complete, seen: state } = await waitForTorrentCompletion(ctx, "download", {
        ref: { clientId: binding?.client_id ?? "legacy-rtorrent", nativeId: binding?.info_hash ?? hash },
        location: { rootId: binding?.root_id ?? "legacy", relativePath: binding?.relative_path ?? hash },
        observe: () => client.inspect(hash),
        onObservation: seen => {
          if (!seen.complete) ctx.repo.bookReleases.setStatus(release.id, "downloading", null);
          ctx.onAcquisitionChange?.();
        },
        resume,
        resumeWhenStable: binding ? resume : undefined,
        initialProgress: seen => Number.isFinite(stagnantSince) ? {
          lastBytes: payload.telemetry?.lastBytesDone ?? seen.bytesDone ?? -1,
          progressedAt: stagnantSince, startedAt: stagnantSince,
        } : undefined,
        legacyPoll: value => decodeBookPoll(value, hash),
        pollMs: seen => selectDownloadPollMs(seen, pollMsForMedia(release.media_type, settings.polling.rtorrentMs)),
      });
      if (!state) throw new Error("Missing book download observation");
      if (!complete) {
        const recovery = downloadRecovery(state, {
          attachment: "observe", exactEdition: payload.audioEditionRequestId !== undefined,
        });
        const action = recovery === "replace" ? "queuing forced reacquire" : "requested edition retained";
        const error = `Torrent stopped making progress; ${action}; state=${state.state}; leftBytes=${downloadRemainingBytes(state)}`;
        await durableStep(ctx, "download:recover", () =>
          ctx.repo.transaction(() => {
            ctx.repo.bookReleases.setStatus(release.id, "failed", error);
            if (recovery === "retain") {
              // A generic recovery search could fetch a different performance or replace current audio.
              ctx.repo.markJobCancelled(job.id, "Requested audiobook edition download failed");
              return;
            }
            const acquireJob = ctx.repo.createJob({
              type: bookJobs.acquire,
              bookId: release.book_id,
              idempotencyKey: `download:${job.id}:recover`,
              payload: {
                bookId: release.book_id,
                media: [release.media_type],
                forceAgent: true,
                priorFailure: true,
                repairReviewJobId: payload.repairReviewJobId,
                requireResult: true,
                notifyOnFailure: true,
                failureContext: `Auto-reacquire after stalled torrent for release ${release.id}`,
                rejectedUrls: [release.url],
                rejectedGuids: release.provider_guid ? [release.provider_guid] : [],
                rejectedInfoHashes: release.info_hash ? [release.info_hash] : []
              }
            });
            const acquireJobId = acquireJob.id;
            ctx.repo.markJobCancelled(job.id, `${error}; recoveryAcquireJob=${acquireJobId}`);
            logMessage(
              ctx,
              `[download] job=${job.id} release=${release.id} action=recover acquire_job=${acquireJobId}`
            );
          })
        );
        return "done" as const;
      }
      return state;
    },
    async enqueueImport(state) {
      const importSource = await durableStep(ctx, "download:source", () => client.getImportSource(release.info_hash));
      logMessage(
        ctx,
        `[download] job=${job.id} release=${release.id} hash=${release.info_hash} complete=1 bytes_done=${state.bytesDone ?? "null"} size_bytes=${state.sizeBytes ?? "null"} base_path=${JSON.stringify(importSource.basePath)} selected_paths=${importSource.selectedPaths.length}`
      );
      const handoff = () => ctx.repo.transaction(() => {
          // A pre-cutover child may already have advanced the release.
          if (ctx.repo.bookReleases.get(release.id)?.status !== "imported")
            ctx.repo.bookReleases.setStatus(release.id, "downloaded", null);
          const importJob = ctx.repo.createJob({
            type: bookJobs.import,
            releaseId: release.id,
            bookId: release.book_id,
            idempotencyKey: `download:${job.id}:import`,
            payload: {
              basePath: importSource.basePath,
              selectedPaths: importSource.selectedPaths,
              infoHash: release.info_hash,
              preferAgentFirst: payload.preferAgentImport === true,
              manifestationId: payload.manifestationId ?? null,
              sequenceInManifestation: payload.sequenceInManifestation ?? null,
              repairReviewJobId: payload.repairReviewJobId,
              audioEditionRequestId: payload.audioEditionRequestId,
            }
          });
          if (payload.audioEditionRequestId !== undefined)
            recordAudioEditionPart(ctx.repo, payload.audioEditionRequestId, payload.manifestationId ?? null,
              payload.sequenceInManifestation ?? null, { releaseId: release.id, downloadJobId: job.id, importJobId: importJob.id });
        });
      if (onCommit) onCommit(handoff);
      else await durableStep(ctx, "download:handoff", handoff);
      return "done";
    },
  }, ctx.repo.bookTorrents.get(hash));
  if (outcome === "retry") throw new Error("Download recovery must enqueue its own acquisition");
  return outcome;
}
