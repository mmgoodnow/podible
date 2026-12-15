import type { RejectionPolicy } from "@podible/engine/acquisition";
import { remainingPositions } from "@podible/engine/choices";
import { readBookChoices } from "./book-selection";
import type { JobRow, ReleaseRow } from "../app-types";
import { bookJobs } from "../media/formats";
import { bookTransferIntent } from "../media/book-search";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import { assertWorkerActive, workerLog, type WorkerContext } from "./context";
import { requestedForJob } from "./book-demand";

export const recoveryKey = (rankingId:string) => "recover:choices:" + rankingId;

export function bookRecovery(ctx: WorkerContext, job: JobRow, release: ReleaseRow,
  payload: { audioEditionRequestId?: number; repairReviewJobId?: number; userReportedIssue?: boolean },
  onCancelled?: () => void): RejectionPolicy {
  const { repo } = ctx;
  return {
    transaction: decide => repo.transaction(decide),
    get substitution(): RejectionPolicy["substitution"] {
      if (payload.audioEditionRequestId !== undefined) return "fixed";
      const ranking = job.type === bookJobs.download &&
        bookTransferIntent.parse(JSON.parse(job.payload_json ?? "{}")).remainingChoices;
      if (ranking && !remainingPositions(readBookChoices(repo,ranking).first)) return "fixed";
      if (!payload.userReportedIssue && payload.repairReviewJobId === undefined &&
          !requestedForJob(repo, job.id, release.book_id, release.media_type)) return "fixed";
      // Explicit repairs may replace the bad copy, but a stall alone cannot lift a manual hold.
      return payload.userReportedIssue || payload.repairReviewJobId !== undefined ||
        bookAutomaticUpgradeAllowed(repo, release.book_id, release.media_type) ? "allowed" : "fixed";
    },
    record({ key, reason, detail }, action) {
      assertWorkerActive(ctx);
      const current = repo.bookReleases.get(release.id);
      const owner = repo.getJob(job.id);
      if (!current || key !== String(current.id) || current.book_id !== release.book_id ||
          current.media_type !== release.media_type || current.info_hash !== release.info_hash ||
          !owner || owner.type !== job.type || owner.book_id !== release.book_id || owner.release_id !== release.id ||
          (owner.status !== "queued" && owner.status !== "running"))
        throw new Error("Book recovery no longer owns this release");
      if ((current.status === "imported" && reason !== "wrong-file") ||
          (reason === "stalled" && current.status === "downloaded") || repo.assets.findAssetByImportKey(`import:${job.id}`))
        throw new Error("Book release already advanced during recovery");
      repo.recordTransferRejection(owner,release.media_type+":"+release.book_id,reason,action);
      repo.bookReleases.setStatus(release.id, "failed", detail ?? reason);
      const remainingChoices = owner.type === bookJobs.download && reason !== "wrong-file"
        ? bookTransferIntent.parse(JSON.parse(owner.payload_json ?? "{}")).remainingChoices : undefined;
      if (action === "next") repo.createJob({
        type: bookJobs.acquire, bookId: release.book_id, previousJobId: owner.id,
        idempotencyKey: remainingChoices ? recoveryKey(remainingChoices) :
          `${job.type}:${job.id}:${repo.jobExecutionGeneration(job.id)}:recover`,
        payload: {
          remainingChoices,
          bookId: release.book_id, media: [release.media_type], priorFailure: true, forceAgent: true,
          repairReviewJobId: reason === "wrong-file" ? job.id : payload.repairReviewJobId,
          requireResult: true, notifyOnFailure: true,
          failureContext: `Auto-reacquire after ${reason === "stalled" ? "stalled torrent" : "unusable files"} for release ${release.id}`,
          rejectedUrls: [release.url],
          rejectedGuids: release.provider_guid ? [release.provider_guid] : [],
          rejectedInfoHashes: release.info_hash ? [release.info_hash] : [],
        },
      });
      repo.markJobCancelled(job.id);
      onCancelled?.();
      workerLog(ctx, `[${job.type}] job=${job.id} release=${release.id} ` +
        (action === "stop" ? "action=retain" : remainingChoices ? "action=recover ranked_backups=1" : "action=recover queued_acquire_forced_agent=1"));
    },
  };
}
