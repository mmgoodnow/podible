import type { RejectionPolicy } from "@podible/engine/acquisition";
import { remainingPositions } from "@podible/engine/choices";
import { readBookChoices } from "./book-selection";
import type { JobRow, ReleaseRow } from "../app-types";
import { bookJobs } from "../media/formats";
import { bookTransferIntent } from "../media/book-search";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import { assertWorkerActive, workerLog, type WorkerContext } from "./context";
import { requestedForJob } from "./book-demand";
import { choiceRecovery, recoveryKey } from "./selection";

export function bookRecovery(ctx: WorkerContext, job: JobRow, release: ReleaseRow,
  payload: { audioEditionRequestId?: number; repairReviewJobId?: number; userReportedIssue?: boolean },
  onCancelled?: () => void): RejectionPolicy {
  const { repo } = ctx;
  const transfer = job.type === bookJobs.download ? bookTransferIntent.parse(JSON.parse(job.payload_json ?? "{}")) : undefined;
  const ranking = transfer?.remainingChoices;
  const group = ranking && choiceRecovery(repo,ranking);
  function replacement() {
    if (payload.audioEditionRequestId !== undefined || transfer?.audioEditionRequestId !== undefined) return "fixed";
    if (group && group.decided) return "fixed";
    if (ranking && !remainingPositions(readBookChoices(repo,ranking).first)) return "fixed";
    // Explicit repairs may replace the bad copy, but a stall alone cannot lift a manual hold.
    if (payload.userReportedIssue || payload.repairReviewJobId !== undefined) return "allowed";
    if (!bookAutomaticUpgradeAllowed(repo, release.book_id, release.media_type)) return "fixed";
    return requestedForJob(repo, job.id, release.book_id, release.media_type) ? "allowed" : "withdrawn";
  }
  return {
    transaction: decide => repo.transaction(decide),
    get substitution(): RejectionPolicy["substitution"] {
      return replacement() === "allowed" ? "allowed" : "fixed";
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
      if (owner.payload_json !== job.payload_json) throw new Error("Book recovery changed parts");
      // Stop this transfer, not the entire choice, when the last reader left.
      // A returning reader can still join the parent before its terminal write.
      if (group && (action === "next" || replacement() !== "withdrawn")) action = group.claim("child",action);
      repo.recordTransferRejection(owner,release.media_type+":"+release.book_id,reason,action);
      repo.bookReleases.setStatus(release.id, "failed", detail ?? reason);
      const remainingChoices = reason !== "wrong-file" ? ranking : undefined;
      if (action === "next") repo.createJob({
        type: bookJobs.acquire, bookId: release.book_id, previousJobId: owner.id,
        idempotencyKey: ranking ? recoveryKey(ranking) :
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
