import type { RejectionPolicy } from "@podible/engine/acquisition";
import type { JobRow, ReleaseRow } from "../app-types";
import { bookJobs } from "../media/formats";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import { assertWorkerActive, type WorkerContext } from "./context";
import { requestedForJob } from "./book-demand";

export function bookRecovery(ctx: WorkerContext, job: JobRow, release: ReleaseRow,
  payload: { audioEditionRequestId?: number; repairReviewJobId?: number; userReportedIssue?: boolean },
  onCancelled?: () => void): RejectionPolicy {
  const { repo } = ctx;
  function replacement() {
    if (payload.audioEditionRequestId !== undefined) return "fixed";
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
          repo.assets.findAssetByProducer(job.id))
        throw new Error("Book release already advanced during recovery");
      if (owner.payload_json !== job.payload_json) throw new Error("Book recovery changed parts");
      repo.recordTransferRejection(owner,release.media_type+":"+release.book_id,reason,action);
      repo.bookReleases.setStatus(release.id, "failed", detail ?? reason);
      return action;
    },
    finish({reason},action) {
      if (action === "next") repo.createJob({
        type:bookJobs.acquire,bookId:release.book_id,previousJobId:job.id,
        idempotencyKey:`${job.type}:${job.id}:${repo.jobExecutionGeneration(job.id)}:recover`,
        payload: {
          bookId:release.book_id,media:[release.media_type],priorFailure:true,forceAgent:true,
          repairReviewJobId:reason === "wrong-file" ? job.id : payload.repairReviewJobId,
          requireResult:true,notifyOnFailure:true,
          failureContext:`Auto-reacquire after unusable files for release ${release.id}`,
          rejectedUrls:[release.url],
          rejectedGuids:release.provider_guid ? [release.provider_guid] : [],
          rejectedInfoHashes:release.info_hash ? [release.info_hash] : [],
        },
      });
      repo.markJobCancelled(job.id);
      onCancelled?.();
    },
  };
}
