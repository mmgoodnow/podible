import type { WorkerTask } from "./context";
import { substitution, type RejectionPolicy, type Terminal } from "@podible/engine/acquisition";
import type { JobRow, ReleaseRow } from "../app-types";
import { bookJobs } from "@podible/application/formats";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import { assertActive as assertWorkerActive } from "@podible/application/capabilities";
import { requestedForJob } from "./book-demand";

type RecoveryTask = WorkerTask<"transaction" | "bookReleases" | "getJob" | "assets" | "getJsonState"
  | "recordTransferRejection" | "createJob" | "jobExecutionGeneration" | "markJobCancelled">
  & { repo: Parameters<typeof requestedForJob>[0] };

export function bookRecovery(ctx: RecoveryTask, job: JobRow, release: ReleaseRow,
  payload: { localKey?:string; audioEditionRequestId?: number; repairReviewJobId?: number; userReportedIssue?: boolean }) {
  const { repo } = ctx;
  const recovery:RejectionPolicy = {
    transaction: decide => repo.transaction(decide),
    get substitution() {
      return substitution({
        fixed:!!payload.localKey || payload.audioEditionRequestId !== undefined,
        directed:!!payload.userReportedIssue || payload.repairReviewJobId !== undefined,
        automatic:()=>bookAutomaticUpgradeAllowed(repo,release.book_id,release.media_type),
        requested:()=>requestedForJob(repo,job.id,release.book_id,release.media_type),
      });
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
  };
  const terminal:Terminal = {
    transaction:write=>repo.transaction(write),
    continuation:{
      items:[release.media_type+":"+release.book_id],
      enqueue:(_items,_excluded,reason)=>repo.createJob({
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
      }),
    },
    close:()=>repo.markJobCancelled(job.id),
  };
  return {recovery,terminal};
}
