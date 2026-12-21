import { substitution, type RejectionPolicy, type Terminal } from "@podible/engine/acquisition";
import type { JobRow, ReleaseRow } from "../app-types";
import { bookJobs } from "@podible/application/formats";
import type { JobStore } from "../db/job-store";
import type { ImportJobPayload } from "./imports";

type RecoveryTask = {
  transaction:JobStore["transaction"];
  demand?:{automatic():boolean; requested():boolean};
  reject:RejectionPolicy["record"];
  reacquire?(reason:string|undefined):void;
  cancel():void;
};

export function bookRecovery(ctx: RecoveryTask, release: Pick<ReleaseRow,"media_type"|"book_id">, payload: ImportJobPayload) {
  const recovery:RejectionPolicy = {
    transaction:ctx.transaction,
    get substitution() {
      return substitution({
        fixed:!!payload.localKey || payload.audioEditionRequestId !== undefined,
        directed:!!payload.userReportedIssue || payload.repairReviewJobId !== undefined,
        automatic:()=>!!ctx.demand?.automatic(), requested:()=>!!ctx.demand?.requested(),
      });
    },
    record:ctx.reject,
  };
  const {reacquire} = ctx;
  const terminal:Terminal = {
    transaction:ctx.transaction,
    continuation:reacquire && {
      items:[release.media_type+":"+release.book_id],
      enqueue:(_items,_excluded,reason)=>reacquire(reason),
    },
    close:ctx.cancel,
  };
  return {recovery,terminal};
}

export function rejectImport(repo:Pick<JobStore,"getJob"|"recordTransferRejection"> & {
  bookReleases: Pick<import("../library/book-releases").BookReleases,"get"|"setStatus">;
  assets: Pick<import("../library/book-assets").BookAssets,"findAssetByProducer">;
},job:JobRow,release:ReleaseRow,...[{key,reason,detail},action]:Parameters<RejectionPolicy["record"]>) {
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
}

export function recoveryRequest(job:JobRow,generation:number,release:ReleaseRow,
  payload:Pick<ImportJobPayload,"repairReviewJobId">,reason:string|undefined) {
  return {
    type:bookJobs.acquire,bookId:release.book_id,previousJobId:job.id,
    idempotencyKey:`${job.type}:${job.id}:${generation}:recover`,
    payload: {
      bookId:release.book_id,media:[release.media_type],priorFailure:true,forceAgent:true,
      repairReviewJobId:reason === "wrong-file" ? job.id : payload.repairReviewJobId,
      requireResult:true,notifyOnFailure:true,
      failureContext:`Auto-reacquire after unusable files for release ${release.id}`,
      rejectedUrls:[release.url],
      rejectedGuids:release.provider_guid ? [release.provider_guid] : [],
      rejectedInfoHashes:release.info_hash ? [release.info_hash] : [],
    },
  };
}
