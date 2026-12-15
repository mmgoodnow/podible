import { endsAcquisition, transitionRequest } from "@podible/engine/demand";
import type { BooksRepo } from "../repo";

type RequestRow = { created_at: string; withdrawn_at: string | null };

export function requestLifetime(row: RequestRow | null, action: "request" | "withdraw") {
  return transitionRequest(row && { createdAt: row.created_at, withdrawnAt: row.withdrawn_at },
    action, new Date().toISOString());
}

/** Request, execution commands and attempt closure commit together. Never retire
 * downloads, versions or selections on the strength of a withdrawal. */
export function withdrawMediaRequest(repo: BooksRepo, kind: "movies" | "tv", requestId: number) {
  return repo.transaction(() => {
    const media = repo[kind];
    const request = media.requestById(requestId);
    if (!request) throw new Error(kind === "movies" ? "Unknown movie request" : "Unknown TV request");
    if (request.withdrawn_at !== null) return;
    const abandoned = media.withdrawRequest(requestId);
    const remaining = media.activeRequestCount(request.target_id);
    for (const acquisition of media.acquisitions(request.target_id)) {
      const scope = !("request_id" in acquisition) ? "shared"
        : acquisition.request_id === requestId ? "withdrawn-request" : "other-request";
      if (acquisition.finished_at) continue;
      // Unscoped historical jobs and opt-in promotions are not shareable.
      const cancel = abandoned && (scope === "shared" || repo.tv.batchDemand(acquisition))
        ? abandoned(acquisition.id) : endsAcquisition(scope, remaining);
      if (!cancel) continue;
      const job = acquisition.job_id === null ? null : repo.getJob(acquisition.job_id);
      if (job && (job.status === "queued" || job.status === "running"))
        repo.markJobCancelled(job.id, "Request withdrawn");
      media.finishAcquisition(acquisition.id, "cancelled");
      if (kind === "tv") {
        const pending = repo.tv.publications().find(row => row.target_id === request.target_id);
        if (pending && repo.tv.version(pending.version_id)?.acquisitionId === acquisition.id)
          repo.createJob({ type:"tv_reconcile", maxAttempts:2 });
      }
    }
    const key = { namespace: kind === "movies" ? "movie-target" : "tv-target", id: String(request.target_id) };
    const intent = repo.retention.get(key);
    // Do not invalidate the revision fence of an already evicted target.
    if (intent?.desiredPresence === "present")
      repo.retention.withdraw(key, { expectedRevision: intent.revision, reason: "User withdrew a request; media unchanged" });
    // The guarded transition itself deduplicates this job, even for two lifetimes in one millisecond.
    if (kind === "movies" && !remaining) repo.createJob({ type: "movie_reconcile", maxAttempts: 2 });
  });
}
