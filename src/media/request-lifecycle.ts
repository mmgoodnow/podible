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
    const plan = media.withdrawRequest(requestId);
    if (!plan) return;
    const prefix = kind === "movies" ? "movie:" : "tv:";
    const remaining = media.activeRequestCount(request.target_id);
    let reconcile = !remaining || (plan !== true && plan.released.length > 0);
    for (const {attempt:acquisition} of media.openJobs(request.target_id)) {
      const scope = !("request_id" in acquisition) ? "shared"
        : acquisition.request_id === requestId ? "withdrawn-request" : "other-request";
      const cancel = plan === true ? endsAcquisition(scope,remaining) : plan.cancel.has(prefix + acquisition.id);
      if (!cancel) continue;
      if (acquisition.job_id !== null) repo.cancelAcquisition(acquisition.job_id,acquisition.decision_json);
      media.finishAcquisition(acquisition.id, "cancelled");
      reconcile = true;
    }
    const key = { namespace: kind === "movies" ? "movie-target" : "tv-target", id: String(request.target_id) };
    const intent = repo.retention.get(key);
    // Do not invalidate the revision fence of an already evicted target.
    if (intent?.desiredPresence === "present")
      repo.retention.withdraw(key, { expectedRevision: intent.revision, reason: "User withdrew a request; media unchanged" });
    // The guarded transition itself deduplicates this job, even for two lifetimes in one millisecond.
    if (reconcile) repo.createJob({ type: kind === "movies" ? "movie_reconcile" : "tv_reconcile", maxAttempts: 2 });
  });
}
