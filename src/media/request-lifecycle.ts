import { endsAcquisition, transitionRequest } from "@podible/engine/demand";
import type { BooksRepo } from "../repo";
import { videoAcquisitionCommand } from "./video-attempt";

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
    const open = media.openJobs(request.target_id);
    const repair = () => repo.createJob({ type: kind === "movies" ? "movie_reconcile" : "tv_reconcile", maxAttempts: 2 });
    if (plan === true) {
      // Before conversion only request scope and the open acquisition row exist.
      const remaining = media.activeRequestCount(request.target_id);
      let reconcile = !remaining;
      for (const {attempt:acquisition} of open) {
        const scope = !("request_id" in acquisition) ? "shared"
          : acquisition.request_id === requestId ? "withdrawn-request" : "other-request";
        if (!endsAcquisition(scope,remaining)) continue;
        if (acquisition.job_id !== null) repo.cancelAcquisition(acquisition.job_id,acquisition.decision_json);
        media.finishAcquisition(acquisition.id, "cancelled");
        reconcile = true;
      }
      if (reconcile) repair();
    } else {
      const prefix = kind === "movies" ? "movie:" : "tv:";
      const attempts = new Map(open.map(({attempt}) => [prefix + attempt.id,attempt]));
      repo.withdrawWork(plan,{
        ownership: {
          job: kind === "movies" ? "movie_acquire" : "tv_acquire",
          matches: (id,command) => attempts.has(id) && attempts.get(id)!.id === videoAcquisitionCommand.parse(command).acquisitionId,
          decision: id => attempts.get(id)!.decision_json,
        },
        repair,
      });
    }
    const key = { namespace: kind === "movies" ? "movie-target" : "tv-target", id: String(request.target_id) };
    const intent = repo.retention.get(key);
    // Do not invalidate the revision fence of an already evicted target.
    if (intent?.desiredPresence === "present")
      repo.retention.withdraw(key, { expectedRevision: intent.revision, reason: "User withdrew a request; media unchanged" });
  });
}
