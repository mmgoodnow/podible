import { videoAcquisitionCommand } from "@podible/application/video-attempt";
import type { JobStore } from "../db/job-store";
import type { MovieRepo } from "../movies/repo";
import type { TvRepo } from "../tv/repo";
import type { RetentionRepo } from "./retention-repo";

type Withdrawal = Pick<JobStore, "transaction" | "createJob" | "withdrawWork"> & {
  retention: Pick<RetentionRepo, "get" | "withdraw">;
  movies: Pick<MovieRepo, "requestById" | "withdrawRequest" | "openJobs">;
  tv: Pick<TvRepo, "requestById" | "withdrawRequest" | "openJobs">;
};

/** Request, execution commands and attempt closure commit together. Never retire
 * downloads, versions or selections on the strength of a withdrawal. */
export function withdrawMediaRequest(repo: Withdrawal, kind: "movies" | "tv", requestId: number) {
  return repo.transaction(() => {
    const media = repo[kind];
    const request = media.requestById(requestId);
    if (!request) throw new Error(kind === "movies" ? "Unknown movie request" : "Unknown TV request");
    if (request.withdrawn_at !== null) return;
    const plan = media.withdrawRequest(requestId);
    if (!plan) return;
    const open = media.openJobs(request.target_id);
    const repair = () => repo.createJob({ type: kind === "movies" ? "movie_reconcile" : "tv_reconcile", maxAttempts: 2 });
    const prefix = kind === "movies" ? "movie:" : "tv:";
    const attempts = new Map(open.map(({attempt}) => [prefix + attempt.id,attempt]));
    repo.withdrawWork(plan,{
      ownership: {
        job: kind === "movies" ? "movie_acquire" : "tv_acquire",
        matches: (id,command) => attempts.has(id) && attempts.get(id)!.id === videoAcquisitionCommand.parse(command).acquisitionId,
      },
      repair,
    });
    const key = { namespace: kind === "movies" ? "movie-target" : "tv-target", id: String(request.target_id) };
    const intent = repo.retention.get(key);
    // Do not invalidate the revision fence of an already evicted target.
    if (intent?.desiredPresence === "present")
      repo.retention.withdraw(key, { expectedRevision: intent.revision, reason: "User withdrew a request; media unchanged" });
  });
}
