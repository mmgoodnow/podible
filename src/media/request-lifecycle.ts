import type { LibraryStore } from "../db/library-store";
import type { MovieRepo } from "../movies/repo";
import type { TvRepo } from "../tv/repo";
import type { RetentionRepo } from "./retention-repo";

type Withdrawal = Pick<LibraryStore, "transaction" | "schedule" | "withdrawWork"> & {
  retention: Pick<RetentionRepo, "get" | "withdraw">;
  movies: Pick<MovieRepo, "requestById" | "withdrawRequest">;
  tv: Pick<TvRepo, "requestById" | "withdrawRequest">;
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
    const repair = () => repo.schedule({ type: kind === "movies" ? "movie_reconcile" : "tv_reconcile", maxAttempts: 2 });
    repo.withdrawWork(plan, { repair });
    const key = { namespace: kind === "movies" ? "movie-target" : "tv-target", id: String(request.target_id) };
    const intent = repo.retention.get(key);
    // Do not invalidate the revision fence of an already evicted target.
    if (intent?.desiredPresence === "present")
      repo.retention.withdraw(key, { expectedRevision: intent.revision, reason: "User withdrew a request; media unchanged" });
  });
}
