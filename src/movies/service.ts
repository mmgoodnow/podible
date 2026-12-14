import { movieDownload, movieOutcome, movieProgress } from "./acquisition-state";
import { formatJobs } from "../media/formats";
import type { BooksRepo } from "../repo";
import type { MovieAcquisition } from "./repo";
import type { ReleaseOffer } from "../media/offers";
import { evaluateVideoQuality, videoQualityPolicySchema } from "@podible/video/quality";
import { movieVersionLabel } from "./version-target";

export function queueMovieAcquisition(
  repo: BooksRepo,
  targetId: number,
  reason: MovieAcquisition["reason"],
  manualOffer?: ReleaseOffer,
  feedOffers?: ReleaseOffer[],
  excludeAcquisitionId?: number,
) {
  return repo.transaction(() => {
    const queued = repo.movies.startAcquisition(
      targetId,
      reason,
      (id) =>
        repo.createJob({
          type: formatJobs.movie.acquire,
          payload: { acquisitionId: id },
          maxAttempts: 3,
          idempotencyKey: `movie-acquisition:${id}`,
        }).id,
      excludeAcquisitionId,
    );
    if (!queued.shared) {
      repo.movies.event(
        targetId,
        queued.acquisition.id,
        `acquisition:${queued.acquisition.id}:queued`,
        "requested",
        reason === "upgrade"
          ? "Upgrade check queued; current version remains available"
          : "Acquisition queued",
      );
      if (manualOffer)
        repo.movies.decision(queued.acquisition.id, { manualOffer });
      else if (feedOffers)
        repo.movies.decision(queued.acquisition.id, { feedOffers });
      for (const publication of repo.movies
        .publications()
        .filter((entry) => entry.target_id === targetId)) {
        if (
          repo.movies.target(targetId)?.active_version_id !==
          publication.version_id
        )
          repo.movies.abortPublication(targetId, publication.version_id);
      }
    }
    return queued;
  });
}
export function movieRequestView(repo: BooksRepo, requestId: number) {
  const request = repo.movies.requestById(requestId);
  if (!request) throw new Error("Unknown movie request");
  const target = repo.movies.target(request.target_id)!;
  const movie = repo.movies.movie(target.movie_id)!;
  const version = target.active_version_id
    ? repo.movies.version(target.active_version_id)
    : null;
  const quality = version
    ? evaluateVideoQuality(
        videoQualityPolicySchema.parse(JSON.parse(target.policy_json)),
        version.facts,
      )
    : null;
  const available = quality?.eligibility === "eligible";
  const acquisition = repo.movies.acquisitions(target.id)[0];
  const job = acquisition?.job_id ? repo.getJob(acquisition.job_id) : null;
  const events = repo.movies.events(target.id);
  const latest = acquisition
    ? [...events].reverse().find(event => event.acquisitionId === acquisition.id ||
        (event.acquisitionId === null && event.stage === "available" && available))
    : events.at(-1);
  const progress = movieProgress(latest?.stage ?? null, Boolean(acquisition?.finished_at));
  const decision = movieOutcome(acquisition?.decision_json);
  const waiting = progress.waiting && job?.status !== "failed" && job?.status !== "cancelled";
  const state = request.withdrawn_at
    ? ("withdrawn" as const)
    : available
      ? ("available" as const)
      : !acquisition?.finished_at &&
          (job?.status === "queued" || job?.status === "running")
        ? job.status === "running"
          ? ("running" as const)
          : ("queued" as const)
        : waiting
          ? ("waiting-for-release" as const)
          : job?.status === "failed" ||
            job?.status === "cancelled" ||
            acquisition?.finished_at ||
            latest?.stage === "blocked"
          ? ("blocked" as const)
          : job?.status === "running"
            ? ("running" as const)
            : ("queued" as const);
  const bindings = acquisition && progress.showTransfer && state !== "withdrawn" &&
    (job?.status === "running" || job?.status === "queued") ? repo.movies.downloads(target.id, acquisition.id) : [];
  const binding = decision?.transfer ? bindings.find(row => row.id === decision.transfer!.downloadId) : bindings[0];
  return {
    id: request.id,
    targetId: target.id,
    versionLabel: movieVersionLabel(videoQualityPolicySchema.parse(JSON.parse(target.policy_json))),
    movie,
    createdAt: request.created_at,
    state,
    available,
    upgrading:
      available &&
      Boolean(
        job &&
        ["running", "queued"].includes(job.status) &&
        !acquisition?.finished_at,
      ),
    stage:
      state === "withdrawn"
        ? null
        : state === "waiting-for-release"
          ? ("waiting" as const)
        : job?.status === "failed" || job?.status === "cancelled"
          ? ("blocked" as const)
          : progress.stage,
    job: job
      ? {
          id: job.id,
          status: job.status,
          error:
            job.status === "failed"
              ? "Acquisition failed. Retry or select a release manually; administrators can inspect the operation log."
              : null,
        }
      : null,
    quality,
    events,
    decisionNote:
      decision?.importDecision?.reason ?? decision?.selection?.reason ?? null,
    download: movieDownload(binding?.observation_json),
  };
}
