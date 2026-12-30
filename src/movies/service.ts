import { describe } from "@podible/engine/values/preference";
import { jobActive } from "../job-outcome";
import { movieDownload, movieProgress } from "./acquisition-state";
import type { LibraryStore } from "../db/library-store";
import type { MovieAcquisition, MovieAvailability, MovieRepo } from "./repo";
import type { ReleaseOffer } from "../media/offers";
import { videoQualityPolicySchema, videoProfile, videoTerms } from "@podible/video/quality";
import { movieVersionLabel } from "@podible/movies/versions";

export function queueMovieAcquisition(
  repo: Pick<LibraryStore, "admit"> & { movies: Pick<MovieRepo, "acquisition"> },
  targetId: number,
  reason: MovieAcquisition["reason"],
  manualOffer?: ReleaseOffer,
  feedOffers?: ReleaseOffer[],
  excludeAcquisitionId?: number,
) {
  const {shared,acquisition} = repo.admit({kind:"movie",targetId,reason,exclude:excludeAcquisitionId,
    decision:manualOffer ? {manualOffer} : feedOffers ? {feedOffers} : undefined}).primary!;
  return {shared,acquisition:repo.movies.acquisition(acquisition.key!)!};
}
type RequestReads = {
  progress(id:number): {id:number; status:import("../app-types").JobStatus; error:string|null; watching?:boolean} | undefined;
  movies: Pick<MovieRepo, "requestById" | "movie" | "acquisitions" | "events" | "downloads"> & {
    target(id: number, read: "availability"): MovieAvailability | null;
  };
};

// Raw event text can contain a provider exception or a private filename.
const stageText = {
  requested: "Movie requested", searching: "Looking for a release", selecting: "Checking release quality",
  downloading: "Downloading the selected release", verifying: "Checking the downloaded movie",
  publishing: "Waiting for Plex verification", available: "Verified in Plex and ready to watch",
  blocked: "Acquisition stopped", waiting: "Watching for a matching release",
  replacing: "Trying another release", retained: "Keeping the existing copy",
};

function verifiedNote(note: string | undefined) {
  if (!note || !/^(?:verified|confirmed|matched) [a-z0-9 ,.-]{1,160}$/i.test(note) ||
      /error|failed|private|secret|token|passkey|api[ -]?key|[a-z0-9]{24}/i.test(note)) return null;
  return note;
}

export function movieRequestView(repo: RequestReads, requestId: number) {
  const request = repo.movies.requestById(requestId);
  if (!request) throw new Error("Unknown movie request");
  const target = repo.movies.target(request.target_id, "availability")!;
  const movie = repo.movies.movie(target.movie_id)!;
  const policy = videoQualityPolicySchema.parse(JSON.parse(target.policy_json));
  const quality = target.facts_json ? describe(videoProfile(policy), videoTerms(JSON.parse(target.facts_json))) : null;
  const available = quality !== null;
  const acquisition = repo.movies.acquisitions(target.id)[0];
  const row = acquisition && repo.progress(acquisition.id);
  const operation = row && {id:row.id,status:row.status,error:row.error};
  const events = repo.movies.events(target.id).filter(event => event.stage !== "available" || available);
  const latest = acquisition
    ? [...events].reverse().find(event => event.acquisitionId === acquisition.id ||
        (event.acquisitionId === null && event.stage === "available" && available))
    : events.at(-1);
  const progress = movieProgress(latest?.stage ?? null, Boolean(acquisition?.finished_at), acquisition?.decision_json);
  const { decision } = progress;
  const waiting = progress.waiting && operation?.status !== "failed" && operation?.status !== "cancelled";
  const state = request.withdrawn_at
    ? ("withdrawn" as const)
    : available
      ? ("available" as const)
      : row?.watching ? ("waiting-for-release" as const)
      : !acquisition?.finished_at &&
          jobActive(operation?.status)
        ? operation.status === "running"
          ? ("running" as const)
          : ("queued" as const)
        : waiting
          ? ("waiting-for-release" as const)
          : operation?.status === "failed" ||
            operation?.status === "cancelled" ||
            acquisition?.finished_at ||
            latest?.stage === "blocked"
          ? ("blocked" as const)
          : operation?.status === "running"
            ? ("running" as const)
            : ("queued" as const);
  const bindings = acquisition && progress.showTransfer && state !== "withdrawn" &&
    jobActive(operation?.status) ? repo.movies.downloads(target.id, acquisition.id) : [];
  const binding = bindings.find(row => progress.acceptsDownload(row.id));
  return {
    id: request.id,
    targetId: target.id,
    versionLabel: movieVersionLabel(policy),
    movie,
    createdAt: request.created_at,
    state,
    available,
    upgrading:
      available &&
      Boolean(
        operation &&
        jobActive(operation.status) && !row?.watching &&
        !acquisition?.finished_at,
      ),
    stage:
      state === "withdrawn"
        ? null
        : state === "waiting-for-release"
          ? ("waiting" as const)
        : operation?.status === "failed" || operation?.status === "cancelled"
          ? ("blocked" as const)
          : progress.stage,
    acquisition: operation ?? null,
    quality: quality && { ...quality, tierCount: policy.tiers.length },
    events: events.map(({ id, stage, createdAt }) => ({ id, stage, createdAt, message: stageText[stage] })),
    decisionNote: available ? verifiedNote(decision?.importDecision?.reason) : null,
    download: movieDownload(binding?.observation_json),
  };
}
