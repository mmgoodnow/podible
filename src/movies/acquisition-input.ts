import { readMovieIntake } from "./acquisition-state";
import path from "node:path";
import { createHash } from "node:crypto";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Access } from "../runtime/store-ports";
import type { MovieAcquisition, MovieTarget } from "./repo";

export function movieRoots(root: string, serverViewRoot: string) {
  if (!path.isAbsolute(root) || !path.isAbsolute(serverViewRoot))
    throw new Error("Movie roots must be absolute paths");
  return {
    contentRoot: path.join(root, "objects"),
    viewRoot: path.join(root, "views", "plex", "movies"),
    serverViewRoot,
  };
}

export function movieConfigurationIdentity(settings: AppSettings, clientId: string): string {
  return createHash("sha256")
    .update(
      JSON.stringify([
        settings.movies.managedRoot,
        clientId,
        settings.movies.plexUrl,
        settings.movies.plexSectionId,
        settings.movies.plexViewPath,
      ]),
    )
    .digest("hex");
}

export function movieRequest(repo: Access<"movies">["movies"], acquisition: MovieAcquisition) {
  const target = repo.target(acquisition.target_id);
  const movie = target && repo.movie(target.movie_id);
  if (!target || !movie) throw Error("Invalid movie acquisition identity");
  const assertDemand = () => {
    const demand = repo.demand(target);
    if (!demand.claims.length)
      throw new Error("All requests for this target were withdrawn");
    if (demand.evicted)
      throw new Error("Movie target is intentionally evicted; only an explicit re-request restores demand");
  };
  return { target, movie, assertDemand };
}

export function movieCandidates(books: Access<"movies" | "contentLoss" | "releaseHealth" | "retention">, acquisition: MovieAcquisition, target: MovieTarget, jobId: number) {
  const repo = books.movies;
  // Search inputs may be cached. A later committed effect always supersedes
  // the corresponding state in that initial snapshot.
  const { manualOffer, feedOffers } = readMovieIntake(acquisition.decision_json) ?? {};
  const manual = { manualOffer, feedOffers };
  const repairs = books.contentLoss.retryDownloads({ namespace: "movie-target", id: String(target.id) });
  const retry = new Set(repairs.map(d => d.offer_key));
  // Eviction permits selection again, not missing-seed recovery.
  const retired = target.active_version_id === null
    ? books.releaseHealth.importedMovieSources(target.id, books.retention.retiredFileIds(target.id))
    : null;
  const prior = repo.downloads(target.id).filter(download => !retry.has(download.offer_key) && !retired?.has(download.id));
  const initial = {
    policy: JSON.parse(target.policy_json),
    current: target.active_version_id
      ? repo.version(target.active_version_id)!.facts
      : null,
    currentVersionId: target.active_version_id,
    priorKeys: prior.map(download => download.offer_key),
    priorHashes: prior.map(download => download.native_id),
    lossRecoveryKeys: [...retry],
  };
  // Compare inside the transaction that commits a new choice. Do not
  // prevent reconciliation of an add the client may have accepted already.
  const assertChoice = () => {
    const latest = repo.target(target.id);
    const row = repo.acquisition(acquisition.id);
    const selected = row && readMovieIntake(row.decision_json)?.manualOffer;
    if (!row || row.finished_at || row.job_id !== jobId ||
        selected?.key !== manualOffer?.key || selected?.infoHash !== manualOffer?.infoHash ||
        latest?.revision !== target.revision || latest.active_version_id !== initial.currentVersionId ||
        latest.policy_json !== target.policy_json)
      throw new Error("Movie selection changed during review");
  };
  const current = initial.current;
  const replacingNukedCurrent = () => Boolean(current &&
    books.releaseHealth.currentMovieNuke(target.id)?.versionId ===
      (initial.currentVersionId ?? target.active_version_id));
  return { initial, manual, current, replacingNukedCurrent, assertChoice };
}
