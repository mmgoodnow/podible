import { readMovieIntake } from "./acquisition-state";
import path from "node:path";
import { createHash } from "node:crypto";
import { openVideoAttempt, startReview } from "../worker/video-attempt";
import type { JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import { assessVideoUpgrade, evaluateVideoQuality, videoQualityPolicySchema } from "@podible/video/quality";
import type { MovieServices } from "./operations";
import { assessConfirmedNukeReplacement } from "../media/release-health";
import { movieViewEntries } from "./publication";
import { pendingProjection } from "../worker/media-completion";

export function movieRoots(root: string, serverViewRoot: string) {
  if (!path.isAbsolute(root) || !path.isAbsolute(serverViewRoot))
    throw new Error("Movie roots must be absolute paths");
  return {
    contentRoot: path.join(root, "objects"),
    viewRoot: path.join(root, "views", "plex", "movies"),
    serverViewRoot,
  };
}
export function movieConfigurationIdentity(ctx: WorkerContext, services: MovieServices): string {
  const settings = ctx.getSettings();
  return createHash("sha256")
    .update(
      JSON.stringify([
        settings.movies.managedRoot,
        services.client.id,
        settings.movies.plexUrl,
        settings.movies.plexSectionId,
        settings.movies.plexViewPath,
      ]),
    )
    .digest("hex");
}

export async function prepareMovie(
  ctx: WorkerContext,
  job: JobRow,
  services: MovieServices,
) {
  const repo = ctx.repo.movies;
  const settings = ctx.getSettings();
  const configuredRoots = () => movieRoots(settings.movies.managedRoot, settings.movies.plexViewPath);
  const acquisition = await openVideoAttempt(ctx,job,repo,configuredRoots,roots => movieViewEntries(repo,roots));
  if (!acquisition) return null;
  const target = repo.target(acquisition.target_id);
  const movie = target && repo.movie(target.movie_id);
  if (!target || !movie) throw Error("Invalid movie acquisition identity");
  const roots = configuredRoots();
  const configuration = await durableStep(ctx, "movie:configuration", () =>
    movieConfigurationIdentity(ctx,services),
  );
  const active = () => {
    ctx.assertOperationActive?.();
    ctx.execution?.assertActive();
    if (movieConfigurationIdentity(ctx,services) !== configuration)
      throw new Error(
        "Movie storage/client configuration changed; start a new acquisition",
      );
    const demand = repo.demand(target);
    if (!demand.claims.length)
      throw new Error("All requests for this target were withdrawn");
    if (demand.evicted)
      throw new Error("Movie target is intentionally evicted; only an explicit re-request restores demand");
  };
  active();
  // Search inputs may be cached. A later committed effect always supersedes
  // the corresponding state in that initial snapshot.
  const { manualOffer, feedOffers, ...pinned } = readMovieIntake(acquisition.decision_json) ?? {};
  const verifying = pendingProjection(ctx);
  if (verifying && (verifying.acquisitionId !== acquisition.id || verifying.configuration !== configuration ||
      verifying.items.length !== 1 || verifying.items[0] !== target.id ||
      verifying.versionId !== (pinned.publication?.versionId ?? pinned.reusedVersionId)))
    throw new Error("Pending movie publication changed identity");
  const manual = { manualOffer, feedOffers };
  const initial = await durableStep(ctx, "movie:target-snapshot", () => {
    const repairs = ctx.repo.contentLoss.retryDownloads({ namespace: "movie-target", id: String(target.id) });
    const retry = new Set(repairs.map(d => d.offer_key));
    // Eviction permits selection again, not missing-seed recovery.
    const retired = target.active_version_id === null
      ? ctx.repo.releaseHealth.importedMovieSources(target.id, ctx.repo.retention.retiredFileIds(target.id))
      : null;
    const prior = repo.downloads(target.id).filter(download => !retry.has(download.offer_key) && !retired?.has(download.id));
    return {
    policy: JSON.parse(target.policy_json),
    current: target.active_version_id
      ? repo.version(target.active_version_id)!.facts
      : null,
    currentVersionId: target.active_version_id,
    priorKeys: prior.map(download => download.offer_key),
    priorHashes: prior.map(download => download.native_id),
    lossRecoveryKeys: [...retry],
  }; });
  const policy = videoQualityPolicySchema.parse(initial.policy);
  // Compare inside the transaction that commits a new choice. Do not
  // prevent reconciliation of an add the client may have accepted already.
  const assertChoice = () => {
    active();
    const latest = repo.target(target.id);
    const row = repo.acquisition(acquisition.id);
    const selected = row && readMovieIntake(row.decision_json)?.manualOffer;
    if (!row || row.finished_at || row.job_id !== job.id ||
        selected?.key !== manualOffer?.key || selected?.infoHash !== manualOffer?.infoHash ||
        latest?.revision !== target.revision || latest.active_version_id !== initial.currentVersionId ||
        latest.policy_json !== target.policy_json)
      throw new Error("Movie selection changed during review");
  };
  const current = initial.current;
  const replacingNukedCurrent = () => Boolean(current &&
    ctx.repo.releaseHealth.currentMovieNuke(target.id)?.versionId ===
      (initial.currentVersionId ?? target.active_version_id));
  const improvesOrRepairs = (facts: Parameters<typeof evaluateVideoQuality>[1]) => !current ||
    (replacingNukedCurrent()
      ? assessConfirmedNukeReplacement(policy, current, facts).allowed
      : assessVideoUpgrade(policy, current, facts).upgrade);
  const history = await startReview(ctx,job,"movie",acquisition.id,roots,active,initial,manualOffer?.key);
  const emit = (
    key: string,
    stage: Parameters<typeof repo.event>[3],
    message: string,
  ) => {
    active();
    repo.event(
      target.id,
      acquisition.id,
      `acquisition:${acquisition.id}:${key}`,
      stage,
      message,
    );
    ctx.onAcquisitionChange?.();
  };
  return {
    ctx, job, services, repo, acquisition, target, movie, settings, roots, configuration,
    active, assertChoice, manual, pinned, initial, policy, current, replacingNukedCurrent, improvesOrRepairs, emit,
    history,
  };
}

export type MovieRun = NonNullable<Awaited<ReturnType<typeof prepareMovie>>>;
