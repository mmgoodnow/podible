import { runJobOperation } from "./job-operation";
import type { Claim } from "../db/operations";
import { acquireMovie } from "../movies/acquisition";
import { configuredMovieServices } from "../movies/runtime";
import type { MovieServices } from "../movies/operations";
import type { WorkerContext } from "./context";
import { withAcquisitionWaits } from "./transfer-wait";

type MovieContext = Pick<WorkerContext, "repo" | "modelProvider" | "getSettings" | "onPlexChange" | "downloadNetworkAvailable" | "onAcquisitionChange">;

export async function advanceMovie(ctx: MovieContext, claim: Claim, override?: MovieServices) {
  if (claim.kind !== "movie_acquire")
    throw new Error("Invalid movie operation");
  await runJobOperation(ctx.repo, claim, "movie-acquisition-failed", (repo, job, active) => {
    const services = override ?? configuredMovieServices(ctx.getSettings(), ctx.modelProvider, repo);
    return withAcquisitionWaits(repo.operations, claim, waits => acquireMovie({
      repo, getSettings: ctx.getSettings, movieServices: services, ...waits,
      onPlexChange: ctx.onPlexChange, onAcquisitionChange: ctx.onAcquisitionChange, downloadNetworkAvailable: ctx.downloadNetworkAvailable,
      assertOperationActive: active,
    }, job, services));
  });
}
