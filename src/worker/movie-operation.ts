import { runJobOperation } from "./job-operation";
import type { Claim } from "../db/operations";
import { acquireMovie } from "../movies/acquisition";
import type { MovieServices } from "../movies/operations";
import type { WorkerContext } from "./context";
import { withVideoWaits } from "./transfer-wait";

type MovieContext = Pick<WorkerContext, "repo" | "getSettings" | "downloadNetworkAvailable" | "onAcquisitionChange">;

export async function advanceMovie(ctx: MovieContext, claim: Claim, services: MovieServices) {
  if (claim.kind !== "movie_acquire" || !["acquire", "wait-provider", "observe-transfer"].includes(claim.stage))
    throw new Error("Invalid movie operation");
  await runJobOperation(ctx.repo, claim, "movie-acquisition-failed", (repo, job, active) =>
    withVideoWaits(repo.operations, claim, waits => acquireMovie({
      repo, getSettings: ctx.getSettings, movieServices: services, ...waits,
      onAcquisitionChange: ctx.onAcquisitionChange, downloadNetworkAvailable: ctx.downloadNetworkAvailable,
      assertOperationActive: active,
    }, job, services)));
}
