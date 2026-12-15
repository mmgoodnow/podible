import { runJobOperation } from "./job-operation";
import type { Claim } from "../db/operations";
import { acquireMovie, movieConfigurationIdentity } from "../movies/acquisition";
import { addIntent } from "../movies/acquisition-state";
import { configuredMovieServices } from "../movies/runtime";
import type { MovieServices } from "../movies/operations";
import type { WorkerContext } from "./context";
import { withAcquisitionWaits } from "./transfer-wait";
import { settleWithdrawnAdd } from "./settle-add";

type MovieContext = Pick<WorkerContext, "repo" | "modelProvider" | "getSettings" | "onPlexChange" | "downloadNetworkAvailable" | "onAcquisitionChange">;

export async function advanceMovie(ctx: MovieContext, claim: Claim, override?: MovieServices) {
  if (claim.kind !== "movie_acquire")
    throw new Error("Invalid movie operation");
  await runJobOperation(ctx.repo, claim, "movie-acquisition-failed", (repo, job, active) => {
    const services = override ?? configuredMovieServices(ctx.getSettings(), ctx.modelProvider, repo);
    if (claim.stage === "settle-add") {
      const pin = addIntent.parse(JSON.parse(claim.state_json ?? "null"));
      return settleWithdrawnAdd(repo,job,claim,active,{
        pin, client: services.client, records: repo.movies, root: ctx.getSettings().movies.managedRoot, owner: "Podible Movies",
        validate(targetId) {
          if (pin.jobId !== job.id || pin.targetId !== targetId ||
              pin.configuration !== movieConfigurationIdentity({ ...ctx, repo, movieServices: services }))
            throw new Error("Movie registration no longer matches its request");
        },
      });
    }
    return withAcquisitionWaits(repo.operations, claim, waits => acquireMovie({
      repo, getSettings: ctx.getSettings, movieServices: services, ...waits,
      onPlexChange: ctx.onPlexChange, onAcquisitionChange: ctx.onAcquisitionChange, downloadNetworkAvailable: ctx.downloadNetworkAvailable,
      assertOperationActive: active,
    }, job, services));
  });
}
