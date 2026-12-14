import { runJobOperation } from "./job-operation";
import type { Claim } from "../db/operations";
import { acquireMovie } from "../movies/acquisition";
import type { MovieServices } from "../movies/operations";
import type { WorkerContext } from "./context";
import { withTransferWait } from "./transfer-wait";

type MovieContext = Pick<WorkerContext, "repo" | "getSettings" | "downloadNetworkAvailable" | "onAcquisitionChange">;

export async function advanceMovie(ctx: MovieContext, claim: Claim, services: MovieServices) {
  if (claim.kind !== "movie_acquire" || !["acquire", "wait-provider", "observe-transfer"].includes(claim.stage))
    throw new Error("Invalid movie operation");
  await runJobOperation(ctx.repo, claim, "movie-acquisition-failed", async (repo, job, active) => {
    const deferred = new Error("Provider deferred");
    try {
      const outcome = await withTransferWait(repo.operations, claim, transferWait => acquireMovie({
        repo, getSettings: ctx.getSettings, movieServices: services, transferWait,
        onAcquisitionChange: ctx.onAcquisitionChange, downloadNetworkAvailable: ctx.downloadNetworkAvailable,
        assertOperationActive: active,
        deferProvider(delay) {
          repo.operations.advance(claim, () => ({ to: "waiting", stage: "wait-provider", deadline: Date.now() + delay }));
          throw deferred;
        },
      }, job, services));
      return outcome.parked ? "parked" : { to: "done" };
    } catch (error) {
      if (error === deferred) return "parked";
      throw error;
    }
  });
}
