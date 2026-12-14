import type { Claim } from "../db/operations";
import { acquireTv } from "../tv/acquisition";
import { inspectionSchema, type TvInspectionStore } from "../tv/inspection";
import type { TvServices } from "../tv/runtime";
import type { WorkerContext } from "./context";
import { runJobOperation } from "./job-operation";

export async function advanceTv(ctx: Pick<WorkerContext, "repo" | "getSettings" | "downloadNetworkAvailable" | "onAcquisitionChange">,
  claim: Claim, services: TvServices, afterBatch?: TvInspectionStore["afterBatch"]) {
  if (claim.kind !== "tv_acquire" || claim.stage !== "acquire") throw new Error("Invalid TV operation");
  await runJobOperation(ctx.repo, claim, "tv-acquisition-failed", async (repo, job, active) => {
    await acquireTv({ repo, getSettings: ctx.getSettings, tvServices: services, assertOperationActive: active,
      downloadNetworkAvailable: ctx.downloadNetworkAvailable, onAcquisitionChange: ctx.onAcquisitionChange }, job, services, {
      resume: claim.state_json ? inspectionSchema.parse(JSON.parse(claim.state_json)) : undefined,
      save(value) { repo.operations.checkpoint(claim, inspectionSchema.parse(value)); },
      afterBatch,
    });
    return { to: "done" };
  });
}
