import type { Claim } from "../db/operations";
import { acquireTv } from "../tv/acquisition";
import { inspectionSchema, tvAttachment, type TvInspectionStore } from "../tv/inspection";
import type { TvServices } from "../tv/runtime";
import type { WorkerContext } from "./context";
import { transferAttachment, withVideoWaits } from "./transfer-wait";
import { runJobOperation } from "./job-operation";

export async function advanceTv(ctx: Pick<WorkerContext, "repo" | "modelProvider" | "getSettings" | "downloadNetworkAvailable" | "onAcquisitionChange">,
  claim: Claim, services?: TvServices, afterBatch?: TvInspectionStore["afterBatch"]) {
  if (claim.kind !== "tv_acquire" || !["acquire", "attached", "observe-transfer", "inspect", "wait-provider"].includes(claim.stage)) throw new Error("Invalid TV operation");
  await runJobOperation(ctx.repo, claim, "tv-acquisition-failed", async (repo, job, active) => {
    const saved = claim.state_json ? JSON.parse(claim.state_json) : null;
    let attachment = claim.stage === "attached" ? tvAttachment.parse(saved)
      : claim.stage === "observe-transfer" ? tvAttachment.parse(transferAttachment(claim)) : undefined;
    return withVideoWaits(repo.operations, claim, waits => acquireTv({
      repo, ...waits, modelProvider: ctx.modelProvider, getSettings: ctx.getSettings, tvServices: services, assertOperationActive: active,
      downloadNetworkAvailable: ctx.downloadNetworkAvailable, onAcquisitionChange: ctx.onAcquisitionChange,
    }, job, services, {
      resume: claim.stage === "inspect" ? inspectionSchema.parse(saved) : undefined,
      attachment,
      bind(value) {
        attachment = tvAttachment.parse(value);
        repo.operations.checkpoint(claim, attachment, "attached");
      },
      save(value) { repo.operations.checkpoint(claim, inspectionSchema.parse(value), "inspect"); },
      afterBatch,
    }), () => attachment);
  });
}
