import type { Claim } from "../db/operations";
import { acquireTv } from "../tv/acquisition";
import { inspectionSchema, tvAttachment, tvRegistration, type TvInspectionStore } from "../tv/inspection";
import { configuredTvServices, type TvServices } from "../tv/runtime";
import { assertTvRegistration } from "../tv/acquisition-input";
import { settleWithdrawnAdd } from "./settle-add";
import type { WorkerContext } from "./context";
import { withAcquisitionProgress } from "./transfer-wait";
import { runJobOperation } from "./job-operation";

export async function advanceTv(ctx: Pick<WorkerContext, "repo" | "modelProvider" | "getSettings" | "onPlexChange" | "downloadNetworkAvailable" | "onAcquisitionChange">,
  claim: Claim, services?: TvServices, afterBatch?: TvInspectionStore["afterBatch"]) {
  if (claim.kind !== "tv_acquire") throw new Error("Invalid TV operation");
  await runJobOperation(ctx.repo, claim, "tv-acquisition-failed", async (repo, job, active) => {
    if (claim.stage === "settle-add") {
      const pin = tvRegistration.parse(JSON.parse(claim.state_json ?? "null"));
      const current = services ?? configuredTvServices(ctx.getSettings(),ctx.modelProvider,repo);
      return settleWithdrawnAdd(repo,job,claim,active,{
        pin, client: current.client, records: repo.tv, root: ctx.getSettings().tv.managedRoot, owner: "Podible TV",
        validate() { assertTvRegistration({ ...ctx, repo },current,pin); },
      });
    }
    return withAcquisitionProgress(repo.operations, claim, {
      registration: tvRegistration, attachment: tvAttachment, inspection: inspectionSchema,
    }, (waits, progress) => acquireTv({
      repo, ...waits, modelProvider: ctx.modelProvider, getSettings: ctx.getSettings, tvServices: services, assertOperationActive: active,
      onPlexChange: ctx.onPlexChange, downloadNetworkAvailable: ctx.downloadNetworkAvailable, onAcquisitionChange: ctx.onAcquisitionChange,
    }, job, services, {
      ...progress,
      verifiedPrefill(downloadId, localBytes) {
        const attachment = progress.attachment;
        if (!attachment || attachment.downloadId !== downloadId || attachment.shared)
          throw new Error("Season pack prefill requires a private attachment");
        progress.bind({ ...attachment, localBytes });
      },
      afterBatch,
    }));
  });
}
