import type { TvInspectionStore } from "./inspection";
import { restoreDownload } from "../worker/attach-download";
import { discover, type Program, type Evidence, type Checkpoints } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import { type WorkerContext } from "../worker/context";
import { configuredTvServices, type TvServices } from "./runtime";
import { completeTvSource, tvSourceFiles } from "./source-reuse";

import { prepareTv } from "./acquisition-input";
import { publication } from "./acquisition-publication";
import { search, type Attempt } from "./acquisition-search";
import { transfer } from "./acquisition-transfer";
import { importStages } from "./acquisition-import";

export { queueTvAcquisition, queueTvSeasons, tvAcquisitionBatch } from "./acquisition-input";

export async function* planTv(ctx: WorkerContext, job: JobRow, services: TvServices = ctx.tvServices ?? configuredTvServices(ctx.getSettings(), ctx.modelProvider, ctx.repo),
  inspections?: TvInspectionStore): Program {
  const run = await prepareTv(ctx, job, services, inspections);
  if (!run) return "done";
  if (run.snapshot.consumedSources) run.emit("sources-consumed", "retained", `Skipped ${run.snapshot.consumedSources} verified source(s): no unused playable members for missing requested episodes`);
  const { acquisition, repo, settings, resumeInspection, pending, adding, active, episodes, history } = run;
  const choices = search(run);
  const { publish, stagedVersion } = publication(run, choices.readRanking);
  const { discovery, select, exhausted } = choices;
  const { layout, attach, download } = transfer(run, choices);
  const { inspect, claim, checkBinding } = importStages(run);

  type Source = Evidence<typeof download> & { inspection?: NonNullable<typeof resumeInspection> };
  const stages = {
    items: episodes.map(episode => ({ media: "tv" as const, id: episode.id })), assertActive: active,
    download, inspect: (input: Source) => inspect(input, input.inspection),
    claim, publish, stagedVersion,
  };
  const checkpoints: Checkpoints<Attempt,Parameters<typeof attach>[0],Parameters<typeof download>[0],Source> = {
    history, isBlocked: source => ctx.repo.releaseHealth.isOfferBlocked(source),
    registration: adding && {
      position:adding.attempt, key:adding.offer.key, infoHash:adding.cache.infoHash,
      read(plan) {
        if (adding.clientId !== services.client.id) throw new Error("TV registration changed");
        return { ...adding,kind:"new",plan };
      },
    },
    transfer: pending && {
      position:pending.attempt, key:pending.source.offerKey, infoHash:pending.source.ref.nativeId,
      async read(plan) {
        const { source, reason } = pending;
        if (source.ref.clientId !== services.client.id) throw new Error("TV transfer changed");
        const attachment = await restoreDownload({
          records:repo, client:services.client, layout, acquisitionId:acquisition.id, assertActive:active,
          linked:() => repo.acquisitionDownloads(acquisition.id), downloadId:pending.downloadId,
          location:source.location, infoHash:source.ref.nativeId, shared:pending.shared,
        });
        const offer = { key:source.offerKey, title:source.title, provider:source.provider };
        return {kind:"new",plan,...attachment,offer,reason,metadata:source.manifest};
      },
    },
    inspection: resumeInspection && {
      key:resumeInspection.source.offerKey, infoHash:resumeInspection.source.ref.nativeId,
      position:resumeInspection.reusable ? {
        retained: plan => plan.prefix === resumeInspection.prefix &&
          plan.source?.ref.nativeId === resumeInspection.source.ref.nativeId &&
          plan.source.ref.clientId === resumeInspection.source.ref.clientId,
      } : resumeInspection.attempt,
      validate() {
        checkBinding(resumeInspection);
        const {attempt,prefix,reusable} = resumeInspection;
        if (prefix !== `tv:${reusable ? "reuse" : "attempt"}:${attempt}`) throw new Error("Invalid TV inspection position");
      },
      async read() {
        const { source,attempt,prefix,skipFileIndexes,reusable } = resumeInspection;
        if (!completeTvSource(source,await services.client.inspect(source.ref)))
          throw new Error("TV source no longer belongs to this acquisition");
        active();
        const prepared = await tvSourceFiles(source,services.client,settings.tv.managedRoot);
        const releaseEvidence = { key:source.offerKey, title:source.title, provider:source.provider };
        // A different retained pack can occupy the same position after a restart.
        return { attempt,prefix,skipFileIndexes,reusable,prepared,releaseEvidence,inspection:resumeInspection };
      },
    },
  };
  yield discover({ ...stages, discovery, select, attach, exhausted, checkpoints,
    recovery: {
      transaction: decide => ctx.repo.transaction(decide),
      substitution: "allowed",
      clearAbsentRegistration() {
        if (!adding || inspections?.adding !== adding)
          throw new Error("TV registration changed during reconciliation");
        // Standalone inspection stores have no operation checkpoint.
        if (inspections.clearRegistration) inspections.clearRegistration("acquire");
        else if (ctx.assertOperationActive) throw new Error("Missing TV registration checkpoint writer");
      },
      record(rejection,action) {
        const committed = history.record(rejection,action);
        return committed;
      },
    },
  });
  return "done";
}
