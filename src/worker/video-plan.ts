import { movieSelection, tvSelection, type Attempt } from "./video-selection";
import { movieTransfer, tvTransfer, type MovieProgress, type TvDownload } from "./video-transfer";
import { movieImport, tvImport } from "./video-import";
import { moviePublication, tvPublication } from "./publish-versions";
import { prepared, RejectedRelease } from "@podible/engine/acquisition";
import { restoreDownload } from "./attach-download";
import { transferSteps } from "./download-plan";
import { acquisitionInput } from "./acquisition-input";
import { type WorkerContext } from "./context";
import type { JobRow } from "../app-types";
import { fingerprint } from "../media/ranking";
import { prepareMovie } from "../movies/acquisition-input";
import type { MovieServices } from "../movies/operations";
import { prepareTv } from "../tv/acquisition-input";
import type { TvInspectionStore } from "../tv/inspection";
import { type TvServices } from "../tv/runtime";
import { completeTvSource } from "../tv/source-reuse";


function releaseSource(progress:{clear(stage:string):void;clearRegistration(stage:string):void},unchanged:()=>boolean) {
  return {
    clearAbsentRegistration() {
      if (!unchanged()) throw Error("Registration changed during reconciliation");
      progress.clearRegistration("acquire");
    },
    clear:()=>progress.clear("acquire"),
  };
}


export async function movieInputs(ctx:WorkerContext, job:JobRow, services:MovieServices, inspections:MovieProgress) {
  const run = await prepareMovie(ctx,job,services);
  if (!run) return null;
  const {repo,acquisition,target,configuration} = run;
  const choices = movieSelection(run);
  const {layout,registration,observation} = movieTransfer(run,choices.canReplace,inspections);
  const pending = inspections.resume?.transfer ?? inspections.attachment;
  const {adding} = inspections;
  if (inspections.resume && (!pending || fingerprint(pending) !== inspections.resume.binding))
    throw Error("Movie inspection binding changed");
  const transfer = pending && {
    position:pending.attempt,key:pending.offer.key,infoHash:pending.metadata.infoHash,
    async read() {
      if (pending.configuration !== configuration || pending.revision !== target.revision ||
          pending.jobId !== job.id || pending.acquisitionId !== acquisition.id || pending.targetId !== target.id)
        throw Error("Movie transfer no longer matches its request");
      const {metadata,selection,offer,attempt} = pending;
      const attachment = await restoreDownload({...pending,infoHash:metadata.infoHash,layout,records:repo,
        client:services.client,assertActive:run.active,linked:()=>repo.downloads(target.id,acquisition.id)});
      return {...attachment,attempt,metadata,selection,offer,prefix:"movie:attempt:"+attempt};
    },
  };
  return prepared(acquisitionInput(ctx.repo,run.history,{
    items:run.subject.items,assertActive:run.subject.assertActive,...choices,
    ...transferSteps(ctx.repo,{registration,observation}),
    ...movieImport(run,inspections),...moviePublication(run),
    checkpoints:{
      registration:adding && {
        position:adding.attempt,key:adding.offer.key,infoHash:adding.cache.infoHash,
        read(attempt:number) {
          if (adding.clientId !== services.client.id) throw Error("Registration client changed");
          if (adding.jobId !== job.id || adding.acquisitionId !== acquisition.id || adding.targetId !== target.id ||
              adding.configuration !== configuration || adding.revision !== target.revision)
            throw Error("Movie registration no longer matches its request");
          return {...adding,prefix:"movie:attempt:"+attempt};
        },
      },
      transfer:inspections.resume ? undefined : transfer,
      inspection:inspections.resume && transfer,
    },
  },{
    fixed:!!run.manual.manualOffer,
    ...releaseSource(inspections,()=>!!adding && repo.acquisition(acquisition.id)?.decision_json === acquisition.decision_json),
  }));
}

export async function tvInputs(ctx: WorkerContext, job: JobRow, services: TvServices,
  inspections: TvInspectionStore) {
  const run = await prepareTv(ctx, job, services, inspections);
  if (!run) return null;
  if (run.snapshot.consumedSources) run.emit("sources-consumed", "retained", `Skipped ${run.snapshot.consumedSources} verified source(s): no unused playable members for missing requested episodes`);
  const { acquisition, repo, resumeInspection, pending, adding, active,subject,policy,promotion,episodeKey } = run;

  const choices = tvSelection(run);
  const {layout,registration,observation} = tvTransfer(run,choices);
  const {inspect,claim,checkBinding} = tvImport(run);
  type Source = TvDownload & {inspection?:NonNullable<typeof resumeInspection>};
  async function inspectSource(input:Source) {
    const result = await inspect(input,input.inspection);
    if (result === "done" || result instanceof RejectedRelease) return result;
    const {key,provider} = input.releaseEvidence;
    const listing = {id:key,provider,externalId:input.source.offerKey};
    // A shared file is indivisible. Independent files can survive a denied
    // member, but a season replacement must still cover the entire roster.
    const eligible = result.eligible.filter(({file,mapping,facts}) => {
      const files = [{id:String(file.index),path:file.name,sizeBytes:file.sizeBytes}];
      return mapping.episodeIds.every(id =>
        subject.assess(episodeKey(id),[listing],{phase:"imported",files},
          {policy,facts,current:null,confirmedDefect:false}).eligibility === "eligible");
    });
    if (!eligible.length || (promotion && eligible.length !== result.eligible.length))
      return new RejectedRelease(promotion ? "coverage" : input.reusable ? "reuse" : "invalid-files",
        key,input.source.ref.nativeId);
    return {...result,eligible};
  }
  return prepared(acquisitionInput(ctx.repo,run.history,{
    items:run.subject.items,assertActive:run.subject.assertActive,...choices,
    ...transferSteps(ctx.repo,{registration,observation}),
    inspect:inspectSource,claim,...tvPublication(run,choices.readRanking),
    checkpoints:{
      registration:adding && {
        position:adding.attempt,key:adding.offer.key,infoHash:adding.cache.infoHash,
        read(plan:Attempt) {
          if (adding.clientId !== services.client.id) throw Error("Registration client changed");
          return {...adding,kind:"new" as const,plan};
        },
      },
      transfer:pending && {
        position:pending.attempt,key:pending.source.offerKey,infoHash:pending.source.ref.nativeId,
        async read(plan:Attempt) {
          const {source,reason} = pending;
          if (source.ref.clientId !== services.client.id) throw Error("TV transfer changed");
          const attachment = await restoreDownload({...pending,layout,records:repo,client:services.client,
            acquisitionId:acquisition.id,assertActive:active,infoHash:source.ref.nativeId,
            location:source.location,linked:()=>repo.acquisitionDownloads(acquisition.id)});
          const offer = {key:source.offerKey,title:source.title,provider:source.provider};
          return {kind:"new" as const,plan,...attachment,offer,reason,metadata:source.manifest};
        },
      },
      inspection: resumeInspection && {
        key:resumeInspection.source.offerKey, infoHash:resumeInspection.source.ref.nativeId,
        position:resumeInspection.reusable ? {
          retained: (plan:Attempt) => plan.prefix === resumeInspection.prefix &&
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
          const releaseEvidence = { key:source.offerKey, title:source.title, provider:source.provider };
          // A different retained pack can occupy the same position after a restart.
          return { attempt,prefix,skipFileIndexes,reusable,source,releaseEvidence,inspection:resumeInspection };
        },
      },
    },
  },releaseSource(inspections,()=>!!adding && inspections.adding === adding)));
}
