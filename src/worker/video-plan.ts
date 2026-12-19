import { movieSelection, tvSelection } from "./video-selection";
import { movieTransfer, tvTransfer, type MovieProgress, type TvDownload } from "./video-transfer";
import { movieImport, tvImport } from "./video-import";
import { moviePublication, tvPublication } from "./publish-versions";
import { itemKey } from "@podible/engine/item";
import { prepared, RejectedRelease, type Checkpoints } from "@podible/engine/acquisition";
import { restoreDownload } from "./attach-download";
import { acquisitionInput } from "./acquisition-input";
import { type WorkerContext } from "./context";
import type { JobRow } from "../app-types";
import { fingerprint } from "../media/ranking";
import { prepareMovie, type MovieRun } from "../movies/acquisition-input";
import type { MovieServices } from "../movies/operations";
import { prepareTv, type TvRun } from "../tv/acquisition-input";
import type { TvInspectionStore } from "../tv/inspection";
import { type TvServices } from "../tv/runtime";
import { completeTvSource } from "../tv/source-reuse";


type Attachment = Awaited<ReturnType<typeof restoreDownload>>;
type Restore = Parameters<typeof restoreDownload>[0];
type Pending = Pick<Restore, "downloadId" | "location" | "infoHash" | "shared" | "linked"> & {
  key:string; attempt:number;
};
type Add = {attempt:number; clientId:string; offer:{key:string}; cache:{infoHash:string}};

// Resume from the last confirmed effect. Reconstruct the client binding here,
// before a caller can operate on a transfer or inspect its files.
function restoreSource<A,R,D,S>(run:MovieRun|TvRun,state:{
  layout: Restore["layout"];
  adding?: Add;
  register(attempt:A):R;
  pending?: Pending;
  restore(attempt:A, attachment:Attachment):D;
  inspection?:Checkpoints<A,R,D,S>["inspection"];
  resumeInspection?(attachment:Attachment):S;
}) {
  const {active,services:{client},repo,acquisition} = run;
  const {adding,pending,resumeInspection} = state;
  const restore = (pin:Pending) => restoreDownload({...pin,records:repo,client,layout:state.layout,
    acquisitionId:acquisition.id,assertActive:active});
  const inspection = resumeInspection && pending ? {
    key:pending.key, infoHash:pending.infoHash, position:pending.attempt,
    read:async () => resumeInspection(await restore(pending)),
  } : state.inspection;
  return {
    registration: adding && {
      position:adding.attempt, key:adding.offer.key, infoHash:adding.cache.infoHash,
      read(attempt:A) {
        if (adding.clientId !== client.id) throw Error("Registration client changed");
        return state.register(attempt);
      },
    },
    transfer: !inspection && pending ? {
      position:pending.attempt, key:pending.key, infoHash:pending.infoHash,
      async read(attempt:A) {
        return state.restore(attempt,await restore(pending));
      },
    } : undefined,
    inspection,
  };
}

function releaseSource(progress:{clear(stage:string):void;clearRegistration(stage:string):void},unchanged:()=>boolean) {
  return {
    clearAbsentRegistration() {
      if (!unchanged()) throw Error("Registration changed during reconciliation");
      progress.clearRegistration("acquire");
    },
    rejection:(offer:import("@podible/engine/acquisition").RejectedRelease) => ({offer,save:() => progress.clear("acquire")}),
  };
}


export async function movieInputs(ctx:WorkerContext, job:JobRow, services:MovieServices, inspections:MovieProgress) {
  const run = await prepareMovie(ctx,job,services);
  if (!run) return null;
  const {repo,acquisition,target,configuration,current,emit} = run;
  const choices = movieSelection(run);
  const {layout,registration,observation} = movieTransfer(run,choices.canReplace,inspections);
  const pending = inspections.resume?.transfer ?? inspections.attachment;
  const {adding} = inspections;
  if (inspections.resume && (!pending || fingerprint(pending) !== inspections.resume.binding))
    throw Error("Movie inspection binding changed");
  function restore(attachment:Attachment) {
    if (!pending || pending.configuration !== configuration || pending.revision !== target.revision ||
        pending.jobId !== job.id || pending.acquisitionId !== acquisition.id || pending.targetId !== target.id)
      throw Error("Movie transfer no longer matches its request");
    const {metadata,selection,offer,attempt} = pending;
    return {...attachment,attempt,metadata,selection,offer,prefix:"movie:attempt:"+attempt};
  }
  return prepared(acquisitionInput(ctx.repo,run.history,{
    subject:run.subject,choices,transfer:{registration,observation},
    destination:{...movieImport(run,inspections),...moviePublication(run)},
  },restoreSource(run,{
    layout, adding,
    register(attempt:number) {
      if (!adding || adding.jobId !== job.id || adding.acquisitionId !== acquisition.id || adding.targetId !== target.id ||
          adding.configuration !== configuration || adding.revision !== target.revision)
        throw Error("Movie registration no longer matches its request");
      return {...adding,prefix:"movie:attempt:"+attempt};
    },
    pending:pending && {...pending,key:pending.offer.key,infoHash:pending.metadata.infoHash,
      linked:() => repo.downloads(target.id,acquisition.id)},
    restore:(_,attachment) => restore(attachment),
    resumeInspection: inspections.resume ? restore : undefined,
  }),{
    fixed:!!run.manual.manualOffer,
    ...releaseSource(inspections,()=>!!adding && repo.acquisition(acquisition.id)?.decision_json === acquisition.decision_json),
    stopped() {
      emit("manual-rejected",current ? "retained" : "blocked",
        "The selected release couldn't be used. Choose another release to try again.");
      repo.finishAcquisition(acquisition.id);
    },
  }));
}

export async function tvInputs(ctx: WorkerContext, job: JobRow, services: TvServices,
  inspections: TvInspectionStore) {
  const run = await prepareTv(ctx, job, services, inspections);
  if (!run) return null;
  if (run.snapshot.consumedSources) run.emit("sources-consumed", "retained", `Skipped ${run.snapshot.consumedSources} verified source(s): no unused playable members for missing requested episodes`);
  const { acquisition, repo, resumeInspection, pending, adding, active,subject,policy,promotion } = run;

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
        subject.assess(itemKey({media:"tv",id}),[listing],{phase:"imported",files},
          {policy,facts,current:null,confirmedDefect:false}).eligibility === "eligible");
    });
    if (!eligible.length || (promotion && eligible.length !== result.eligible.length))
      return new RejectedRelease(promotion ? "coverage" : input.reusable ? "reuse" : "invalid-files",
        key,input.source.ref.nativeId);
    return {...result,eligible};
  }
  type Attempt = Parameters<typeof choices.select>[0];
  return prepared(acquisitionInput(ctx.repo,run.history,{
    subject:run.subject,choices,transfer:{registration,observation},
    destination:{inspect:inspectSource,claim,...tvPublication(run,choices.readRanking)},
  },restoreSource(run,{
    layout, adding,
    register(plan:Attempt) {
      if (!adding) throw Error("Missing TV registration");
      return {...adding,kind:"new" as const,plan};
    },
    pending:pending && {...pending,key:pending.source.offerKey,infoHash:pending.source.ref.nativeId,
      location:pending.source.location,linked:() => repo.acquisitionDownloads(acquisition.id)},
    restore(plan,attachment) {
      if (!pending || pending.source.ref.clientId !== services.client.id) throw Error("TV transfer changed");
      const {source,reason} = pending;
      const offer = {key:source.offerKey,title:source.title,provider:source.provider};
      return {kind:"new" as const,plan,...attachment,offer,reason,metadata:source.manifest};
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
        const releaseEvidence = { key:source.offerKey, title:source.title, provider:source.provider };
        // A different retained pack can occupy the same position after a restart.
        return { attempt,prefix,skipFileIndexes,reusable,source,releaseEvidence,inspection:resumeInspection };
      },
    },
  }),releaseSource(inspections,()=>!!adding && inspections.adding === adding)));
}
