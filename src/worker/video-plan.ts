import { movieSelection, tvSelection } from "./video-selection";
import { movieTransfer, tvTransfer } from "./video-transfer";
import { movieImport, tvImport } from "./video-import";
import { moviePublication, tvPublication } from "./publish-versions";
import { prepared, type Checkpoints, type Evidence, type MediaAdapter } from "@podible/engine/acquisition";
import { restoreDownload } from "./attach-download";
import { durableStep, type WorkerContext } from "./context";
import type { InspectionProgress } from "./transfer-wait";
import type { JobRow } from "../app-types";
import { fingerprint } from "../media/ranking";
import { prepareMovie, type MovieRun } from "../movies/acquisition-input";
import type { MovieServices } from "../movies/operations";
import type { MovieInspection } from "../movies/acquisition-state";
import { prepareTv, type TvRun } from "../tv/acquisition-input";
import type { TvInspectionStore } from "../tv/inspection";
import { configuredTvServices, type TvServices } from "../tv/runtime";
import { completeTvSource, tvSourceFiles } from "../tv/source-reuse";


type Attachment = Awaited<ReturnType<typeof restoreDownload>>;
type Restore = Parameters<typeof restoreDownload>[0];
type Pending = Pick<Restore, "downloadId" | "location" | "infoHash" | "shared" | "linked"> & {
  key:string; attempt:number;
};
type Add = {attempt:number; clientId:string; offer:{key:string}; cache:{infoHash:string}};

// Resume from the last confirmed effect. Reconstruct the client binding here,
// before a caller can operate on a transfer or inspect its files.
function videoPlan<A,R,D,S,I,V>(run: MovieRun | TvRun, ports:MediaAdapter<A,R,D,S,I,V>, state:{
  layout: Restore["layout"];
  adding?: Add;
  register(attempt:A):R;
  pending?: Pending;
  restore(attempt:A, attachment:Attachment):D;
  inspection?:Checkpoints<A,R,D,S>["inspection"];
  resumeInspection?(attachment:Attachment):S;
  clear():void;
  rejected?():void;
  fixed?:boolean;
  stop?():void;
}) {
  const {ctx,history,active,services:{client},repo,acquisition} = run;
  const {adding,pending,resumeInspection} = state;
  const restore = (pin:Pending) => restoreDownload({...pin,records:repo,client,layout:state.layout,
    acquisitionId:acquisition.id,assertActive:active});
  const inspection = resumeInspection && pending ? {
    key:pending.key, infoHash:pending.infoHash, position:pending.attempt,
    read:async () => resumeInspection(await restore(pending)),
  } : state.inspection;
  const checkpoints: Checkpoints<A,R,D,S> = {
    history, isBlocked: source => ctx.repo.releaseHealth.isOfferBlocked(source),
    registration: adding && {
      position:adding.attempt, key:adding.offer.key, infoHash:adding.cache.infoHash,
      read(attempt) {
        if (adding.clientId !== client.id) throw Error("Registration client changed");
        return state.register(attempt);
      },
    },
    transfer: !inspection && pending ? {
      position:pending.attempt, key:pending.key, infoHash:pending.infoHash,
      async read(attempt) {
        return state.restore(attempt,await restore(pending));
      },
    } : undefined,
    inspection,
  };
  return prepared({...ports,checkpoints,recovery:{
    transaction: decide => ctx.repo.transaction(decide),
    substitution: state.fixed ? "fixed" : "allowed",
    clearAbsentRegistration: state.clear,
    record(rejection,action) {
      state.rejected?.();
      const committed = history.record(rejection,action);
      if (committed === "stop") state.stop?.();
      return committed;
    },
  }});
}


export async function movieInputs(ctx:WorkerContext, job:JobRow, services:MovieServices, inspections?:InspectionProgress<MovieInspection>) {
  const run = await prepareMovie(ctx,job,services);
  if (!run) return null;
  const {repo,acquisition,target,configuration,active,pinned,current,emit} = run;
  const {select,canReplace,discovery,exhausted} = movieSelection(run);
  const {layout,attach,download} = movieTransfer(run,canReplace);
  const {adding,transfer:pending} = pinned;
  if (inspections?.resume && (!pending || fingerprint(pending) !== inspections.resume.binding))
    throw Error("Movie inspection binding changed");
  function restore(attachment:Attachment) {
    if (!pending || pending.configuration !== configuration || pending.revision !== target.revision ||
        pending.jobId !== job.id || pending.acquisitionId !== acquisition.id || pending.targetId !== target.id)
      throw Error("Movie transfer no longer matches its request");
    const {metadata,selection,offer,attempt} = pending;
    return {...attachment,attempt,metadata,selection,offer,prefix:"movie:attempt:"+attempt};
  }
  return videoPlan(run,{
    items:[{media:"movie",id:target.id}], assertActive:active, discovery,exhausted,
    select,attach,download,...movieImport(run,inspections),...moviePublication(run),
  },{
    layout, adding, fixed:!!run.manual.manualOffer,
    register(attempt) {
      if (!adding || adding.jobId !== job.id || adding.acquisitionId !== acquisition.id || adding.targetId !== target.id ||
          adding.configuration !== configuration || adding.revision !== target.revision)
        throw Error("Movie registration no longer matches its request");
      return {...adding,prefix:"movie:attempt:"+attempt};
    },
    pending:pending && {...pending,key:pending.offer.key,infoHash:pending.metadata.infoHash,
      linked:() => repo.downloads(target.id,acquisition.id)},
    restore:(_,attachment) => restore(attachment),
    resumeInspection: inspections?.resume ? restore : undefined,
    clear() {
      if (!adding || repo.acquisition(acquisition.id)?.decision_json !== acquisition.decision_json)
        throw Error("Movie registration changed during reconciliation");
      repo.decision(acquisition.id,{...run.manual,attempt:adding.attempt,selection:adding.selection});
    },
    rejected:() => inspections?.clear("acquire"),
    stop() {
      emit("manual-rejected",current ? "retained" : "blocked",
        "The selected release couldn't be used. Choose another release to try again.");
      repo.finishAcquisition(acquisition.id);
    },
  });
}

export async function tvInputs(ctx: WorkerContext, job: JobRow, services: TvServices = ctx.tvServices ?? configuredTvServices(ctx.getSettings(), ctx.modelProvider, ctx.repo),
  inspections?: TvInspectionStore) {
  const run = await prepareTv(ctx, job, services, inspections);
  if (!run) return null;
  if (run.snapshot.consumedSources) run.emit("sources-consumed", "retained", `Skipped ${run.snapshot.consumedSources} verified source(s): no unused playable members for missing requested episodes`);
  const { acquisition, repo, settings, resumeInspection, pending, adding, active, episodes } = run;

  const choices = tvSelection(run);
  const {discovery,select,exhausted} = choices;
  const {layout,attach,download} = tvTransfer(run,choices);
  const {inspect,claim,checkBinding} = tvImport(run);
  type Source = Evidence<typeof download> & {inspection?:NonNullable<typeof resumeInspection>};
  return videoPlan(run,{
    items:episodes.map(ep => ({media:"tv" as const,id:ep.id})), assertActive:active,
    discovery,select,exhausted,attach,download,inspect:(input:Source) => inspect(input,input.inspection),
    claim,...tvPublication(run,choices.readRanking),
  },{
    layout, adding,
    register(plan) {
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
        const prepared = await tvSourceFiles(source,services.client,settings.tv.managedRoot);
        const releaseEvidence = { key:source.offerKey, title:source.title, provider:source.provider };
        // A different retained pack can occupy the same position after a restart.
        return { attempt,prefix,skipFileIndexes,reusable,prepared,releaseEvidence,inspection:resumeInspection };
      },
    },
    clear() {
      if (!adding || inspections?.adding !== adding) throw Error("TV registration changed during reconciliation");
      if (inspections.clearRegistration) inspections.clearRegistration("acquire");
      else if (ctx.assertOperationActive) throw Error("Missing TV registration checkpoint writer");
    },
  });
}
