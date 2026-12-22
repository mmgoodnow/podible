import { acquire, acquisitionSubject, resume, type AcquisitionFacts } from "@podible/engine/acquisition";
import { providerRetryDelay } from "@podible/application/providers";
import type { Intent, SelectionGrant } from "./acquisition-types";
import { bookSelection, selectedBook, type PublicationTask, type BookRegistration } from "./book-selection";
import { bookRecovery } from "./book-recovery";
import { bookImportStages, type BookSource } from "./imports";
import { bookSettlement, type Pending, type Settlement } from "./book-registration";
import { readProgress, type Acquisition, type ProgressTask } from "./book-progress";
import { admission, orderedCandidates } from "./selection";
import { transferSteps, type WithRegistration } from "./download-plan";
import { prepareMovie, prepareTv, type MovieTask, type TvTask, type VideoJob } from "./video-attempt";
import { movieSelection, tvSelection } from "./video-selection";
import { movieTransfer, tvTransfer } from "./video-transfer";
import { movieImport, tvImport } from "./video-import";
import { moviePublication, tvPublication } from "./video-publication";
import { withdrawnRegistration, type WithdrawnVideo } from "./video-settlement";
import { recoverPublishedView, type CompletedVideo } from "./media-completion";
import { resumeRetirement } from "../media/torrent-retirement-worker";
import { orderedSettlement, BlockedRegistration } from "./ordered-transfer";
import { orderedDestination, orderedPublisher } from "./publish-versions";
import { orderedInventory, type Command, type Operation } from "./ordered-inventory";
import { assessChoice } from "./member-import";

type Request = Parameters<typeof bookSelection>[1];
export type BookTask = (SelectionGrant & Parameters<typeof bookSelection>[0] & {progress:ProgressTask;register:BookRegistration}) |
  Settlement | PublicationTask | {completed:true};
export type BookInput = (Acquisition & Request) | Request | Pending | null;
type Task = BookTask | Operation | WithRegistration<MovieTask | TvTask> | WithdrawnVideo | CompletedVideo;
type Input = BookInput | Command | VideoJob;

function releaseSource(progress:{clear(stage:string):void;clearRegistration(stage:string):void},unchanged:()=>boolean) {
  return {
    clearAbsentRegistration() {
      if (!unchanged()) throw Error("Registration changed during reconciliation");
      progress.clearRegistration("acquire");
    },
    clear:()=>progress.clear("acquire"),
  };
}

export async function readAcquisition(ctx:Task, input:Input):Promise<Intent|null> {
  function request<T,A,R,D,S,I,V,C=never>(
    store:Parameters<typeof admission>[0],
    source:Omit<AcquisitionFacts<T,A,R,D,S,I,V,C>,"admission"|"transaction"|"retryDelay">,
  ) {
    return acquire<T,A,R,D,S,I,V,C>({
      ...source, admission:admission(store),transaction:write=>store.transaction(write),
      retryDelay:providerRetryDelay,
    });
  }
  if (!input && "completed" in ctx) return null;
  if (!input) throw Error("Missing acquisition request");
  if ("identity" in input && "bind" in ctx && !("pin" in ctx))
    return {intent:"settle",check:bookSettlement(ctx,input)};
  if ("payload" in input && "selected" in ctx && "finish" in ctx)
    return {intent:"offers",inventory:selectedBook(ctx,input)};
  if ("state" in input && "progress" in ctx) {
    const {register,progress,rankings,...task} = ctx;
    const facts = bookSelection(task,input,readProgress(progress,input,rankings));
    if (!facts) return null;
    const {items,assertActive,inventory,terminal,demand} = facts;
    const sources = facts.read();
    if (!sources) return {intent:"offers",inventory,terminal,demand};
    const {checkpoints,review,policy,failed,registration,observation} = sources;
    return {...request(ctx,{
      items,assertActive,inventory,terminal,review,effects:policy,failed,checkpoints,
      transfer:transferSteps({registration,observation,register:args=>register(...args)}),
      files:bookImportStages(ctx.files,{type:"acquire",id:input.id}),
    }),demand};
  }
  if ("acquisitionId" in input) {
    if ("pin" in ctx) return withdrawnRegistration(ctx,input.acquisitionId);
    if ("selected" in ctx && "view" in ctx) { await recoverPublishedView(ctx); return null; }
    if ("catalog" in ctx && "candidates" in ctx) {
      const {register,...task} = ctx;
      const run = await prepareMovie(task,input);
      const choices = movieSelection(run);
      const transfer = movieTransfer(run,ctx.inspections);
      return request(ctx.repo,{
        ...run.subject,...choices,
        effects:releaseSource(ctx.inspections,()=>
          !!ctx.inspections.adding && run.repo.acquisition(run.acquisition.id)?.decision_json === run.acquisition.decision_json),
        checkpoints:transfer.checkpoints,
        transfer:transferSteps({...transfer,register}),
        files:{...movieImport(run,ctx.inspections),...moviePublication(run)},
      });
    }
    if ("catalog" in ctx) {
      const {register,...task} = ctx;
      const run = await prepareTv(task,input);
      if (!run) return null;
      const choices = tvSelection(run);
      const files = tvImport(run);
      const transfer = tvTransfer(run,choices,files.checkBinding);
      return request(ctx.repo,{
        ...run.subject,...choices,
        effects:releaseSource(ctx.inspections,()=>!!run.adding && ctx.inspections.adding === run.adding),
        checkpoints:transfer.checkpoints,
        transfer:transferSteps({...transfer,register}),
        files:{...files,...tvPublication(run,choices.readRanking)},
      });
    }
  }
  if ("workId" in input) {
    if ("retire" in ctx) return {intent:"terminal",transition:await resumeRetirement(ctx.retire,input)};
    if ("settle" in ctx && !("progress" in ctx)) return {intent:"settle",check:orderedSettlement(ctx.settle,input.id)};
    if ("resume" in ctx) return {intent:"offers",requiresCommit:true,inventory:{
      items:ctx.items,assertActive:ctx.resume.active,stagedVersion:async()=>ctx.receipt,...orderedPublisher(ctx.resume),
    }};
    if ("assertOpen" in ctx) {
      const {family,candidates,phase,restore,transaction,releaseHealth} = ctx;
      const demand = ctx.scope();
      const subject = acquisitionSubject(family,input.workId,family.sources.snapshot(demand),demand,ctx.assertOpen);
      const {scope,items,assertActive} = subject;
      const assessment = {scope,family,releaseHealth,subject};
      const offers = orderedCandidates(candidates,ctx,input.id,scope,family,assertActive,choice=>assessChoice(assessment,choice));
      const {plan,current,review} = offers;
      const pinned = phase ? current()[plan.part ?? 0]! : undefined;
      const saved = pinned && {
        key:pinned.release.id,infoHash:pinned.transfer.nativeId,position:plan.position,
        read(position:number) {
          ctx.validateSubscription?.(current());
          return plan.attempts[position]!;
        },
      };
      return {...request(ctx,{
        items,assertActive:offers.guard,review,
        inventory:{items,assertActive,...orderedInventory(scope,restore)},
        terminal:{transaction:write=>transaction(write),close(result){ if (result === "exhausted") ctx.exhausted(); }},
        effects:{
          groupKey:pinned && current()[0].release.id,
          rejection:failure=>failure instanceof BlockedRegistration ?
            offers.rejection(failure.failed,failure.through) : offers.rejection(failure),
        },
        checkpoints:phase === "registration" ? {registration:saved} : {transfer:saved},
        transfer:ctx.transfer(offers),
        files:{...orderedDestination({
          ...assessment,transaction,acquisitionId:input.id,inspection:ctx.inspection,
          assertDownload:ctx.assertDownload,assertPrefix:candidates.assertPrefix,staging:ctx.staging,
          publication:{assertEligible:ctx.publication.assertEligible,snapshot:ctx.publication.snapshot},
        },offers),...orderedPublisher(ctx.publication)},
      }),requiresCommit:true};
    }
  }
  throw Error("Acquisition request changed");
}

export function bookImport(ctx:Pick<PublicationTask,"family"|"scope"> & {
  rejection:Parameters<typeof bookRecovery>[0];files:Parameters<typeof bookImportStages>[0]},
  {id,release,payload}:Pick<BookSource,"release"|"payload"> & {id:number}) {
  const {recovery,terminal} = bookRecovery(ctx.rejection,release,payload);
  return resume({release,payload},{
    ...acquisitionSubject(ctx.family,release.book_id,[release.media_type],ctx.scope(),ctx.files.active),
    recovery,
    ...bookImportStages(ctx.files,{id,type:"import"}),
  },terminal);
}
