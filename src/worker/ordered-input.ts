import { acquisitionSubject, type OutcomeKind, type RejectedRelease } from "@podible/engine/acquisition";
import { resumeRetirement } from "../media/torrent-retirement-worker";
import { orderedSettlement, BlockedRegistration } from "./ordered-transfer";
import { orderedDestination, orderedPublisher } from "./publish-versions";
import { orderedInventory, type Command, type Acquisition, type Operation } from "./ordered-inventory";
import { orderedCandidates } from "./ordered-selection";
import { assessChoice } from "./member-import";

export async function orderedRequest(ctx:Exclude<Operation,Acquisition> | Omit<Acquisition,"register">, input:Command) {
  if ("retire" in ctx) return {intent:"terminal" as const,transition:await resumeRetirement(ctx.retire,input)};
  if ("settle" in ctx) return {intent:"settle" as const,check:orderedSettlement(ctx.settle,input.id)};
  if ("resume" in ctx) return {requiresCommit:true,inventory:{
    items:ctx.items,assertActive:ctx.resume.active,stagedVersion:async()=>ctx.receipt,...orderedPublisher(ctx.resume),
  }};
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
  return {
    store:ctx,requiresCommit:true,items,assertActive:offers.guard,review,
    inventory:{items,assertActive,...orderedInventory(scope,restore)},
    terminal:{transaction,close(result:OutcomeKind){ if (result === "exhausted") ctx.exhausted(); }},
    effects:{
      groupKey:pinned && current()[0].release.id,
      rejection:(failure:RejectedRelease)=>failure instanceof BlockedRegistration ?
        offers.rejection(failure.failed,failure.through) : offers.rejection(failure),
    },
    checkpoints:phase === "registration" ? {registration:saved} : {transfer:saved},
    transfer:ctx.transfer(offers),
    files:{...orderedDestination({
      ...assessment,transaction,acquisitionId:input.id,inspection:ctx.inspection,
      assertDownload:ctx.assertDownload,assertPrefix:candidates.assertPrefix,staging:ctx.staging,
      publication:{assertEligible:ctx.publication.assertEligible,snapshot:ctx.publication.snapshot},
    },offers),...orderedPublisher(ctx.publication)},
  };
}
