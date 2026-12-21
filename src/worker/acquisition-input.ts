import { DestinationPending } from "@podible/engine/activation";
import type { CandidateHistory } from "@podible/engine/choices";
import { acquisitionSubject, type AcquisitionPage, type OutcomeKind, type RejectionEffects, recordRejection } from "@podible/engine/acquisition";
import { assessChoice, type Family } from "./member-import";
import type { ReleaseChoice } from "@podible/application/item-command";
import type { ItemScope } from "@podible/engine/item";
import { resumeRetirement, type ItemRetirement } from "../media/torrent-retirement-worker";
import type { Intent, SelectionGrant } from "./acquisition-types";
import { admission, orderedCandidates, type Candidates } from "./selection";
import { type orderedTransfer, orderedSettlement, BlockedRegistration, type Settlement } from "./ordered-transfer";
import { orderedDestination, orderedPublisher, type Publication, type Staging } from "./publish-versions";

// A saved choice identifies the whole group. The add waiting for a reply
// can be a later member, whose identity must still fence reconciliation.
export function acquisitionInput<A,R,D,S,I,V>(repo: Parameters<typeof admission>[0], history:CandidateHistory,
  facts:Omit<AcquisitionPage<A,R,D,S,I,V>,"admission"|"recovery">, policy:RejectionEffects): AcquisitionPage<A,R,D,S,I,V> {
  return {
    ...facts,admission:admission(repo),
    checkpoints:{
      ...facts.checkpoints,
      history:{
        find:(key,hash) => history.find(key,hash),
        assertSelection:(position,key) => history.assertSelection(position,policy.groupKey ?? key),
      },
    },
    recovery:{
      transaction: decide => repo.transaction(decide),
      substitution:policy.fixed ? "fixed" : "allowed",
      clearAbsentRegistration:policy.clearAbsentRegistration,
      record:(failure,action)=>recordRejection(history,policy,failure,action),
    },
  };
}

export type Acquisition = Parameters<typeof admission>[0] & SelectionGrant & {
  family:Family;
  candidates:Candidates;
  transfer(offers:Parameters<typeof orderedTransfer>[1]):ReturnType<typeof orderedTransfer>;
  inspection:Parameters<typeof orderedDestination>[0]["inspection"];
  assertDownload:Parameters<typeof orderedDestination>[0]["assertDownload"];
  staging:Staging;
  publication:Publication;
  phase?:"registration"|"transfer";
  assertOpen():void;
  validateSubscription?(members:ReleaseChoice["parts"]):void;
  exhausted():void;
  restore?:{
    pending():boolean;
    verify(version:string,ids:string[]):Promise<string[]|"pending">;
    finish(items:ItemScope["items"]):void;
  };
};

type Command = {id:string;workId:string};
type Operation = {retire:ItemRetirement} | {settle:Settlement} |
  {resume:Publication; items:string[]; receipt:unknown} | Acquisition;

export async function orderedInputs(deps:Operation, command:Command):Promise<Intent> {
  if ("retire" in deps) return {intent:"terminal",transition:await resumeRetirement(deps.retire,command)};
  if ("settle" in deps) return {intent:"settle",check:orderedSettlement(deps.settle,command.id)};
  if ("resume" in deps) return {intent:"offers",requiresCommit:true,inventory:{
    items:deps.items,assertActive:deps.resume.active,
    stagedVersion:async()=>deps.receipt,...orderedPublisher(deps.resume),
  }};

  const {family,candidates,phase,restore,transaction,releaseHealth} = deps;
  const demand = deps.scope();
  const subject = acquisitionSubject(family,command.workId,family.sources.snapshot(demand),demand,deps.assertOpen);
  const {scope,items,assertActive} = subject;
  const assessment = {scope,family,releaseHealth,subject};
  const inventory = {
    items,assertActive,
    *reusableVersions() {
      if (!restore) return;
      if (restore.pending()) throw new DestinationPending();
      if (scope.items.every(item=>item.active)) yield scope.items;
    },
    async publish() {
      if (!restore) throw Error("Missing restoration");
      for (const version of new Set(scope.items.map(item=>item.active!))) {
        const ids = scope.items.filter(item => item.active === version).map(item => item.id);
        const visible = await restore.verify(version,ids);
        if (visible === "pending") throw new DestinationPending();
        if (visible.length !== ids.length || ids.some(id=>!visible.includes(id)))
          throw Error("Restored publication not visible");
      }
      restore.finish(scope.items);
      return "done" as const;
    },
  };
  return {intent:"offers",inventory,requiresCommit:true,terminal:{
    transaction:(write:()=>void)=>deps.transaction(write),
    close(result:OutcomeKind) { if (result === "exhausted") deps.exhausted(); },
  },async ranking() {
    const {scope:readScope, rankings, history} = deps;
    const offers = orderedCandidates(candidates,{scope:readScope, rankings, history},command.id,scope,family,assertActive,
      choice=>assessChoice(assessment,choice));
    const {plan,current,discovery,select,guard,canReplace} = offers;
    const pinned = phase ? current()[plan.part ?? 0]! : undefined;
    const saved = pinned && {
      key:pinned.release.id,infoHash:pinned.transfer.nativeId,position:plan.position,
      read(position:number) {
        deps.validateSubscription?.(current());
        return plan.attempts[position]!;
      },
    };
    return acquisitionInput({transaction,releaseHealth},plan.history,{
      items,assertActive,discovery,select,
      ...deps.transfer({plan,current,guard,canReplace}),
      ...orderedDestination({
        ...assessment,transaction,acquisitionId:command.id,inspection:deps.inspection,
        assertDownload:deps.assertDownload,assertPrefix:candidates.assertPrefix,staging:deps.staging,
        publication:{assertEligible:deps.publication.assertEligible,snapshot:deps.publication.snapshot},
      },offers),...orderedPublisher(deps.publication),
      checkpoints:phase === "registration" ? {registration:saved} : {transfer:saved},
    },{
      groupKey:pinned && current()[0].release.id,
      rejection:failure=>failure instanceof BlockedRegistration ?
        offers.rejection(failure.failed,failure.through) : offers.rejection(failure),
    });
  }};
}
