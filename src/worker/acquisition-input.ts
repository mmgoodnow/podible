import type { Stores } from "../runtime/capabilities";
import { DestinationPending } from "@podible/engine/activation";
import type { CandidateHistory } from "@podible/engine/choices";
import { acquisitionSubject, type AcquisitionPage, type OutcomeKind, type RejectionEffects, recordRejection } from "@podible/engine/acquisition";
import { authorize, assessChoice } from "./member-import";
import type { SealedSource } from "../media/download-observation";
import type { ReleaseChoice } from "@podible/application/item-command";
import type { ItemScope } from "@podible/engine/item";
import type { Scope } from "./acquisition-operation";
import { admission, orderedCandidates } from "./selection";
import { transferSteps } from "./download-plan";
import { orderedTransfer, BlockedRegistration } from "./ordered-transfer";
import { orderedDestination, orderedPublisher } from "./publish-versions";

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

type OrderedTask = Parameters<typeof orderedCandidates>[0]["ctx"]
  & Parameters<typeof orderedPublisher>[0]["turn"]["ctx"]
  & Stores<"retention" | "registrations" | "reuseTorrent" | "registrationCache">;
export type OrderedInput = Omit<ReturnType<typeof authorize>,"active"> & {
  turn: Scope<OrderedTask>;
  subject:ReturnType<typeof acquisitionSubject<ReturnType<typeof authorize>["family"]>>;
  scope:ItemScope;
  assertActive():void;
};
export type OrderedOffers = ReturnType<typeof orderedCandidates>;
export type CompletedChoice = {choice:ReleaseChoice; sources:SealedSource[]};

export function orderedInputs(turn: Scope<OrderedTask>) {
  const {ctx,journal:{phase,cursor,initial},waits} = turn;
  const {jobs,command,family,services,active} = authorize(turn);
  if (command.action === "retire") return {intent:"retire" as const,command,active};
  const demand = jobs.scope(command,phase === "publication" ? "reconcile" : "acquire",family.position);
  const store = jobs.store;
  const subject = acquisitionSubject(family,command.workId,family.sources.snapshot(demand),demand,() => {
    active();
    if (phase !== "publication" && store.status(command.id) !== "open") throw Error("Acquisition closed");
  });
  const {scope,items,assertActive} = subject;
  const input:OrderedInput = {turn,jobs,command,scope,family,services,assertActive,subject};
  const publisher = orderedPublisher(input);
  if (phase ? !["registration","transfer","publication"].includes(phase) : cursor.stage !== initial)
    throw Error("Unexpected item job stage");
  const inventory = {
    items,assertActive,
    async stagedVersion() {
      if (phase === "publication") return waits.publicationWait.pending ?? JSON.parse(cursor.state_json ?? "null");
    },
    *reusableVersions() {
      if (phase || command.action !== "initial") return;
      if (ctx.repo.retention.pendingItemRemoval(command.id)) throw new DestinationPending();
      if (scope.items.every(item=>item.active)) yield scope.items;
    },
    async publish(receipt:unknown) {
      if (phase === "publication") return publisher.publish(receipt);
      for (const version of new Set(scope.items.map(item=>item.active!))) {
        const ids = scope.items.filter(item => item.active === version).map(item => item.id);
        const visible = await services.verify(version,jobs.versionFiles(version,ids));
        if (visible === "pending") throw new DestinationPending();
        if (visible.length !== ids.length || ids.some(id=>!visible.includes(id)))
          throw Error("Restored publication not visible");
      }
      turn.commit(()=>ctx.repo.retention.finishRestoredItems(command.id,scope.items));
      return "done" as const;
    },
  };
  return {intent:"offers" as const,inventory,requiresCommit:true,terminal:{
    transaction:(write:()=>void)=>ctx.repo.transaction(write),
    close(result:OutcomeKind) { if (result === "exhausted") turn.commit(() => store.exhausted(command.id)); },
  },async ranking() {
    const offers = orderedCandidates(turn,command,scope,family,services,input.assertActive,choice=>assessChoice(input,choice));
    const {plan,current,discovery,select} = offers;
    const pinned = phase ? current()[plan.part ?? 0]! : undefined;
    const saved = pinned && {
      key:pinned.release.id,infoHash:pinned.transfer.nativeId,position:plan.position,
      read(position:number) {
        turn.journal.validateSubscription(() => current().map(part=>part.transfer));
        return plan.attempts[position]!;
      },
    };
    return acquisitionInput(ctx.repo,plan.history,{
      items,assertActive,discovery,select,
      ...transferSteps(ctx.repo,orderedTransfer(input,offers)),
      ...orderedDestination(input,offers),...publisher,
      checkpoints:phase === "registration" ? {registration:saved} : {transfer:saved},
    },{
      groupKey:pinned && current()[0].release.id,
      rejection:failure=>failure instanceof BlockedRegistration ?
        offers.rejection(failure.failed,failure.through) : offers.rejection(failure),
    });
  }};
}
