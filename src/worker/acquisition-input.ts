import type { BooksRepo } from "../repo";
import { DestinationPending } from "@podible/engine/activation";
import type { CandidateHistory, Choice } from "@podible/engine/choices";
import { acquisitionSubject, type AcquisitionPage, type Checkpoints, type RecoveryAction, type RejectedRelease } from "@podible/engine/acquisition";
import { authorize, assessChoice } from "./member-import";
import type { SealedSource, WatchedMember } from "../media/download-observation";
import type { ReleaseChoice, ItemScope } from "../media/item-family";
import type { Scope } from "./acquisition-operation";
import { admission, orderedOffers } from "./selection";
import { transferSteps, type Transfer } from "./download-plan";
import { orderedTransfer, BlockedRegistration } from "./ordered-transfer";
import { orderedDestination, orderedPublisher } from "./publish-versions";
import { retire } from "./item-operation";

// A saved choice identifies the whole group. The add waiting for a reply
// can be a later member, whose identity must still fence reconciliation.
export function acquisitionInput<A,R,D,S,I,V,P,T,M extends WatchedMember>(repo:BooksRepo, history:CandidateHistory,
  ports:{
    subject:ReturnType<typeof acquisitionSubject>;
    choices:Pick<AcquisitionPage<A,R,D,S,I,V>,"discovery"|"select"|"exhausted"|"failed">;
    destination:Pick<AcquisitionPage<A,R,D,S,I,V>,"inspect"|"claim"|"publish"|"stagedVersion"|"reusableVersions"|"fileReview">;
    transfer:Transfer<R,D,S,P,T,M>;
  }, binding:Pick<Checkpoints<A,R,D,S>,"registration"|"transfer"|"inspection">, policy:{
    fixed?:boolean;
    groupKey?:string;
    clearAbsentRegistration?():void;
    rejection?(failure:RejectedRelease):{offer:RejectedRelease;save?(action:RecoveryAction):Choice|void};
    stopped?():void;
  }): AcquisitionPage<A,R,D,S,I,V> {
  const guard = admission(repo);
  const {subject:{items,assertActive},choices,destination,transfer} = ports;
  return {
    items,assertActive,admission:guard,
    discovery:choices.discovery,select:choices.select,exhausted:choices.exhausted,failed:choices.failed,
    ...destination,
    ...transferSteps(repo,transfer),
    checkpoints:{
      ...binding, isBlocked:guard.blocked,
      history:{
        find:(key,hash) => history.find(key,hash),
        assertSelection:(position,key) => history.assertSelection(position,policy.groupKey ?? key),
      },
    },
    recovery:{
      transaction: decide => repo.transaction(decide),
      substitution:policy.fixed ? "fixed" : "allowed",
      clearAbsentRegistration:policy.clearAbsentRegistration,
      record(failure,action) {
        const {offer,save} = policy.rejection?.(failure) ?? {offer:failure};
        const committed = history.record(offer,action,save);
        if (committed === "stop") policy.stopped?.();
        return committed;
      },
    },
  };
}

export type OrderedInput = Omit<ReturnType<typeof authorize>,"active"> & {
  turn:Scope;
  subject:ReturnType<typeof acquisitionSubject<ReturnType<typeof authorize>["family"]>>;
  scope:ItemScope;
  assertActive():void;
};
export type OrderedOffers = Awaited<ReturnType<typeof orderedOffers>>;
export type CompletedChoice = {choice:ReleaseChoice; sources:SealedSource[]};

export function orderedInputs(turn:Scope) {
  const {ctx,journal:{phase,cursor,initial},waits} = turn;
  const {jobs,command,family,services,active} = authorize(turn);
  if (command.action === "retire") return retire(ctx,jobs,command,services,active);
  const demand = jobs.scope(command,phase === "publication" ? "reconcile" : "acquire",family.position);
  const store = jobs.store;
  const subject = acquisitionSubject(family,command.workId,demand,demand,() => {
    active();
    if (phase !== "publication" && store.status(command.id) !== "open") throw Error("Acquisition closed");
  });
  const {scope,items,assertActive} = subject;
  const input:OrderedInput = {turn,jobs,command,scope,family,services,assertActive,subject};
  const publisher = orderedPublisher(input);
  const inventory = {
    items,assertActive,...publisher,
    async stagedVersion() {
      if (phase === "publication") return waits.publicationWait.pending ?? JSON.parse(cursor.state_json ?? "null");
    },
  };
  return {intent:"offers" as const,inventory,requiresCommit:true,async ranking() {
    if (phase ? phase !== "registration" && phase !== "transfer" : cursor.stage !== initial)
      throw Error("Unexpected item job stage");
    if (!phase && command.action === "initial") {
      if (ctx.repo.retention.pendingItemRemoval(command.id)) throw new DestinationPending();
      if (scope.items.every(item => item.active)) {
        for (const version of new Set(scope.items.map(item => item.active!))) {
          const ids = scope.items.filter(item => item.active === version).map(item => item.id);
          const visible = await services.verify(version, jobs.versionFiles(version,ids));
          if (visible === "pending") throw new DestinationPending();
          if (visible.length !== ids.length || ids.some(id => !visible.includes(id)))
            throw Error("Restored publication not visible");
        }
        turn.commit(() => ctx.repo.retention.finishRestoredItems(command.id,scope.items));
        return null;
      }
    }
    const offers = await orderedOffers(turn,command,scope,family,services,input.assertActive,choice=>assessChoice(input,choice));
    const {plan,current,discovery,select} = offers;
    const pinned = phase ? current()[plan.part ?? 0]! : undefined;
    const saved = pinned && {
      key:pinned.release.id,infoHash:pinned.transfer.nativeId,position:plan.position,
      read(position:number) {
        turn.journal.validateSubscription(() => current().map(part=>part.transfer));
        return plan.attempts[position]!;
      },
    };
    const page = acquisitionInput(ctx.repo,plan.history,{
      subject,
      choices:{discovery,select,async exhausted() {
        turn.commit(() => store.exhausted(command.id));
        return "done" as const;
      }},
      transfer:orderedTransfer(input,offers),
      destination:{...orderedDestination(input,offers),...publisher},
    },phase === "registration" ? {registration:saved} : {transfer:saved},{
      groupKey:pinned && current()[0].release.id,
      rejection:failure=>failure instanceof BlockedRegistration ?
        offers.rejection(failure.failed,failure.through) : offers.rejection(failure),
    });
    return {page};
  }};
}
