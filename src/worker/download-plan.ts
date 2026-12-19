import type { CandidateHistory, Choice } from "@podible/engine/choices";
import type { Checkpoints, MediaAdapter, RejectedRelease, RecoveryAction } from "@podible/engine/acquisition";
import type { BooksRepo } from "../repo";
import { admission } from "./selection";

type Bindings<A,R,D,S> = Pick<Checkpoints<A,R,D,S>,"registration"|"transfer"|"inspection">;
type Plan<A,R,D,S,I,V> = Omit<MediaAdapter<A,R,D,S,I,V>,"admission"|"checkpoints"|"recovery">;

// A saved choice identifies the whole group. The add waiting for a reply
// can be a later member, whose identity must still fence reconciliation.
export function downloadPlan<A,R,D,S,I,V>(repo:BooksRepo, history:CandidateHistory,
  ports:Plan<A,R,D,S,I,V>, binding:Bindings<A,R,D,S>, policy:{
    fixed?:boolean;
    groupKey?:string;
    clearAbsentRegistration?():void;
    rejection?(failure:RejectedRelease):{offer:RejectedRelease;save?(action:RecoveryAction):Choice|void};
    stopped?():void;
  }): MediaAdapter<A,R,D,S,I,V> {
  const guard = admission(repo);
  return {
    ...ports, admission:guard,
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
