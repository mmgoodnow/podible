import type { CandidateHistory, Choice } from "@podible/engine/choices";
import { executeSeed } from "../media/seed-execution";
import { submitDownloads, type DownloadGroup } from "../media/transfer-manager";
import { watchDownloads, type Watch, type WatchedMember } from "../media/download-observation";
import { RejectedRelease, type Checkpoints, type MediaAdapter, type RecoveryAction } from "@podible/engine/acquisition";
import type { BooksRepo } from "../repo";
import { admission } from "./selection";

type Bindings<A,R,D,S> = Pick<Checkpoints<A,R,D,S>,"registration"|"transfer"|"inspection">;
export type SelectedSeed = Omit<Parameters<typeof executeSeed<RejectedRelease|"done">>[0],"watching"|"repo">;
type SeedIntent = {seed:SelectedSeed};
type Finish<T> = T | RejectedRelease | "done";
export type Registration<P,T,D> = DownloadGroup<P,T> & {
  complete(dispatch:{results:T[];assertAssigned():void}):Finish<D>;
  cleanup?():void;
};
export type Plan<A,R,D,S,I,V,P,T,M extends WatchedMember> =
  Omit<MediaAdapter<A,R,D,S,I,V>,"admission"|"checkpoints"|"recovery"|"attach"|"download"> & {
    registration(choice:R):Promise<Finish<Registration<P,T,D>|{retained:D}|SeedIntent>>;
    observation(attachment:D):Promise<Finish<Watch<M,S>|{ready:readonly S[]}|SeedIntent>>;
  };

// Both singleton and ordered registrations stop at the first refused
// member. No attachment exists until the entire reservation is assigned.
export function assignedGroup<P,T,D>(group:Omit<DownloadGroup<P,T|RejectedRelease>,"rejected">,
  bound:(results:T[])=>D, refused?:(failure:RejectedRelease)=>void):Registration<P,T|RejectedRelease,D> {
  return {
    ...group,rejected:result=>result instanceof RejectedRelease,
    complete({results,assertAssigned}) {
      const assigned:T[] = [];
      for (const result of results) {
        if (!(result instanceof RejectedRelease)) { assigned.push(result); continue; }
        refused?.(result);
        return result;
      }
      assertAssigned();
      return bound(assigned);
    },
  };
}

export async function registerGroup<P,T,D>(repo:Parameters<typeof submitDownloads>[0], group:Registration<P,T,D>) {
  try {
    const dispatch = await submitDownloads(repo,group);
    return group.complete(dispatch);
  } finally {
    group.cleanup?.();
  }
}

// A saved choice identifies the whole group. The add waiting for a reply
// can be a later member, whose identity must still fence reconciliation.
export function downloadPlan<A,R,D,S,I,V,P,T,M extends WatchedMember>(repo:BooksRepo, history:CandidateHistory,
  ports:Plan<A,R,D,S,I,V,P,T,M>, binding:Bindings<A,R,D,S>, policy:{
    fixed?:boolean;
    groupKey?:string;
    clearAbsentRegistration?():void;
    rejection?(failure:RejectedRelease):{offer:RejectedRelease;save?(action:RecoveryAction):Choice|void};
    stopped?():void;
  }): MediaAdapter<A,R,D,S,I,V> {
  const guard = admission(repo);
  const {registration,observation,...stages} = ports;
  return {
    ...stages, admission:guard,
    async attach(release) {
      const plan = await registration(release);
      if (plan === "done" || plan instanceof RejectedRelease) return plan;
      if ("seed" in plan) return executeSeed({...plan.seed,repo,watching:false});
      return "retained" in plan ? plan.retained : registerGroup(repo,plan);
    },
    async download(attachment) {
      const plan = await observation(attachment);
      if (plan === "done" || plan instanceof RejectedRelease || "ready" in plan) return plan;
      if ("seed" in plan) return executeSeed({...plan.seed,repo,watching:true});
      return watchDownloads(plan);
    },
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
