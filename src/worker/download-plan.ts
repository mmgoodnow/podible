import { executeSeed } from "../media/seed-execution";
import { submitDownloads, type DownloadGroup } from "../media/transfer-manager";
import { watchDownloads, type Watch, type WatchedMember } from "../media/download-observation";
import { RejectedRelease, type RegistrationProof } from "@podible/engine/acquisition";
import type { BooksRepo } from "../repo";

export type SelectedSeed = Omit<Parameters<typeof executeSeed<RejectedRelease|"done">>[0],"watching"|"repo">;
type SeedIntent = {seed:SelectedSeed};
type Finish<T> = T | RejectedRelease | "done";
export type Registration<P,T,D> = DownloadGroup<P,T> & {
  complete(dispatch:{results:T[];assertAssigned():void}):Finish<D>;
  cleanup?():void;
};
export type Transfer<R,D,S,P,T,M extends WatchedMember> = {
  registration(choice:R, settlement?:RegistrationProof):Promise<Finish<Registration<P,T,D>|{retained:D}|SeedIntent>>;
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

export function transferSteps<R,D,S,P,T,M extends WatchedMember>(repo:BooksRepo, transfer:Transfer<R,D,S,P,T,M>) {
  return {
    async attach(release:R,settlement?:RegistrationProof) {
      const plan = await transfer.registration(release,settlement);
      if (plan === "done" || plan instanceof RejectedRelease) return plan;
      if ("seed" in plan) return executeSeed({...plan.seed,repo,watching:false});
      return "retained" in plan ? plan.retained : registerGroup(repo,plan);
    },
    async download(attachment:D) {
      const plan = await transfer.observation(attachment);
      if (plan === "done" || plan instanceof RejectedRelease || "ready" in plan) return plan;
      if ("seed" in plan) return executeSeed({...plan.seed,repo,watching:true});
      return watchDownloads(plan);
    },
  };
}
