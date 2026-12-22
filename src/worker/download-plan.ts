import { submitDownloads, type DownloadGroup, type Registration } from "../media/transfer-manager";
import { watchDownloads, type Watch, type WatchedMember } from "../media/download-observation";
import { RejectedRelease, type RegistrationProof, type Replacement } from "@podible/engine/acquisition";

type Finish<T> = T | RejectedRelease | "done";
export type Transfer<R,D,S,G extends object,M extends WatchedMember> = {
  register(command:G):Promise<Finish<D>>;
  registration(choice:R, settlement?:RegistrationProof):Promise<Finish<G|{retained:D}>>;
  observation(attachment:D, replace:Replacement):Promise<Finish<Watch<M,S>|{ready:readonly S[]}>>;
};

// Both singleton and ordered registrations stop at the first refused
// member. No attachment exists until the entire reservation is assigned.
export function assignedGroup<P,T,D>(group:Omit<DownloadGroup<P,T|RejectedRelease>,"rejected">,
  bound:(last:T)=>D | RejectedRelease, refused?:(failure:RejectedRelease)=>void):Registration<P,T|RejectedRelease,D> {
  return {
    ...group,rejected:result=>result instanceof RejectedRelease,
    complete({results,assertAssigned}) {
      // submitParts stops on the first rejection, including after a restored prefix.
      const last = results[results.length-1]!;
      if (last instanceof RejectedRelease) {
        refused?.(last);
        return last;
      }
      assertAssigned();
      return bound(last);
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

export type RegisterGroup = <P,T,D>(group: Registration<P,T,D>) => ReturnType<typeof registerGroup<P,T,D>>;
export type WithRegistration<Task> = Task & {register:RegisterGroup};

export function transferSteps<R,D,S,G extends object,M extends WatchedMember>(transfer:Transfer<R,D,S,G,M>) {
  return {
    async attach(release:R,settlement?:RegistrationProof):Promise<Finish<D>> {
      const plan = await transfer.registration(release,settlement);
      if (plan === "done") return "done";
      if (plan instanceof RejectedRelease) return plan;
      return "retained" in plan ? plan.retained : transfer.register(plan);
    },
    async download(attachment:D,replace:Replacement) {
      const plan = await transfer.observation(attachment,replace);
      if (plan === "done" || plan instanceof RejectedRelease || "ready" in plan) return plan;
      return watchDownloads(plan);
    },
  };
}
