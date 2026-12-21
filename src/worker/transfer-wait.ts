import type { RecoveryWait } from "../media/recovery-source";
import { AcquisitionSuspended } from "@podible/engine/acquisition";
import { z } from "zod";
import type { OperationStore, Claim, Transition } from "../db/operations";
import type { ObservationWait, SavedProgress } from "@podible/engine/observation";
import type { TorrentRef, DownloadLocation } from "../media/torrent-client";
import { verificationStage } from "@podible/application/publication-cursor";
import { publicationWait, type PublicationWait } from "./publication-wait";

const progress = z.object({
  offline: z.boolean(),
  seedPoll: z.number().int().nonnegative().optional(),
  storageBlocked: z.boolean().optional(),
  reconsiderAt: z.number().int().optional(),
  progress: z.object({
    lastBytes: z.number(), progressedAt: z.number().int(), startedAt: z.number().int(), awaitingStart: z.boolean().optional(),
  }),
});

const identity = {clientId:z.string(),nativeId:z.string(),source:z.string(),saved:progress.optional()};
const subscription = z.strictObject({
  v:z.literal(2), name:z.string().optional(), attachment:z.json().optional(),
  recovery:z.union([z.literal("confirmed"),z.int().positive()]).optional(),
  members:z.array(z.union([
    z.strictObject({...identity,id:z.string()}),
    z.strictObject({...identity,location:z.strictObject({rootId:z.string(),relativePath:z.string()})}),
  ])).min(1),
});
type Subscription = z.infer<typeof subscription>;
export const transferStage = "observe-transfer";
const stage = transferStage;
type Json = z.infer<ReturnType<typeof z.json>>;
type Wait = Extract<Transition,{to:"waiting"|"ready"}>;
type Registration = {id:string;clientId:string;nativeId:string};

function member({clientId,nativeId}:TorrentRef) {
  return {clientId,nativeId,source:"torrent:"+nativeId.toLowerCase()};
}

function transferSubscription(name:string, ref:TorrentRef, location:DownloadLocation, attachment?:Json): Subscription {
  const {rootId,relativePath} = location;
  const id = member({clientId:ref.clientId,nativeId:ref.nativeId.toLowerCase()});
  return {v:2,name,members:[{...id,location:{rootId,relativePath}}],
    ...(attachment === undefined ? {} : {attachment})};
}

function registered(transfers:Registration[], attachment?:Json): Subscription {
  return {v:2,members:transfers.map(t => ({...member(t),id:t.id})),attachment};
}

function sameMember(a:Subscription["members"][number], b:Subscription["members"][number]) {
  return a.clientId===b.clientId && a.nativeId===b.nativeId && a.source===b.source &&
    ("id" in a ? "id" in b && a.id===b.id : "location" in b &&
      a.location.rootId===b.location.rootId && a.location.relativePath===b.location.relativePath);
}

function assertIdentity(previous:Subscription, value:Subscription) {
  if (previous.name !== value.name || previous.members.length !== value.members.length ||
      previous.members.some((m,i) => !sameMember(m,value.members[i]!)))
    throw new Error("Transfer subscription changed identity");
}

function waitingForTransfers(current:Subscription, saved:readonly (SavedProgress|undefined)[], deadline:number) {
  if (current.members.length !== saved.length) throw new Error("Missing transfer subscription");
  const members = current.members.map((m,i) => saved[i] ? {...m,saved:saved[i]} : m);
  return {to:"waiting" as const,stage,state:{...current,members},deadline};
}

export function transferAttachment(claim: Claim) {
  if (claim.stage !== stage) return;
  return subscription.parse(JSON.parse(claim.state_json ?? "null")).attachment;
}

export type TransferWait = {
  location(name:string, ref:TorrentRef, location:DownloadLocation): ObservationWait;
  recovery(name:string, ref:TorrentRef, location:DownloadLocation): RecoveryWait;
};

export type AcquisitionWaits = {
  transferWait: TransferWait;
  publicationWait: PublicationWait;
  deferRegistration(delay:number, state:Json):never;
  deferProvider(delay: number, state?: Json): never;
  carry(attachment: Json): void;
  // Registrations without a filesystem location carry an exact transfer ID.
  resumeGroup(transfers: Registration[]): void;
  group(transfers: Registration[], attachment: Json): ObservationWait;
};

// Only this journal maps evidence to operation stages. An observation
// envelope authenticates the members; it isn't itself a selection receipt.
export function acquisitionJournal(ops:Pick<OperationStore, "get" | "checkpoint">, claim:Claim, initial:string, waits:AcquisitionWaits) {
  const observing = claim.stage === stage;
  const cursor = {
    stage: claim.stage,
    state_json: observing ? JSON.stringify(transferAttachment(claim)) : claim.state_json,
  };
  const phase = observing || claim.stage === "attached" ? "transfer" :
    claim.stage === "register" ? "registration" : claim.stage === "inspect" ? "inspection" :
    claim.stage === "verify" || claim.stage === verificationStage ? "publication" : undefined;
  function save(next:string,value:unknown) {
    ops.checkpoint(claim,z.json().parse(value),next);
  }
  return {
    cursor,phase,initial,
    observing,
    settling: claim.stage === "settle-add",
    validateSubscription(members:()=>Registration[]) { if (observing) waits.resumeGroup(members()); },
    selection:(value:unknown) => save(initial,value),
    registration:(value:unknown) => save("register",value),
    attached:(value:unknown) => save("attached",value),
    inspected:(value:unknown) => save("inspect",value),
    staged:(value:unknown) => save("verify",value),
    clear() {
      const current = ops.get(claim.id)?.stage;
      if (current === "inspect" || current === "attached" || current === stage) save(initial,null);
    },
    clearRegistration() {
      const current = ops.get(claim.id);
      if (phase !== "registration" || current?.stage !== "register" || current.state_json !== claim.state_json)
        throw new Error("Registration changed during reconciliation");
      save(initial,null);
    },
  };
}

export function acquisitionProgress<R,A,I>(journal:ReturnType<typeof acquisitionJournal>, waits:AcquisitionWaits,
  schemas:{registration:z.ZodType<R>;attachment:z.ZodType<A>;inspection:z.ZodType<I>}) {
  const {cursor,phase} = journal;
  const saved = cursor.state_json ? JSON.parse(cursor.state_json) : null;
  let attachment = phase === "transfer" ? schemas.attachment.parse(saved) : undefined;
  let resume = phase === "inspection" ? schemas.inspection.parse(saved) : undefined;
  if (attachment !== undefined) waits.carry(z.json().parse(attachment));
  return {
    adding:phase === "registration" ? schemas.registration.parse(saved) : undefined,
    get attachment() { return attachment; },
    get resume() { return resume; },
    save(value:I) { journal.inspected(schemas.inspection.parse(value)); },
    clear(_nextStage?:string) {
      journal.clear();
      resume = attachment = undefined;
      waits.carry(null);
    },
    beforeAdd(value:R) { journal.registration(schemas.registration.parse(value)); },
    clearRegistration:journal.clearRegistration,
    bind(value:A) {
      attachment = schemas.attachment.parse(value);
      const receipt = z.json().parse(attachment);
      journal.attached(receipt);
      waits.carry(receipt);
    },
  };
}

// Request suspension without giving up the lease. Only the operation owner
// commits the transition, after the effect and all its cleanup have exited.
export async function acquisitionTurn<T>(ops: Pick<OperationStore,"checkpoint" | "wake">, claim: Claim,
  run: (waits: AcquisitionWaits) => Promise<T>, now = Date.now
): Promise<{ parked: true; next: Wait } | { parked: false; result: T }> {
  const suspended = new AcquisitionSuspended("Acquisition suspended");
  let next: Wait | undefined;
  let attachment: Json | undefined;
  let current: Subscription | undefined;
  function suspend(step: Wait): never {
    if (next) throw new Error("Conflicting acquisition waits");
    next = step;
    throw suspended;
  }
  const deadline = (delay:number) => now() + Math.max(1,Math.ceil(delay));
  function resume(value:Subscription) {
    const previous = subscription.parse(JSON.parse(claim.state_json ?? "null"));
    // Named phases can advance (e.g. prefill to download) on the same claim.
    if (previous.name !== undefined && value.name !== undefined && previous.name !== value.name) return;
    assertIdentity(previous,value);
    current = previous;
  }
  function observation(value:Subscription) {
    return {
      subscribe() {
        if (!current && claim.stage === stage) resume(value);
        // A prefill checkpoint can update the attachment between reads.
        if (value.name !== undefined && attachment !== undefined) value.attachment = attachment;
        if (current?.name !== undefined && current.name === value.name) {
          assertIdentity(current,value);
          if (current.recovery !== undefined) value.recovery = current.recovery;
        }
        // A reconciled replacement keeps clocks only for surviving members.
        for (const m of value.members) {
          const saved = current?.members.find(p => sameMember(m,p))?.saved;
          if (saved) m.saved = saved;
          else delete m.saved;
        }
        // A completion racing the client read increments wake_seq before parking.
        ops.checkpoint(claim,value,stage);
        current = value;
        return value.members.map(m => m.saved);
      },
      park(saved:readonly (SavedProgress|undefined)[],delay:number) {
        if (current !== value) throw new Error("Inactive transfer subscription");
        return suspend(waitingForTransfers(value,saved,deadline(delay)));
      },
    } satisfies ObservationWait;
  }
  const transferWait: TransferWait = {
    location: (name,ref,location) => observation(transferSubscription(name,ref,location,attachment)),
    recovery(name,ref,location) {
      const watch = transferSubscription(name,ref,location,attachment);
      const wait = observation(watch);
      const saved = wait.subscribe();
      return {
        state:watch.recovery,
        save(state) {
          if (current !== watch) throw new Error("Inactive transfer subscription");
          watch.recovery = state;
          ops.checkpoint(claim,watch,stage);
        },
        park:delay => wait.park(saved,delay),
      };
    },
  };
  try {
    const result = await run({
      transferWait,
      publicationWait: publicationWait(ops, claim, suspend),
      carry(value) { attachment = value; },
      deferRegistration(delay,state) {
        if (delay === 0) return suspend({to:"ready",stage:"register",state});
        return suspend({to:"waiting",stage:"register",deadline:deadline(delay),state});
      },
      deferProvider(delay,state) {
        return suspend({to:"waiting",stage:"wait-provider",deadline:deadline(delay),state});
      },
      resumeGroup(transfers) {
        // Authenticate the interrupted choice before recovery can replace it.
        resume(registered(transfers));
      },
      group(transfers,receipt) {
        return observation(registered(transfers,receipt));
      },
    });
    if (next) throw new Error("Acquisition ignored a pending wait");
    return {parked:false,result};
  } catch (error) {
    if (error !== suspended || !next) throw error;
    return {parked:true,next};
  }
}
