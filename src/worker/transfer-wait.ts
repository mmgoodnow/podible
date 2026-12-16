import { z } from "zod";
import type { OperationStore, Claim, Transition } from "../db/operations";
import type { SavedProgress } from "@podible/engine/observation";
import type { TransferWait } from "./media-completion";
import type { TorrentRef, DownloadLocation } from "../media/torrent-client";
import { publicationWait, type PublicationWait } from "./publication-wait";

const progress = z.object({
  offline: z.boolean(),
  progress: z.object({
    lastBytes: z.number(), progressedAt: z.number().int(), startedAt: z.number().int(), awaitingStart: z.boolean().optional(),
  }),
});

const located = z.object({
  v: z.literal(1), name: z.string(), source: z.string(), client: z.string(),
  root: z.string(), path: z.string(),
  needsOwner: z.literal(true).optional(),
  attachment: z.json().optional(),
  saved: progress.optional(),
}).strict();

const registered = z.strictObject({
  v:z.literal(2), attachment:z.json(),
  members:z.array(z.strictObject({
    id:z.string(),clientId:z.string(),nativeId:z.string(),source:z.string(),saved:progress.optional(),
  })).min(1),
});
const subscription = z.discriminatedUnion("v",[located,registered]);
export const transferStage = "observe-transfer";
const stage = transferStage;
type Json = z.infer<ReturnType<typeof z.json>>;
type Wait = Extract<Transition,{to:"waiting"|"ready"}>;
type Registration = {id:string;clientId:string;nativeId:string};

export function transferSubscription(name:string, ref:TorrentRef, location:DownloadLocation, attachment?:Json) {
  return located.parse({v:1,name,source:"torrent:"+ref.nativeId.toLowerCase(),
    client:ref.clientId,root:location.rootId,path:location.relativePath,
    ...(attachment === undefined ? {} : {attachment})});
}

export function savedSubscription(value:z.infer<typeof located>, state:string|null, allowNewName = false) {
  const previous = located.parse(JSON.parse(state ?? "null"));
  if (allowNewName && previous.name !== value.name) return;
  if (previous.name !== value.name || previous.source !== value.source || previous.client !== value.client ||
      previous.root !== value.root || previous.path !== value.path)
    throw new Error("Transfer subscription changed identity");
  return previous;
}

export function transferAttachment(claim: Claim) {
  if (claim.stage !== stage) return;
  return subscription.parse(JSON.parse(claim.state_json ?? "null")).attachment;
}

export type AcquisitionWaits = {
  transferWait: TransferWait;
  publicationWait: PublicationWait;
  deferProvider(delay: number, state?: Json): never;
  carry(attachment: Json): void;
  // Registrations without a filesystem location carry an exact transfer ID.
  resumeGroup(transfers: Registration[]): void;
  subscribeGroup(transfers: Registration[], attachment: Json): (SavedProgress | undefined)[];
  parkGroup(saved: (SavedProgress | undefined)[], delay: number): never;
};

export type InspectionProgress<I> = {
  resume?: I;
  save(value: I): void;
  clear(nextStage: string): void;
};

export function inspectionProgress<I>(ops: OperationStore, claim: Claim, schema: z.ZodType<I>): InspectionProgress<I> {
  let inspecting = claim.stage === "inspect";
  let resume = inspecting ? schema.parse(JSON.parse(claim.state_json ?? "null")) : undefined;
  return {
    get resume() { return resume; },
    save(value) {
      ops.checkpoint(claim, z.json().parse(schema.parse(value)), "inspect");
      inspecting = true;
    },
    clear(nextStage) {
      if (inspecting) ops.checkpoint(claim, null, nextStage);
      inspecting = false;
      resume = undefined;
    },
  };
}

// The adapter owns the evidence; the worker owns where to persist it and
// how to carry the exact attachment through a sleeping transfer.
export function acquisitionProgress<R, A, I>(ops: OperationStore, claim: Claim, waits: AcquisitionWaits,
  schemas: { registration: z.ZodType<R>; attachment: z.ZodType<A>; inspection: z.ZodType<I> }) {
  const saved = claim.state_json ? JSON.parse(claim.state_json) : null;
  let attachment = claim.stage === "attached" ? schemas.attachment.parse(saved)
    : claim.stage === stage ? schemas.attachment.parse(transferAttachment(claim)) : undefined;
  if (attachment !== undefined) waits.carry(z.json().parse(attachment));
  return {
    adding: claim.stage === "adding" ? schemas.registration.parse(saved) : undefined,
    get attachment() { return attachment; },
    ...inspectionProgress(ops, claim, schemas.inspection),
    beforeAdd(value: R) {
      ops.checkpoint(claim, z.json().parse(schemas.registration.parse(value)), "adding");
    },
    clearRegistration(nextStage: string) {
      const current = ops.get(claim.id);
      if (claim.stage !== "adding" || current?.stage !== "adding" || current.state_json !== claim.state_json)
        throw new Error("Registration changed during reconciliation");
      ops.checkpoint(claim, null, nextStage);
    },
    bind(value: A) {
      attachment = schemas.attachment.parse(value);
      const receipt = z.json().parse(attachment);
      ops.checkpoint(claim, receipt, "attached");
      waits.carry(receipt);
    },
  };
}

// Request suspension without giving up the lease. Only the operation owner
// commits the transition, after the effect and all its cleanup have exited.
export async function acquisitionTurn<T>(ops: Pick<OperationStore,"checkpoint" | "wake">, claim: Claim,
  run: (waits: AcquisitionWaits) => Promise<T>, now = Date.now
): Promise<{ parked: true; next: Wait } | { parked: false; result: T }> {
  const suspended = new Error("Acquisition suspended");
  let next: Wait | undefined;
  let attachment: Json | undefined;
  let current: z.infer<typeof located> | undefined;
  let registration: z.infer<typeof registered> | undefined;
  function suspend(step: Wait): never {
    if (next) throw new Error("Conflicting acquisition waits");
    next = step;
    throw suspended;
  }
  const deadline = (delay:number) => now() + Math.max(1,Math.ceil(delay));
  const transferWait: TransferWait = {
    begin(name, ref, location) {
      const value = transferSubscription(name,ref,location,attachment);
      const previous = claim.stage === stage ? savedSubscription(value,claim.state_json,true) : null;
      if (!previous) return suspend({to:"ready",stage,state:value});
      current = value;
      return previous.saved;
    },
    park(saved, delay) {
      if (!current) throw new Error("Missing transfer subscription");
      return suspend({to:"waiting",stage,state:located.parse({...current,saved}),deadline:deadline(delay)});
    },
  };
  try {
    const result = await run({
      transferWait,
      publicationWait: publicationWait(ops, claim, suspend),
      carry(value) { attachment = value; },
      deferProvider(delay,state) {
        return suspend({to:"waiting",stage:"wait-provider",deadline:deadline(delay),state});
      },
      resumeGroup(transfers) {
        // Authenticate the entire interrupted choice before recovery can replace it.
        const prior = registered.parse(JSON.parse(claim.state_json ?? "null"));
        if (prior.members.length !== transfers.length || prior.members.some((saved,i) => {
          const {id,clientId,nativeId} = transfers[i]!;
          return saved.id !== id || saved.clientId !== clientId || saved.nativeId !== nativeId ||
            saved.source !== "torrent:"+nativeId.toLowerCase();
        })) throw new Error("Transfer subscription changed identity");
        registration = prior;
      },
      subscribeGroup(transfers,receipt) {
        if (claim.stage === stage && !registration) throw new Error("Unvalidated transfer subscription");
        const members = transfers.map(({id,clientId,nativeId}) => {
          const prior = registration?.members.find(m => m.id===id && m.clientId===clientId && m.nativeId===nativeId);
          return {id,clientId,nativeId,source:"torrent:"+nativeId.toLowerCase(),...prior?.saved && {saved:prior.saved}};
        });
        registration = registered.parse({v:2,members,attachment:receipt});
        ops.checkpoint(claim,registration,stage);
        return members.map(m => m.saved);
      },
      parkGroup(saved,delay) {
        if (!registration || registration.members.length !== saved.length) throw new Error("Missing transfer subscription");
        const members = registration.members.map((member,i) => saved[i] ? {...member,saved:saved[i]} : member);
        return suspend({to:"waiting",stage,state:registered.parse({...registration,members}),deadline:deadline(delay)});
      },
    });
    if (next) throw new Error("Acquisition ignored a pending wait");
    return {parked:false,result};
  } catch (error) {
    if (error !== suspended || !next) throw error;
    return {parked:true,next};
  }
}
