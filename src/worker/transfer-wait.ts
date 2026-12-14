import { z } from "zod";
import type { OperationStore, Claim } from "../db/operations";
import type { TransferWait } from "./media-completion";

const subscription = z.object({
  v: z.literal(1), name: z.string(), source: z.string(), client: z.string(),
  root: z.string(), path: z.string(),
  attachment: z.json().optional(),
  saved: z.object({
    offline: z.boolean(),
    progress: z.object({ lastBytes: z.number(), progressedAt: z.number().int(), startedAt: z.number().int() }),
  }).optional(),
}).strict();

const stage = "observe-transfer";

export function transferAttachment(claim: Claim) {
  if (claim.stage !== stage) return;
  return subscription.parse(JSON.parse(claim.state_json ?? "null")).attachment;
}

type AcquisitionWaits = { transferWait: TransferWait; deferProvider(delay: number): never };

// The adapter owns the evidence; the worker owns where to persist it and
// how to carry the exact attachment through a sleeping transfer.
export function withAcquisitionProgress<R, A, I>(ops: OperationStore, claim: Claim,
  schemas: { registration: z.ZodType<R>; attachment: z.ZodType<A>; inspection: z.ZodType<I> },
  run: (waits: AcquisitionWaits, progress: {
    adding?: R; attachment?: A; resume?: I;
    beforeAdd(value: R): void;
    bind(value: A): void;
    save(value: I): void;
  }) => Promise<"done">) {
  const saved = claim.state_json ? JSON.parse(claim.state_json) : null;
  let attachment = claim.stage === "attached" ? schemas.attachment.parse(saved)
    : claim.stage === stage ? schemas.attachment.parse(transferAttachment(claim)) : undefined;
  return withAcquisitionWaits(ops, claim, waits => run(waits, {
    adding: claim.stage === "adding" ? schemas.registration.parse(saved) : undefined,
    get attachment() { return attachment; },
    resume: claim.stage === "inspect" ? schemas.inspection.parse(saved) : undefined,
    beforeAdd(value) {
      ops.checkpoint(claim, z.json().parse(schemas.registration.parse(value)), "adding");
    },
    bind(value) {
      attachment = schemas.attachment.parse(value);
      ops.checkpoint(claim, z.json().parse(attachment), "attached");
    },
    save(value) {
      ops.checkpoint(claim, z.json().parse(schemas.inspection.parse(value)), "inspect");
    },
  }), () => attachment === undefined ? undefined : z.json().parse(attachment));
}

// Entering a new transfer commits its subscription and yields a runnable
// operation. The next claim is subscribed before the first client read.
export async function withTransferWait<T>(ops: OperationStore, claim: Claim, run: (wait: TransferWait) => Promise<T>,
  now = Date.now, attachment?: () => z.infer<ReturnType<typeof z.json>> | undefined): Promise<{ parked: true } | { parked: false; result: T }> {
  const suspended = new Error("Transfer parked");
  let current: z.infer<typeof subscription> | undefined;
  const port: TransferWait = {
    begin(name, ref, location) {
      const next = subscription.parse({ v: 1, name, source: "torrent:" + ref.nativeId.toLowerCase(),
        client: ref.clientId, root: location.rootId, path: location.relativePath, ...(attachment ? { attachment: attachment() } : {}) });
      const previous = claim.stage === stage ? subscription.parse(JSON.parse(claim.state_json ?? "null")) : null;
      if (!previous || previous.name !== name) {
        ops.advance(claim, () => ({ to: "ready", stage, state: next }));
        throw suspended;
      }
      if (previous.source !== next.source || previous.client !== next.client ||
          previous.root !== next.root || previous.path !== next.path)
        throw new Error("Transfer subscription changed identity");
      current = next;
      return previous.saved;
    },
    park(saved, delay) {
      if (!current) throw new Error("Missing transfer subscription");
      const state = subscription.parse({ ...current, saved });
      ops.advance(claim, () => ({ to: "waiting", stage, state, deadline: now() + Math.max(1, Math.ceil(delay)) }));
      throw suspended;
    },
  };
  try { return { parked: false, result: await run(port) }; }
  catch (error) {
    if (error === suspended) return { parked: true };
    throw error;
  }
}

/** Provider outages are waits, not failed attempts. Release the same slot
 * used for transfer waits and preserve the provider's retry deadline. */
export async function withAcquisitionWaits(ops: OperationStore, claim: Claim,
  run: (waits: AcquisitionWaits) => Promise<"done">,
  attachment?: () => z.infer<ReturnType<typeof z.json>> | undefined) {
  const deferred = new Error("Provider deferred");
  try {
    const outcome = await withTransferWait(ops, claim, transferWait => run({
      transferWait,
      deferProvider(delay) {
        ops.advance(claim, () => ({ to: "waiting", stage: "wait-provider", deadline: Date.now() + Math.ceil(delay) }));
        throw deferred;
      },
    }), Date.now, attachment);
    return outcome.parked ? "parked" as const : { to: "done" as const };
  } catch (error) {
    if (error === deferred) return "parked" as const;
    throw error;
  }
}
