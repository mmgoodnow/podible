import { z } from "zod";
import type { OperationStore, Claim } from "../db/operations";
import type { TransferWait } from "./media-completion";

const subscription = z.object({
  v: z.literal(1), name: z.string(), source: z.string(), client: z.string(),
  root: z.string(), path: z.string(),
  saved: z.object({
    offline: z.boolean(),
    progress: z.object({ lastBytes: z.number(), progressedAt: z.number().int(), startedAt: z.number().int() }),
  }).optional(),
}).strict();

const stage = "observe-transfer";

// Entering a new transfer commits its subscription and yields a runnable
// operation. The next claim is subscribed before the first client read.
export async function withTransferWait<T>(ops: OperationStore, claim: Claim, run: (wait: TransferWait) => Promise<T>,
  now = Date.now): Promise<{ parked: true } | { parked: false; result: T }> {
  const suspended = new Error("Transfer parked");
  let current: z.infer<typeof subscription> | undefined;
  const port: TransferWait = {
    begin(name, ref, location) {
      const next = subscription.parse({ v: 1, name, source: "torrent:" + ref.nativeId.toLowerCase(),
        client: ref.clientId, root: location.rootId, path: location.relativePath });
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
