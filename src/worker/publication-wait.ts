import type { z } from "zod";
import { publicationCursor as cursor, verificationStage } from "@podible/application/publication-cursor";
import { assertPublicationSeal, verificationCheck, verificationWindow, type PublicationBatch, type VerificationWindow } from "@podible/engine/activation";
import type { Claim, OperationStore, Transition } from "../db/operations";
import { currentEffects } from "../runtime/execution-effects";

type Wait = Extract<Transition, {to:"waiting"|"ready"}>;

export function publicationWait(ops: Pick<OperationStore, "checkpoint" | "wake">, claim: Claim,
  suspend: (step: Wait) => never) {
  const prior = claim.stage === verificationStage ? cursor.parse(JSON.parse(claim.state_json ?? "null")) : undefined;
  const assertSeal = (seal: string) => {
    if (prior) assertPublicationSeal(prior.seal, seal);
  };
  async function verify<T>(input: {
    source:string; identity:z.infer<typeof cursor>["identity"]; failure:string;
    assertActive():void;
    window?:VerificationWindow;
    listen?(wake:()=>void): (()=>void) | undefined;
    isStaged?():boolean;
  } & ({seal:string} | {batch:PublicationBatch & Required<Pick<PublicationBatch,"inventory">>}),
  attempt:(subscribe:()=>{scan:boolean; pending():never})=>Promise<T | false>):Promise<T> {
    const {source,identity} = input;
    const seal = "batch" in input ? input.batch.inventory.seal : input.seal;
    const signal = currentEffects()?.signal;
    input.assertActive();
    signal?.throwIfAborted();
    // Check the cursor before any publisher effect, including retraction.
    // The actual files are required only for submission and promotion.
    if (prior && (prior.source !== source || JSON.stringify(prior.identity) !== JSON.stringify(identity)))
      throw new Error("Pending publication changed identity");
    assertSeal(seal);
    let unsubscribe:(()=>void)|undefined;
    let pending:(()=>never)|undefined;
    // Views subscribe before staging. Receipt publishers may first need to
    // retract an obsolete projection without a usable seal.
    function subscribe() {
      input.assertActive();
      signal?.throwIfAborted();
      const window = prior?.window ?? input.window ?? verificationWindow(Date.now());
      const check = verificationCheck(window, Date.now());
      const state = (budget: VerificationWindow) => cursor.parse({v:2, source, identity, window:budget, seal});
      // Subscribe under the lease before reading the publisher. A concurrent
      // wake changes the sequence and prevents a stale sleep at commit.
      ops.checkpoint(claim, state(check.afterScan), verificationStage);
      unsubscribe = input.listen?.(() => ops.wake(claim.id));
      pending = (): never => {
        input.assertActive();
        signal?.throwIfAborted();
        const budget = check.scan && input.isStaged?.() ? check.afterScan : window;
        if (check.final) throw new Error(input.failure);
        return suspend({ to:"waiting", stage:verificationStage,
          deadline:check.nextRead(Date.now()), state:state(budget) });
      };
      return {scan:check.scan,pending};
    }
    try {
      const result = await attempt(subscribe);
      if (result !== false) return result;
      if (!pending) throw new Error("Missing publication subscription");
      return pending();
    } finally {
      unsubscribe?.();
    }
  }
  return { pending:prior?.identity, sealed:!!prior, assertSeal, verify };
}

export type PublicationWait = ReturnType<typeof publicationWait>;
