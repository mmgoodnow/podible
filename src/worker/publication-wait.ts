import type { z } from "zod";
import { publicationCursor as cursor, verificationStage } from "../media/publication-cursor";
import { verificationCheck, verificationWindow, type VerificationWindow } from "@podible/engine/activation";
import type { Claim, OperationStore, Transition } from "../db/operations";

type Wait = Extract<Transition, {to:"waiting"|"ready"}>;

export function publicationWait(ops: Pick<OperationStore, "checkpoint" | "wake">, claim: Claim,
  suspend: (step: Wait) => never) {
  const prior = claim.stage === verificationStage ? cursor.parse(JSON.parse(claim.state_json ?? "null")) : undefined;
  const assertSeal = (seal: string) => {
    if (prior?.v === 2 && prior.seal !== seal) throw new Error("Publication changed since staging");
  };
  return {
    pending: prior?.identity,
    sealed: prior?.v === 2,
    assertSeal,
    begin(source: string, identity: z.infer<typeof cursor>["identity"], seal: string, initial = verificationWindow(Date.now())) {
      if (prior && (prior.source !== source || JSON.stringify(prior.identity) !== JSON.stringify(identity)))
        throw new Error("Pending publication changed identity");
      assertSeal(seal);
      const window = prior?.window ?? initial;
      const check = verificationCheck(window, Date.now());
      const state = (budget: VerificationWindow) => cursor.parse({v:2, source, identity, window:budget, seal});
      // Subscribe under the lease before reading the publisher. A concurrent
      // wake changes the sequence and prevents a stale sleep at commit.
      ops.checkpoint(claim, state(check.afterScan), verificationStage);
      return {
        scan: check.scan,
        wake() { ops.wake(claim.id); },
        pending(failure: string, scanned = false): never {
          const budget = scanned ? check.afterScan : window;
          if (check.final) throw new Error(failure);
          return suspend({ to:"waiting", stage:verificationStage,
            deadline:check.nextRead(Date.now()), state:state(budget) });
        },
      };
    },
  };
}

export type PublicationWait = ReturnType<typeof publicationWait>;
