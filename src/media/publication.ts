import { activateVerified } from "@podible/engine/activation";
import { IncompletePublication } from "@podible/lifecycle/store";
import path from "node:path";
import { measurePublicationPhase, recordPublicationPhase } from "./acquisition-latency";
import { effectPhase } from "../runtime/execution-effects";
import { withKeyedMutex } from "../runtime/keyed-mutex";

export function withPublicationLock<T>(root: string, action: () => Promise<T>): Promise<T> {
  return withKeyedMutex({ kind: "publication", key: path.resolve(root) }, action);
}

// A damaged batch is a hold on its scope, not on recovery of every other
// title. Never catch cancellation, lost leases, storage or provider errors.
export async function recoverPublications<T>(pending: readonly T[], recover: (row:T) => Promise<void>,
  reconcile: () => Promise<void>) {
  const held: IncompletePublication[] = [];
  for (const row of pending) {
    try { await recover(row); }
    catch (error) {
      if (!(error instanceof IncompletePublication)) throw error;
      held.push(error);
    }
  }
  await reconcile();
  if (held.length) throw new AggregateError(held, "Incomplete staged publications: " + held.map(e => e.scope).join(", "));
}

export function publishToPlex<E>(input: {
  media: "movie" | "tv";
  viewRoot: string;
  assertActive(): void;
  stage(): number | "already-promoted";
  reconcile(): Promise<unknown>;
  evidence(): E;
  scan?: (evidence: E) => Promise<void>;
  verify(evidence: E): Promise<boolean>;
  pendingIsExpected?: boolean;
  failure: string;
  promote(revision: number, evidence: E): Promise<void>;
  rollback?: () => Promise<void>;
  complete(): void;
}) {
  const { media } = input;
  effectPhase("publication:mutex-wait");
  const queued = performance.now();
  return withPublicationLock(input.viewRoot, async () => {
    recordPublicationPhase(media, "lock_wait", performance.now() - queued);
    try {
      effectPhase("publication:stage");
      const revision = input.stage();
      if (revision !== "already-promoted") {
        effectPhase("publication:reconcile");
        await input.reconcile();
        input.assertActive();
        const evidence = input.evidence();
        effectPhase("publication:scan");
        if (input.scan) await measurePublicationPhase(media, "scan_request", () => input.scan!(evidence));
        effectPhase("publication:verify");
        const promoted = await activateVerified({
          assertActive: input.assertActive,
          verify: () => measurePublicationPhase(media, "verify_catalog", () => input.verify(evidence)),
          unverified() {
            if (input.pendingIsExpected) return false;
            throw new Error(input.failure);
          },
          async promote() {
            effectPhase("publication:promote");
            await input.promote(revision,evidence);
            return true;
          },
        });
        if (!promoted) return false;
      }
    } catch (error) {
      await input.rollback?.();
      throw error;
    }
    effectPhase("publication:cleanup");
    await input.reconcile();
    input.complete();
    effectPhase("publication:complete");
    return true;
  });
}
