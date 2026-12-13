import path from "node:path";
import { measurePublicationPhase, recordPublicationPhase } from "./acquisition-latency";
import { effectPhase } from "../runtime/execution-effects";
import { withKeyedMutex } from "../runtime/keyed-mutex";

// Verification can yield to another request. Recheck ownership before the
// synchronous selection transaction, including on the negative path.
export async function activateVerified<T>(input: {
  verify(): Promise<boolean>;
  assertActive?(): void;
  promote(): T | Promise<T>;
  unverified(): T;
}): Promise<T> {
  input.assertActive?.();
  const verified = await input.verify();
  input.assertActive?.();
  return verified ? input.promote() : input.unverified();
}

export function withPublicationLock<T>(root: string, action: () => Promise<T>): Promise<T> {
  return withKeyedMutex({ kind: "publication", key: path.resolve(root) }, action);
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
  promote(revision: number): Promise<void>;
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
            await input.promote(revision);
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
