import { activateVerified, type PublicationBinding } from "@podible/engine/activation";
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
export async function recoverPublications<T>(pending: readonly T[], recover: (row:T) => Promise<void | (() => Promise<unknown>)>,
  reconcile: () => Promise<void>) {
  const held: IncompletePublication[] = [];
  const checks: Array<() => Promise<unknown>> = [];
  const attempt = async (action: () => Promise<unknown>) => {
    try { await action(); }
    catch (error) {
      if (!(error instanceof IncompletePublication)) throw error;
      held.push(error);
    }
  };
  // Release every abandoned fence before a slow or unavailable Plex can
  // interrupt re-verification of an already selected version.
  for (const row of pending) await attempt(async () => {
    const verify = await recover(row);
    if (verify) checks.push(verify);
  });
  for (const check of checks) await attempt(check);
  await reconcile();
  if (held.length) throw new AggregateError(held, "Incomplete staged publications: " + held.map(e => e.scope).join(", "));
}

type Stage = () => number | "already-promoted";
export type PublicationRecovery = {
  stage(action: Stage): ReturnType<Stage> | false;
  finish(): boolean;
};

export function publishToPlex<E>(input: {
  media: "movie" | "tv";
  viewRoot: string;
  assertActive(): void;
  recovery?: PublicationRecovery;
  transaction(commit: () => boolean): boolean;
  stage: Stage;
  reconcile(): Promise<unknown>;
  evidence(phase: "reconciliation" | "verification"): { value:E; bindings:PublicationBinding[] };
  scan?: (evidence: E) => Promise<void>;
  verify(evidence: E): Promise<boolean>;
  confirm?(): Promise<void>;
  pendingIsExpected?: boolean;
  failure: string;
  promote(revision: number): undefined;
  afterPromotion?: () => Promise<void>;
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
      const revision = input.recovery ? input.recovery.stage(input.stage) : input.stage();
      if (revision === false) return false;
      if (revision !== "already-promoted") {
        let evidence: E;
        let verifying = false;
        const promoted = await activateVerified<boolean>({
          assertActive: input.assertActive,
          transaction: input.transaction,
          bindings() {
            const projection = input.evidence(verifying ? "verification" : "reconciliation");
            evidence = projection.value;
            return projection.bindings;
          },
          publisher: { submit() {
            effectPhase("publication:reconcile");
            return input.reconcile();
          } },
          async verify() {
            verifying = true;
            effectPhase("publication:scan");
            if (input.scan) await measurePublicationPhase(media, "scan_request", () => input.scan!(evidence));
            input.assertActive();
            effectPhase("publication:verify");
            const verified = await measurePublicationPhase(media, "verify_catalog", () => input.verify(evidence));
            if (verified && input.confirm && !input.recovery) {
              input.assertActive();
              await input.confirm();
            }
            return verified;
          },
          unverified() {
            if (input.pendingIsExpected) return false;
            throw new Error(input.failure);
          },
          promote() {
            // Recovery acknowledges a previous promotion; it must never select again.
            if (input.recovery) return input.recovery.finish();
            effectPhase("publication:promote");
            input.promote(revision);
            return true;
          },
        });
        if (!promoted) return false;
        if (!input.recovery) await input.afterPromotion?.();
      }
    } catch (error) {
      await input.rollback?.();
      throw error;
    }
    effectPhase("publication:cleanup");
    input.assertActive();
    await input.reconcile();
    input.assertActive();
    input.complete();
    effectPhase("publication:complete");
    return true;
  });
}
