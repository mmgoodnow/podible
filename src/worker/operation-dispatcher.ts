import type { Database } from "bun:sqlite";
import { OperationDeferred, type Claim, type Transition } from "@podible/operations/store";
import { DestinationPending, PublicationDemandChanged } from "@podible/engine/activation";
import { changedSignals } from "../db/lifecycle/transfer-signals";
import { immediateTransaction } from "../db-transaction";
import { OperationFailure, operationFailure } from "../job-outcome";
import { storagePressure } from "../media/download-capacity";
import { currentEffects, defaultStallMs, StepDeadlineError, validateStallMs, withExecutionEffects } from "../runtime/execution-effects";
import { LostLease } from "../runtime/lease";
import { operations } from "../runtime/persistence/operations";
import { bindLifecycle } from "./bindings/lifecycle";
import { consumeAdmission, createWorkerAdmission, type Slot } from "./operation-admission";
import { bindServices, type WorkerOptions, type WorkerStartup } from "./invoker";
import type { ExecutionTurn } from "./turn";

type Options = WorkerOptions & { leaseMs?: number };
type Result = Transition | (() => Transition) | { to: "yielded" };
type Operation = Slot & { receipt?: number; max_attempts?: number; failureCode?: string };

// A heartbeat renews ownership. Only progress in the operation itself
// extends the inactivity deadline.
function holdOperation(ops: ReturnType<typeof operations>, claim: Claim, valid: () => boolean) {
  const controller = new AbortController();
  const lost = new LostLease("Operation lost exclusive ownership: lease expired or revoked");
  function assertOwned() {
    const current = ops.get(claim.id);
    if (controller.signal.aborted || current?.status !== "running" || current.lease !== claim.lease ||
        current.kind !== claim.kind || current.stage !== claim.stage || current.input_json !== claim.input_json ||
        current.due_ms <= Date.now() || !valid())
      throw lost;
    return current;
  }
  const initial = assertOwned();
  if (initial.state_json !== claim.state_json && !changedSignals(claim, initial))
    throw new LostLease("Operation changed before execution");
  const leaseMs = claim.due_ms - claim.updated_ms;
  const renewMs = Math.max(1, Math.floor(leaseMs / 3));
  let renewAt = claim.updated_ms + renewMs;
  const timer = setInterval(() => {
    try {
      assertOwned();
      if (Date.now() < renewAt) return;
      if (!ops.renew(claim, leaseMs)) throw lost;
      renewAt = Date.now() + renewMs;
    } catch {
      clearInterval(timer);
      controller.abort(lost);
    }
  }, Math.min(2000, renewMs));

  return {assertOwned, signal: controller.signal, stop() { clearInterval(timer); }};
}

// Every admitted operation has one ownership check, effect scope, terminal
// transaction and release. The clock may override the retry cadence.
export async function executeOperation<T extends Operation>(db: Database, admitted: T,
  run: (slot: T, turn: ExecutionTurn) => Promise<Result>,
  options: { stallMs?: number; retry?(claim: Claim): Transition } = {}) {
  const reserved = consumeAdmission(db, admitted);
  const { claim } = admitted;
  const ops = operations(db);
  let lease: ReturnType<typeof holdOperation> | undefined;
  try {
    const held = lease = holdOperation(ops, claim, reserved);
    let committing = false;
    function finish(next: Transition | (() => Transition)) {
      ops.advance(claim, () => {
        held.assertOwned();
        committing = true;
        try { return typeof next === "function" ? next() : next; }
        finally { committing = false; }
      });
    }
    try {
      const next = await withExecutionEffects({
        jobId: admitted.receipt, runId: claim.id, stepName: claim.stage,
        signal: held.signal, timeoutMs: options.stallMs ?? defaultStallMs,
      }, () => {
        const effects = currentEffects()!;
        function check() {
          held.assertOwned();
          if (!committing) effects.check();
        }
        check();
        return run(admitted, {
          check,
          active() {
            held.assertOwned();
            if (!committing) effects.progress();
          },
          transaction: action => immediateTransaction(db, check, action),
        });
      });
      if (typeof next === "function" || next.to !== "yielded") finish(next);
    } catch (caught) {
      const error = caught instanceof OperationFailure ? caught.cause : caught;
      // A yielded, expired or cancelled claim can already have a new owner.
      // Never retry or finish on that owner's behalf.
      if (error instanceof LostLease) throw error;
      held.assertOwned();
      if (error instanceof OperationDeferred) {
        finish({ to: "defer", at: Date.now() + error.delayMs, wakeable: error.wakeable });
        return;
      }
      if (options.retry) {
        finish(options.retry(claim));
        throw error;
      }
      const pressure = storagePressure(error);
      if (pressure || error instanceof DestinationPending || error instanceof PublicationDemandChanged) {
        finish({ to: "defer", at: Date.now() + (pressure ? 60_000 : 5_000), wakeable: true });
        return;
      }
      const fallback = admitted.failureCode ?? claim.kind + "-failed";
      const reason = error instanceof StepDeadlineError ? "operation-stalled" : operationFailure(caught, fallback);
      finish({ to: "retry", reason, limit: admitted.max_attempts ?? 5,
        at: Date.now() + Math.min(300_000, 5_000 * 2 ** claim.failures) });
      throw error;
    }
  } finally {
    lease?.stop();
    admitted.release();
  }
}

export function operationDispatcher(host: WorkerStartup, options: Options = {}) {
  if ("processJob" in options) throw new Error("Cannot replace worker dispatch");
  if (options.stallMs !== undefined) validateStallMs(options.stallMs);
  const locks = host.activeLocks ??= new Set();
  const lifecycle = bindLifecycle(host, options);
  const service = bindServices(host, options, lifecycle.observeTransfers);
  const next = createWorkerAdmission(host.db, lifecycle.families, locks, options.leaseMs);
  return async () => {
    if (host.shouldStop?.()) return false;
    const admitted = next();
    if (!admitted) return false;
    try {
      await executeOperation(host.db, admitted, (slot, turn) =>
        "work" in slot ? lifecycle.run(slot, turn) : service(slot, turn), { stallMs: options.stallMs });
      return true;
    } finally {
      host.onAcquisitionChange?.();
    }
  };
}
