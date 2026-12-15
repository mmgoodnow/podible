import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { reportStalledOperations } from "./operation-metrics";

type Effects = {
  jobId: number; runId: string; stepName: string; signal: AbortSignal;
  check(): void; progress(): void; phase(name: string): void; phases(): Phase[]; sequence: number;
};
type Phase = { name: string; startedAt: number; finishedAt?: number };
const scope = new AsyncLocalStorage<Effects>();
export const defaultStallMs = 5 * 60_000;
const active = new Set<{ effects: Effects; startedAt: number; progressAt: number; stallMs: number; phases: Phase[] }>();

export class StepDeadlineError extends Error {
  constructor(message: string) { super(message); this.name = "StepDeadlineError"; }
}

export function currentEffects(): Effects | undefined { return scope.getStore(); }
export function assertWorkflowBoundary() {
  if (scope.getStore()) throw new Error("Workflow steps and durable sleeps must be called outside effect handlers");
}
export function effectCheckpoint() {
  scope.getStore()?.progress();
}

/** Code-defined labels only: never put URLs, credentials or domain payloads here. */
export function effectPhase(name: string) {
  if (!/^[a-z][a-z0-9:-]{0,79}$/.test(name)) throw new Error("Invalid execution phase label");
  scope.getStore()?.phase(name);
}

/** Capture the current effect's code-defined intervals before its durable result is saved. */
export function effectPhaseReceipt() {
  const finishedAt = Date.now();
  return scope.getStore()?.phases().map(phase => ({
    name: phase.name, startedAt: phase.startedAt, finishedAt: phase.finishedAt ?? finishedAt,
  })) ?? [];
}

/** Stable within a step replay, independent for siblings within the step. */
export function effectOperationId(namespace: string): string | undefined {
  const effects = scope.getStore();
  if (!effects) return;
  return effectId([effects.runId, effects.stepName, namespace, effects.sequence++]);
}

/** A named effect that spans more than one checkpoint in the same generation. */
export function runEffectId(identity: readonly (string | number)[]): string | undefined {
  const effects = scope.getStore();
  return effects && effectId([effects.runId, identity]);
}

function effectId(parts: unknown[]) {
  const digest = createHash("sha256").update(JSON.stringify(parts)).digest("hex");
  return `${digest.slice(0, 8)}-${digest.slice(8, 12)}-4${digest.slice(13, 16)}-8${digest.slice(17, 20)}-${digest.slice(20, 32)}`;
}

/** Serialized manual requests have no worker run. Scope their retry identity
 * to a single durable registration, not to an individual HTTP connection. */
export function manualEffectId(identity: readonly (string | number)[]) {
  return effectId(["manual", identity]);
}

export function validateStallMs(timeoutMs: number) {
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 2_147_483_647)
    throw new Error("Invalid effect inactivity timeout");
}

/** timeoutMs limits inactivity, not runtime. Never race a still-running callback. */
export async function withExecutionEffects<T>(input: {
  jobId: number; runId: string; stepName: string; signal: AbortSignal; timeoutMs?: number;
}, handler: () => T | Promise<T>): Promise<T> {
  const { timeoutMs } = input;
  if (timeoutMs !== undefined) validateStallMs(timeoutMs);
  const controller = new AbortController();
  const signal = AbortSignal.any([input.signal, controller.signal]);
  let lastProgress = performance.now();
  let timer: ReturnType<typeof setTimeout> | undefined;
  function remaining() {
    return timeoutMs === undefined ? Infinity : lastProgress + timeoutMs - performance.now();
  }
  function expire() {
    if (signal.aborted) return;
    controller.abort(new StepDeadlineError("Step exceeded its inactivity deadline"));
    reportStalledOperations(executionDiagnostics(), true);
  }
  // Recheck at the previous deadline rather than allocating a timer per checkpoint.
  function watch() {
    if (signal.aborted) return;
    const delay = remaining();
    if (delay <= 0) expire();
    else timer = setTimeout(watch, Math.ceil(delay));
  }
  function check() {
    // A late continuation can run before an overdue timer.
    if (remaining() <= 0) expire();
    signal.throwIfAborted();
  }
  const effects: Effects = { ...input, sequence: 0,
    signal, check, progress() {
      check();
      lastProgress = performance.now();
      record.progressAt = Date.now();
    },
    phases: () => record.phases,
    phase: name => {
      effects.progress();
      const now = record.progressAt, previous = record.phases.at(-1);
      if (previous) previous.finishedAt = now;
      record.phases.push({ name, startedAt: now });
      if (record.phases.length > 12) record.phases.shift();
    } };
  const startedAt = Date.now();
  const record = { effects, startedAt, progressAt: startedAt, stallMs: timeoutMs ?? defaultStallMs, phases: [] as Phase[] };
  active.add(record);
  try {
    if (timeoutMs !== undefined) watch();
    check();
    const result = await scope.run(effects, handler);
    check();
    return result;
  } catch (error) {
    check();
    throw error;
  } finally {
    clearTimeout(timer);
    active.delete(record);
    if (signal.reason instanceof StepDeadlineError) reportStalledOperations(executionDiagnostics());
    controller.abort(new Error("Effect handler has exited"));
  }
}

/** Progress age, not merely an engine lease heartbeat. Unknown external effects stay fenced. */
export function executionDiagnostics(now = Date.now(), stallMs?: number) {
  return [...active].map(({ effects, startedAt, progressAt, phases, stallMs: threshold }) => {
    return { jobId: effects.jobId, runId: effects.runId, stepName: effects.stepName,
      startedAt, progressAt, phases: phases.map(phase => ({ ...phase })),
      aborted: effects.signal.aborted, stalled: effects.signal.reason instanceof StepDeadlineError || now - progressAt >= (stallMs ?? threshold) };
  });
}
