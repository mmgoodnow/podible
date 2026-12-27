import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import type { Schedule, Scheduler } from "@podible/operations/scheduler";
import type { Claim } from "@podible/operations/store";
import { metricsWork } from "../db/service-operations";
import { operations } from "../runtime/persistence/operations";
import { dueHint, operationSnapshot } from "../db/operation-schedule";
import { foregroundOwners, lifecycleKinds, lifecycleRegistration, type Work } from "../runtime/persistence/lifecycle-operations";
import { isServiceKind, isServiceStage, serviceKinds, servicePolicy, type ServiceKind } from "../service-operations";
import { currentEffects } from "../runtime/execution-effects";
import { bookLockKey } from "../media/reuse-policy";

type Service = {
  kind: ServiceKind; receipt: number; failureCode?: string; book_id: number | null; release_id: number | null;
  max_attempts: number; generation: number; dedupe_key: string | null;
};
type Binding = Service | { work: Work } | { observation: true };
export type Slot = { claim: Claim; release(): void };
export type Admission = Slot & Service & { exclusive: boolean };
export type LifecycleAdmission = Slot & { work: Work; yieldToReady(): boolean };
type Capability = "worker" | "observation";

const priorities = { arrival: 3, assigned: 2, normal: 1, background: 0 };
const maxBypasses = 16;

const reservations = new WeakMap<object, { owner: Database; locks: Set<string>; started: boolean; selected: boolean }>();
const workers = new WeakMap<Set<string>, Scheduler<Binding>>();
export function exclusivePending(locks: Set<string>) {
  return locks.has("*") || !!workers.get(locks)?.draining;
}

// Payload-dependent reservations use the same item keys as acquisitions.
// An invalid payload takes the exclusive slot to fail safely in its binding.
function resources(kind: ServiceKind, bookId: number | null, input: string) {
  const { resource } = servicePolicy[kind];
  if (resource === "none") return [];
  if (resource === "exclusive") return ["*"];
  const payload = JSON.parse(input);
  if (resource === "chapters" && Number.isSafeInteger(payload?.manifestationId))
    return ["manifestation:" + payload.manifestationId, ...(bookId ? [bookLockKey("audio", bookId)] : [])];
  if (resource === "local" && bookId && (payload?.mediaType === "audio" || payload?.mediaType === "ebook"))
    return [bookLockKey(payload.mediaType, bookId)];
  return ["*"];
}

// Capabilities restrict which due rows a caller may run. They never hide
// another owner's live reservation. Resolve expensive resources lazily under
// the writer lock, only for active and otherwise dispatchable rows.
function admission(db: Database, families: readonly FamilyIdentity[], locks: Set<string>,
  capability: Capability, leaseMs?: number) {
  function project(now: number) {
    const result: Schedule<Binding>[] = [];
    const snapshot = operationSnapshot(db, now);
    const foreground = capability === "worker" ? foregroundOwners(db, snapshot, now) : new Set<string>();
    for (const row of snapshot) {
      const due = row.due_ms <= now;
      const base = { id: row.id, running: row.status === "running", dueAt: row.due_ms };
      if (isServiceKind(row.kind)) {
        if (due && capability !== "worker") continue;
        const { kind, receipt, book_id, release_id, max_attempts, dedupe_key, generation } = row;
        if (row.created_at === null || !isServiceStage(kind, row.stage)) throw Error("Invalid service operation");
        const policy = servicePolicy[kind];
        result.push({
          ...base, lane: serviceKinds.indexOf(kind), sequence: receipt, leaseMs: leaseMs ?? 90_000,
          priority: priorities[policy.priority], limits: [{ key: kind, max: policy.concurrency }],
          binding: { kind, receipt, book_id, release_id, max_attempts, dedupe_key, generation, failureCode: policy.failureCode },
          get resources() { return resources(kind, book_id, row.input_json); },
        });
      } else if (row.kind === metricsWork.kind) {
        if (due && capability !== "observation") continue;
        if (!metricsWork.accepts(row)) throw Error("Invalid observation operation");
        result.push({ ...base, lane: serviceKinds.length, leaseMs: metricsWork.leaseMs,
          priority: priorities.background, limits: [{ key: metricsWork.kind, max: metricsWork.concurrency }],
          resources: [], binding: { observation: true } });
      } else {
        if (due && capability !== "worker") continue;
        const entry = lifecycleRegistration(db, families, row, foreground);
        if (!entry) continue;
        result.push({
          ...base, leaseMs: leaseMs ?? entry.policy.leaseMs,
          lane: serviceKinds.length + (entry.foreground ? 1 : entry.reuse ? 2 : 3),
          priority: entry.foreground ? priorities.assigned : entry.reuse ? priorities.background : priorities.normal,
          limits: [{ key: entry.policy.kind, max: entry.policy.concurrency }],
          get resources() { return entry.resources; },
          get binding() { return { work: entry.work }; },
        });
      }
    }
    return result;
  }
  const kinds = capability === "worker" ? [...serviceKinds, ...lifecycleKinds] : [metricsWork.kind];
  const scheduler = operations(db).scheduler(project, locks, maxBypasses);
  if (capability !== "observation") workers.set(locks, scheduler);
  return () => {
    if (!scheduler.draining && !dueHint(db, kinds, Date.now())) return null;
    const admitted = scheduler.claim();
    if (!admitted) return null;
    const { binding, claim, release, yieldToReady } = admitted;
    const ticket = Object.freeze({
      ...("work" in binding ? { ...binding, yieldToReady } : "kind" in binding ? { ...binding, exclusive: locks.has("*") } : binding),
      claim: Object.freeze(claim),
      release() {
        reservations.delete(ticket);
        release();
      },
    });
    reservations.set(ticket, { owner: db, locks, started: false, selected: false });
    return ticket;
  };
}

export function createWorkerAdmission(db: Database, families: readonly FamilyIdentity[], locks: Set<string>, leaseMs?: number) {
  const poll = admission(db, families, locks, "worker", leaseMs);
  return (): Admission | LifecycleAdmission | null => {
    const next = poll();
    if (next && "observation" in next) throw Error("Unexpected observation");
    return next;
  };
}

export function claimObservation(db: Database, locks: Set<string>): Slot | null {
  const next = admission(db, [], locks, "observation")();
  if (next && !("observation" in next)) throw Error("Unexpected worker operation");
  return next;
}

// A copied claim (even a live one) is not a worker reservation. Do not
// accept a second execution, a different source, or an already released slot.
export function consumeAdmission(owner: Database, admission: Slot) {
  const reservation = reservations.get(admission);
  if (!reservation || reservation.owner !== owner || reservation.started)
    throw new Error("Missing worker admission");
  reservation.started = true;
  return () => reservations.get(admission) === reservation && reservation.locks.has(admission.claim.id);
}

// Enter a binding once, inside its own effect scope and after the lease check.
export function consumeSelection(admission: Admission, kind: ServiceKind, receipt: number) {
  const entry = reservations.get(admission);
  const effects = currentEffects();
  if (!entry?.started || entry.selected || admission.kind !== kind || admission.receipt !== receipt ||
      effects?.jobId !== receipt || effects.runId !== admission.claim.id || effects.stepName !== admission.claim.stage)
    throw new Error("Missing worker selection");
  effects.check();
  entry.selected = true;
}
