import { Scheduler, type Schedule } from "./scheduler";

type Json = string | number | boolean | null | Json[] | { [key: string]: Json };

export type Operation = {
  id: string;
  kind: string;
  stage: string;
  input_json: string;
  state_json: string | null;
  status: string;
  due_ms: number;
  updated_ms: number;
  failures: number;
  failure: string | null;
  wake_seq: number;
  lease: string | null;
};

export type IndependentWork = {
  kind: string;
  concurrency: number;
  leaseMs: number;
  accepts(row: Pick<Operation, "id" | "kind" | "stage" | "input_json">): boolean;
};
export type Claim = Operation & { lease: string };

// A typed request to release the lease and resume the same work later.
// Explicit holds are minimum delays. A subscription may opt into early wakes.
export class OperationDeferred extends Error {
  readonly wakeable: boolean;
  constructor(readonly delayMs: number, { wakeable = false } = {}) {
    super("Operation deferred");
    if (!Number.isSafeInteger(delayMs) || delayMs < 1) throw Error("Invalid operation delay");
    this.wakeable = wakeable;
  }
}

export type Transition =
  | { to: "done" }
  | { to: "cancelled" }
  | { to: "ready"; stage: string; state?: Json }
  | { to: "waiting"; stage: string; deadline: number; state?: Json }
  | { to: "defer"; at: number; wakeable?: boolean }
  | { to: "retry"; reason: string; at: number; limit: number };

export const live = ["ready", "waiting", "running"] as const;
export const operationStatuses = [...live, "failed", "cancelled", "done"] as const;
type Status = typeof operationStatuses[number];
type Change = Pick<Operation, "updated_ms"> & Partial<Pick<Operation,
  "due_ms" | "stage" | "state_json" | "failures" | "failure" | "lease">> & { status?: Status };

type Fence =
  | { id: string; lease: string; unexpiredAt: number }
  | { id: string; statuses: readonly Status[] }
  | { id: string; kind: string; status: "failed" };

function leaseFence({ id, lease }: Claim, now: number) {
  return { id, lease, unexpiredAt: now };
}

/** All methods use the same SQLite connection. write acquires the writer lock
 * before reads, joins outer transactions and rolls back on any exception. */
export interface OperationRows {
  write<T>(action: () => T): T;
  get(id: string): Operation | null;
  remove(id: string): void;
  insert(row: Pick<Operation, "id" | "kind" | "stage" | "input_json" | "due_ms" | "updated_ms"> & { status: "ready" }): void;
  snapshot(now: number): readonly Pick<Operation, "id" | "kind" | "stage" | "input_json" | "status" | "due_ms">[];
  start(id: string, change: Pick<Claim, "lease" | "due_ms" | "updated_ms"> & { status: "running" }): void;
  update(where: Fence, change: Change): number;
  wake(id: string, now: number): number;
}

export interface OperationPolicy {
  checkStage(id: string, kind: string, stage: string): void;
  isIndependent(row: Pick<Operation, "kind">): boolean;
  encodeState(state: Json): string;
  manualRetryState?(row: Operation): Json | undefined;
  LostLease: new (message: string) => Error;
}

/** due_ms is the next runnable time, including the expiry of an in-flight lease. */
export class Operations {
  constructor(private readonly rows: OperationRows, private readonly policy: OperationPolicy,
    protected readonly clock = Date.now) {}

  get(id: string) {
    return this.rows.get(id);
  }

  enqueue(id: string, kind: string, stage: string, input: unknown,
    { repeatCompleted, notBefore }: { repeatCompleted?: boolean; notBefore?: number } = {}) {
    this.policy.checkStage(id, kind, stage);
    if (notBefore !== undefined && !Number.isSafeInteger(notBefore)) throw new Error("Invalid operation schedule");
    const input_json = JSON.stringify(input);
    return this.rows.write(() => {
      const now = this.clock();
      const prior = this.get(id);
      if (prior) {
        if (prior.kind !== kind || prior.input_json !== input_json) throw new Error("Conflicting operation identity");
        if (!repeatCompleted || prior.status !== "done") return false;
        this.rows.remove(id);
      }
      this.rows.insert({
        // Scheduled starts are not subscriptions. A wake must not bypass the minimum start time.
        id, kind, stage, input_json, status: "ready", due_ms: Math.max(notBefore ?? now, now), updated_ms: now,
      });
      return true;
    });
  }

  scheduler<T>(read: (now: number) => readonly Schedule<T>[], locks: Set<string>, maxBypasses: number) {
    return new Scheduler({
      write: action => this.rows.write(action),
      now: () => this.clock(),
      start: (id, now, leaseMs) => {
        const row = this.get(id);
        if (!row || !live.some(status => status === row.status) || row.due_ms > now)
          throw Error("Operation changed during scheduling");
        return this.start(row, now, leaseMs);
      },
      yield: claim => this.advance(claim, () => {
        const row = this.get(claim.id)!;
        return { to: "ready", stage: row.stage, state: row.state_json === null ? undefined : JSON.parse(row.state_json) };
      }),
    }, read, locks, maxBypasses);
  }

  private start(row: Operation, now: number, leaseMs: number): Claim {
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) throw Error("Invalid lease");
    const change = { status: "running", lease: crypto.randomUUID(), updated_ms: now, due_ms: now + leaseMs } as const;
    this.rows.start(row.id, change);
    return { ...row, ...change };
  }

  claimIndependent(work: IndependentWork, id?: string) {
    return this.claim(work.kind, { ...work, id });
  }

  claim(kind: string, options: { leaseMs: number; concurrency: number; id?: string; accepts?: IndependentWork["accepts"] }): Claim | null {
    const { id, concurrency, leaseMs } = options;
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1 || !Number.isSafeInteger(concurrency) || concurrency < 1)
      throw new Error("Invalid operation limits");
    // Single-registration store clients use the same snapshot and selector.
    // An exact-id request narrows contenders, never the live capacity count.
    const { policy } = this;
    const slot = this.scheduler(now => this.rows.snapshot(now).flatMap(row => {
      if (row.kind !== kind || (row.due_ms <= now && id !== undefined && row.id !== id)) return [];
      return [{
        id: row.id, dueAt: row.due_ms, running: row.status === "running", lane: 0, priority: 0,
        limits: [{ key: kind, max: concurrency }], resources: [], leaseMs,
        get binding() {
          if (options.accepts && (!policy.isIndependent(row) || !options.accepts(row)))
            throw new Error("Invalid independent operation");
          return row.id;
        },
      }];
    }), new Set(), 1).claim();
    if (!slot) return null;
    slot.release();
    return slot.claim;
  }

  renew(claim: Claim, leaseMs: number) {
    if (!Number.isSafeInteger(leaseMs) || leaseMs < 1) throw new Error("Invalid lease");
    return this.rows.write(() => {
      const now = this.clock();
      return this.rows.update(leaseFence(claim, now), { due_ms: now + leaseMs, updated_ms: now }) === 1;
    });
  }

  /** Signal by durable operation ID. A wake racing with a running observer prevents it parking. */
  wake(id: string) {
    return this.rows.write(() => this.rows.wake(id, this.clock()) === 1);
  }

  cancel(id: string) {
    return this.rows.write(() => this.rows.update({ id, statuses: live }, {
      status: "cancelled", lease: null, updated_ms: this.clock(),
    }) === 1);
  }

  /** Revoke the old writer but keep the generation that owns the uncertain
   * effect. A failure settling it must retry settlement, not the original work. */
  redirect(id: string, from: string, stage: string, state?: Json) {
    this.rows.write(() => {
      const current = this.get(id);
      if (!current || current.stage !== from || stage === from)
        throw new Error("Operation changed before handoff");
      this.policy.checkStage(id, current.kind, stage);
      const now = this.clock();
      if (!this.rows.update({ id, statuses: [...live, "failed"] }, {
        status: "ready", lease: null, updated_ms: now, due_ms: now, failures: 0, failure: null, stage,
        state_json: state === undefined ? current.state_json : this.policy.encodeState(state),
      })) throw new Error("Operation cannot be handed off");
    });
  }

  /** External I/O happens outside this call. Only synchronous domain writes may join the commit. */
  advance(claim: Claim, apply: () => Transition) {
    return this.rows.write(() => {
      const current = this.get(claim.id);
      if (!current || current.lease !== claim.lease || current.due_ms <= this.clock())
        throw new this.policy.LostLease("Operation lease expired or revoked");
      return this.commit(current, apply(), claim.wake_seq, now => leaseFence(claim, now));
    });
  }

  // A single client snapshot can advance several subscriptions. Never
  // borrow a sibling's lease, consume its retry or mask a concurrent wake.
  shareObservation(owner: Claim, observed: Operation, step: Extract<Transition,{to:"ready"|"waiting"}>) {
    return this.rows.write(() => {
      const leader = this.get(owner.id);
      if (!leader || leader.status !== "running" || !owner.lease ||
          leader.lease !== owner.lease || leader.due_ms <= this.clock())
        throw new this.policy.LostLease("Observation lease expired or revoked");
      const row = this.get(observed.id);
      if (!row || row.id === owner.id || row.kind !== leader.kind || row.lease !== null ||
          row.failures || (row.status !== "waiting" && (row.status !== "ready" || row.due_ms > this.clock())) ||
          (Object.keys(row) as (keyof Operation)[]).some(key => row[key] !== observed[key])) return false;
      if (step.to !== "ready" && step.to !== "waiting") throw new Error("Invalid observation transition");
      const status = row.status;
      this.commit(row,step,row.wake_seq,now => {
        if (leader.due_ms <= now) throw new this.policy.LostLease("Observation lease expired");
        return {id:row.id,statuses:[status]};
      });
      return true;
    });
  }

  private commit(current:Operation, step:Transition, wakeSeq:number, fence:(now:number) => Fence) {
    if ("stage" in step) this.policy.checkStage(current.id, current.kind, step.stage);
    const now = this.clock();
    let failures = 0;
    let failure: string | null = null;
    let status: Status, due = now;
    switch (step.to) {
      case "retry":
        failures = current.failures + 1;
        failure = step.reason;
        status = failures >= step.limit ? "failed" : "ready";
        due = step.at;
        break;
      case "defer":
        failures = current.failures;
        failure = current.failure;
        status = step.wakeable ? "waiting" : "ready";
        if (!step.wakeable || current.wake_seq === wakeSeq) due = step.at;
        break;
      case "waiting":
        status = "waiting";
        if (current.wake_seq === wakeSeq) due = step.deadline;
        break;
      case "ready": case "done": case "cancelled": status = step.to; break;
      default: throw new Error("Invalid operation transition");
    }
    if (!Number.isSafeInteger(due) || (step.to === "retry" && (!Number.isSafeInteger(step.limit) || step.limit < 1)))
      throw new Error("Invalid operation timing or retry limit");
    // Both retries and deferrals resume the latest durable checkpoint, even
    // when the operation updated it after admission.
    const state_json = step.to === "retry" || step.to === "defer" ? current.state_json :
      step.to === "done" || step.to === "cancelled" || step.state === undefined ? null : this.policy.encodeState(step.state);
    const changed = this.rows.update(fence(now), {
      state_json,
      stage: "stage" in step ? step.stage : current.stage, status, failures, failure,
      due_ms: due, updated_ms: now, lease: null,
    });
    if (!changed) throw new this.policy.LostLease("Operation lease lost during commit");
    return status;
  }

  /** Save work completed by a parallel child without releasing the parent lease. */
  checkpoint(claim: Claim, state: Json, stage = claim.stage) {
    return this.rows.write(() => {
      this.policy.checkStage(claim.id, claim.kind, stage);
      const state_json = this.policy.encodeState(state);
      const now = this.clock();
      const changed = this.rows.update(leaseFence(claim, now), { state_json, stage, updated_ms: now });
      if (!changed) throw new this.policy.LostLease("Operation checkpoint lost ownership");
    });
  }

  restartCancelled(kind: string, id: string, state: Json) {
    return this.rows.write(() => {
      if (this.get(id)?.kind !== kind) return false;
      const now = this.clock();
      return this.rows.update({ id, statuses:["cancelled"] }, {
        status:"ready", due_ms:now, updated_ms:now, failures:0, failure:null,
        state_json:this.policy.encodeState(state),
      }) === 1;
    });
  }

  retryFailed(kind: string, id: string) {
    return this.rows.write(() => {
      const row = this.get(id);
      if (!row || row.kind !== kind || row.status !== "failed") return false;
      const reset = this.policy.manualRetryState?.(row);
      const now = this.clock();
      return this.rows.update({ kind, id, status: "failed" }, {
        status: "ready", due_ms: now, updated_ms: now, failures: 0, failure: null,
        ...(reset === undefined ? {} : {state_json:this.policy.encodeState(reset)}),
      }) === 1;
    });
  }
}
