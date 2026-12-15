import { itemKey, type LibraryItemRef } from "./item";
import { searchWindow, type CandidateHistory, type Discovery } from "./choices";
import type { recoveryReservation } from "./parts";

// These are in-memory transitions, not new journal entries. An exception (including
// a suspended workflow) must escape, never become a reason to try another release.
export const rejectionReasons = ["blocked","oversize","capacity","coverage","unsupported",
  "reuse","stalled","missing-transfer","invalid-files","wrong-file","not-improved"] as const;
export type RejectionReason = typeof rejectionReasons[number];

export class RejectedRelease {
  constructor(readonly reason: RejectionReason, readonly key: string, readonly hash?: string, readonly detail?: string) {
    if (!key.trim()) throw new Error("Missing rejected release identity");
  }
}

// Only after settling the pinned add, never from a release-health check alone.
export class ReconciledRejection extends RejectedRelease {
  constructor(reason: "blocked" | "reuse" | "capacity", key: string, hash: string,
    readonly reconciliation: "bound" | "absent", detail?: string) {
    super(reason, key, hash, detail);
    if (reconciliation !== "absent" && (reconciliation !== "bound" || reason === "capacity"))
      throw new Error("Invalid registration reconciliation");
  }
}

type Outcome<T> = Promise<T | RejectedRelease | "done">;
type Selection<T> = Promise<T | "retry" | "done">;
export type Evidence<F extends (...args: never[]) => unknown> = Exclude<Awaited<ReturnType<F>>, string | RejectedRelease>;

export type RecoveryAction = "next" | "stop";
export type RejectionPolicy = {
  transaction(decide: () => "done" | "retry"): "done" | "retry";
  substitution: "fixed" | "allowed";
  // A single operation is already fenced by its lease. Separate writers
  // must agree on one outcome before any of them advances the selection.
  coordination?(rejection: RejectedRelease): {
    actor: "parent" | "child";
    reservation: ReturnType<typeof recoveryReservation>;
  } | undefined;
  clearAbsentRegistration?(): void;
  record(rejection: RejectedRelease, action: RecoveryAction): RecoveryAction;
};

type Scope = {
  items: readonly (LibraryItemRef | string)[];
  assertActive(): void;
  recovery?: RejectionPolicy;
};

export async function recover(scope: Scope, rejection: RejectedRelease): Promise<"done" | "retry"> {
  const policy = scope.recovery;
  if (!policy) throw new Error("No replacement policy for this acquisition");
  // A returning request must either join the surviving reservation or see
  // it already released. Never read permission outside the decision write.
  return policy.transaction(() => {
    scope.assertActive();
    const permission = policy.substitution === "allowed" ? "next" : "stop";
    const group = policy.coordination?.(rejection);
    const action = group ? group.reservation.claim(group.actor, permission) : permission;
    const committed = policy.record(rejection, action);
    // Once the client proves absence, consume the pending add with the
    // rejection. A restart must not treat it as another instruction to add.
    if (rejection instanceof ReconciledRejection && rejection.reconciliation === "absent")
      policy.clearAbsentRegistration?.();
    // A delegated winner queues a continuation, never an inline retry too.
    return action === "next" && committed === "next" && group?.actor !== "child" ? "retry" : "done";
  });
}

type Import<S, I, V> = {
  inspect(source: S): Outcome<I>;
} & ({
  // Both paths return evidence for the same publisher used after import.
  // Only the staged version can take precedence over an in-flight transfer.
  stagedVersion?(): Promise<V | undefined>;
  reusableVersion?(): Promise<V | undefined>;
  claim(inspection: I): Outcome<V>;
  publish(version: V): Promise<"done">;
} | {
  // The worker commits the staged version and moves to verification in one
  // transaction. The verifier may run in another process after a restart.
  stageForPublication(inspection: I): Promise<"done">;
});

type Transfer<D, S, I, V> = {
  download(attachment: D): Outcome<S>;
} & Import<S, I, V>;

type Registration<R, D, S, I, V> = Scope & { attach(release: R): Outcome<D> } & Transfer<D, S, I, V>;

type Source = { key: string; infoHash: string };
type Eligibility = {
  isBlocked(source: Source): boolean;
  history?: Pick<CandidateHistory,"find" | "assertSelection">;
};

// Checkpoints are evidence of effects, not instructions from the family.
// The position belongs to the whole release. A retained source never uses
// a search position, and can disappear from discovery while being inspected.
type Located<A,T> = Source & { position: number; read(attempt: A): T | Promise<T> };
type Inspected<A,S> = Source & {
  position: number | { retained(attempt: A): boolean };
  validate?(): void;
  read(): S | Promise<S>;
};
export type Checkpoints<A,R,D,S> = Eligibility & {
  registration?: Located<A,R> | null;
  transfer?: Located<A,D> | null;
  inspection?: Inspected<A,S> | null;
};

export type Alternatives<A> = {
  insertRetained(...attempts: A[]): void;
};

export type MediaAdapter<A, R, D, S, I, V> = Scope & {
  discovery: Discovery<A>;
  select(attempt: A, alternatives: Alternatives<A>): Selection<R | RejectedRelease>;
  exhausted(): Promise<"done">;
} & (
  // A multipart request can submit several independent, durable child jobs.
  { enqueueDownloads(release: R): Selection<"queued" | RejectedRelease> } |
  (Registration<R, D, S, I, V> & {
    checkpoints?: Checkpoints<A,R,D,S>;
  })
);

function checkScope(scope: Scope) {
  const keys = new Set(scope.items.map(item => typeof item === "string" ? item : itemKey(item)));
  if (!keys.size || keys.size !== scope.items.length) throw new Error("Expected distinct acquisition items");
  scope.assertActive();
}

// A checkpoint may resume at either boundary, without repeating earlier effects.
export async function importVersion<S, I, V>(adapter: Scope & Import<S, I, V>, source: S): Promise<"retry" | "done"> {
  checkScope(adapter);
  const evidence = await adapter.inspect(source);
  if (evidence instanceof RejectedRelease) return recover(adapter, evidence);
  if (evidence === "done") return "done";
  adapter.assertActive();
  if ("stageForPublication" in adapter) return adapter.stageForPublication(evidence);
  const version = await adapter.claim(evidence);
  if (version instanceof RejectedRelease) return recover(adapter, version);
  if (version === "done") return "done";
  adapter.assertActive();
  return adapter.publish(version);
}

export async function receiveDownload<D, S, I, V>(adapter: Scope & Transfer<D, S, I, V>, attachment: D): Promise<"retry" | "done"> {
  checkScope(adapter);
  const source = await adapter.download(attachment);
  if (source instanceof RejectedRelease) return recover(adapter, source);
  if (source === "done") return "done";
  return importVersion(adapter, source);
}

// An interrupted add may already exist at the client. A refusal to attach
// cannot authorize a second add until the first has been reconciled.
export async function registerRelease<R, D, S, I, V>(adapter: Registration<R, D, S, I, V>, release: R,
  mode: "new" | Source): Promise<"retry" | "done"> {
  checkScope(adapter);
  const attachment = await adapter.attach(release);
  if (attachment === "done") return "done";
  if (attachment instanceof RejectedRelease) {
    if (mode !== "new" && (!(attachment instanceof ReconciledRejection) || attachment.key !== mode.key ||
        attachment.hash?.toLowerCase() !== mode.infoHash.toLowerCase()))
      throw new Error("Cannot reconcile pending registration");
    return recover(adapter, attachment);
  }
  return receiveDownload(adapter, attachment);
}

// The child of a multipart choice has a transfer, not a search budget.
// Its owner records the outcome and coordinates any remaining alternatives.
export async function continueTransfer<D, S, I, V>(
  adapter: Scope & Transfer<D,S,I,V>, eligibility: Eligibility, saved: Source & (
    { attachment: D } | { read(): S | Promise<S>; validate?(): void }
  ),
): Promise<"retry" | "done"> {
  checkScope(adapter);
  const {key,infoHash} = saved;
  if ("read" in saved) saved.validate?.();
  const previous = eligibility.history?.find(key,infoHash);
  if (previous) return recover(adapter,previous);
  if (eligibility.isBlocked({key,infoHash}))
    return recover(adapter,new RejectedRelease("blocked",key,infoHash));
  if ("read" in saved) return importVersion(adapter,await saved.read());
  return receiveDownload(adapter,saved.attachment);
}

export async function acquire<A, R, D, S, I, V>(adapter: MediaAdapter<A, R, D, S, I, V>): Promise<"done"> {
  checkScope(adapter);
  const substitution = adapter.recovery?.substitution ?? "allowed";
  const checkpoints = "attach" in adapter ? adapter.checkpoints : undefined;
  const {registration,transfer,inspection} = checkpoints ?? {};
  if ([registration,transfer,inspection].filter(Boolean).length > 1)
    throw new Error("Conflicting acquisition checkpoints");
  const saved = registration ?? transfer ?? inspection;
  if ("publish" in adapter) {
    const staged = await adapter.stagedVersion?.();
    adapter.assertActive();
    if (staged !== undefined) {
      if (registration) throw new Error("Publication conflicts with a pending registration");
      return adapter.publish(staged);
    }
    if (!saved && adapter.reusableVersion) {
      const reusable = await adapter.reusableVersion();
      adapter.assertActive();
      if (reusable !== undefined) return adapter.publish(reusable);
    }
  }
  const location = saved?.position;
  const pinned = typeof location === "number" ? location : undefined;
  const attempts = searchWindow(adapter.discovery,substitution,pinned);
  let start = 0;
  if (saved && checkpoints && "attach" in adapter) {
    if (!saved.key?.trim() || !saved.infoHash?.trim()) throw new Error("Missing recovery identity");
    if (pinned !== undefined) {
      if (attempts[0] == null || attempts.lastIndexOf(attempts[0]!) !== 0)
        throw new Error("Missing or ambiguous recovery attempt");
      checkpoints.history?.assertSelection(pinned,saved.key);
      start = 1;
    } else {
      if (!inspection || !location || typeof location !== "object")
        throw new Error("Missing recovery position");
      const matches = (adapter.discovery.retained ?? []).filter(location.retained);
      if (matches.length > 1) throw new Error("Ambiguous retained source");
      start = matches.length ? attempts.indexOf(matches[0]!) + 1 : 0;
    }
    adapter.assertActive();
    // An add without a reply must reconcile at the client, even if the
    // release has since been blocked. Only a settled add can be replaced.
    let outcome: "done" | "retry";
    if (registration) {
      outcome = await registerRelease(adapter,await registration.read(attempts[0]!),registration);
    } else if (transfer) {
      const attachment = await transfer.read(attempts[0]!);
      outcome = await continueTransfer(adapter,checkpoints,{key:transfer.key,infoHash:transfer.infoHash,attachment});
    } else if (inspection) {
      outcome = await continueTransfer(adapter,checkpoints,inspection);
    } else {
      throw new Error("Missing acquisition checkpoint");
    }
    if (outcome === "done") return "done";
  }
  adapter.assertActive();
  const queue = attempts.slice(start);
  for (let position = 0; position < queue.length; position++) {
    if (position && substitution === "fixed") break;
    adapter.assertActive();
    const release = await adapter.select(queue[position]!, {
      insertRetained: (...entries) => { queue.splice(position + 1, 0, ...entries); },
    });
    if (release === "done") return "done";
    if (release === "retry") continue;
    if (release instanceof RejectedRelease) {
      if (await recover(adapter,release) === "done") return "done";
      continue;
    }
    if ("enqueueDownloads" in adapter) {
      adapter.assertActive();
      const outcome = await adapter.enqueueDownloads(release);
      if (outcome instanceof RejectedRelease) {
        if (await recover(adapter, outcome) === "done") return "done";
        continue;
      }
      // A handoff includes all its parts. Later choices are replacements,
      // not more downloads to launch in parallel.
      if (outcome !== "retry") return "done";
      continue;
    }
    if (await registerRelease(adapter, release, "new") === "done") return "done";
  }
  adapter.assertActive();
  return adapter.exhausted();
}
