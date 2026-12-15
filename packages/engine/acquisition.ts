import { itemKey, type LibraryItemRef } from "./item";

// These are in-memory transitions, not new journal entries. An exception (including
// a suspended workflow) must escape, never become a reason to try another release.
export const rejectionReasons = ["blocked","oversize","capacity","coverage","unsupported",
  "reuse","stalled","invalid-files","wrong-file","not-improved"] as const;
export type RejectionReason = typeof rejectionReasons[number];

export class RejectedRelease {
  constructor(readonly reason: RejectionReason, readonly key: string, readonly hash?: string, readonly detail?: string) {
    if (!key.trim()) throw new Error("Missing rejected release identity");
  }
}

// Only after settling the pinned add, never from a release-health check alone.
export class ReconciledBlock extends RejectedRelease {
  constructor(key: string, hash: string, readonly reconciliation: "bound" | "absent") {
    super("blocked", key, hash);
  }
}

type Outcome<T> = Promise<T | RejectedRelease | "done">;
type Selection<T> = Promise<T | "retry" | "done">;
export type Evidence<F extends (...args: never[]) => unknown> = Exclude<Awaited<ReturnType<F>>, string | RejectedRelease>;

export type RejectionPolicy = {
  transaction(decide: () => "done" | "retry"): "done" | "retry";
  substitution: "fixed" | "allowed";
  record(rejection: RejectedRelease, action: "next" | "stop"): void;
};

type Scope = {
  items: readonly (LibraryItemRef | string)[];
  assertActive(): void;
  recovery?: RejectionPolicy;
};

async function recover(scope: Scope, rejection: RejectedRelease): Promise<"done" | "retry"> {
  const policy = scope.recovery;
  if (!policy) throw new Error("No replacement policy for this acquisition");
  // A returning request must either join the surviving reservation or see
  // it already released. Never read permission outside the decision write.
  return policy.transaction(() => {
    scope.assertActive();
    const action = policy.substitution === "allowed" ? "next" : "stop";
    policy.record(rejection, action);
    return action === "next" ? "retry" : "done";
  });
}

type Import<S, I, V> = {
  inspect(source: S): Outcome<I>;
} & ({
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

// The adapter validates saved identities and reconstructs evidence. Only the
// engine decides which effect can run next and when alternatives are legal.
export type Recovery<A, R, D, S> = (
  | { stage: "register"; release: R }
  | { stage: "observe"; attachment: D }
  | { stage: "inspect"; source: S }
  | { stage: "rejected"; rejection: RejectedRelease }
) & { resumeAfter: A | null };

export type Alternatives<A> = {
  insert(...attempts: A[]): void;
  replace(...attempts: A[]): void;
};

export type MediaAdapter<A, R, D, S, I, V> = Scope & {
  // Dynamic discovery must not run while reconciling an earlier selection.
  attempts: readonly A[] | (() => Promise<readonly A[]>);
  select(attempt: A, alternatives: Alternatives<A>): Selection<R | RejectedRelease>;
  exhausted(): Promise<"done">;
} & (
  // A multipart request can submit several independent, durable child jobs.
  { enqueueDownloads(release: R): Selection<"queued" | RejectedRelease> } |
  (Registration<R, D, S, I, V> & {
    resumePublication?(): Promise<"done" | undefined>;
    restore?(): Promise<Recovery<A, R, D, S> | undefined>;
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
  mode: "new" | "reconcile"): Promise<"retry" | "done"> {
  checkScope(adapter);
  const attachment = await adapter.attach(release);
  if (attachment === "done") return "done";
  if (attachment instanceof RejectedRelease) {
    if (mode === "reconcile" && !(attachment instanceof ReconciledBlock))
      throw new Error("Cannot reconcile pending registration");
    return recover(adapter, attachment);
  }
  return receiveDownload(adapter, attachment);
}

export async function acquire<A, R, D, S, I, V>(adapter: MediaAdapter<A, R, D, S, I, V>): Promise<"done"> {
  checkScope(adapter);
  let start = 0;
  if ("attach" in adapter) {
    if (await adapter.resumePublication?.() === "done") return "done";
    const saved = await adapter.restore?.();
    if (saved) {
      if (saved.resumeAfter !== null) {
        if (typeof adapter.attempts === "function") throw new Error("Recovery requires a stable attempt list");
        const index = adapter.attempts.indexOf(saved.resumeAfter);
        if (index < 0 || adapter.attempts.lastIndexOf(saved.resumeAfter) !== index)
          throw new Error("Missing or ambiguous recovery attempt");
        start = index + 1;
      }
      adapter.assertActive();
      switch (saved.stage) {
        case "register":
          if (await registerRelease(adapter, saved.release, "reconcile") === "done") return "done";
          break;
        case "observe":
          if (await receiveDownload(adapter, saved.attachment) === "done") return "done";
          break;
        case "inspect":
          if (await importVersion(adapter, saved.source) === "done") return "done";
          break;
        case "rejected":
          if (await recover(adapter, saved.rejection) === "done") return "done";
          break;
        default: throw new Error("Unknown acquisition recovery stage");
      }
      adapter.assertActive();
      if (saved.resumeAfter === null) throw new Error("Retained acquisition requires another source");
    }
  }
  adapter.assertActive();
  const attempts = typeof adapter.attempts === "function" ? await adapter.attempts() : adapter.attempts;
  const queue = attempts.slice(start);
  for (let position = 0; position < queue.length; position++) {
    adapter.assertActive();
    const release = await adapter.select(queue[position]!, {
      insert: (...entries) => { queue.splice(position + 1, 0, ...entries); },
      replace: (...entries) => { queue.splice(position + 1, queue.length, ...entries); },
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
