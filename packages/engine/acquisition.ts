import { itemKey, type LibraryItemRef } from "./item";

// These are in-memory transitions, not new journal entries. An exception (including
// a suspended workflow) must escape, never become a reason to try another release.
type Outcome<T> = Promise<T | "retry" | "done">;
export type Evidence<F extends (...args: never[]) => unknown> = Exclude<Awaited<ReturnType<F>>, string>;

type Scope = {
  items: readonly (LibraryItemRef | string)[];
  assertActive(): void;
};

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
} & (Import<S, I, V> | { enqueueImport(source: S): Promise<"done"> });

type Registration<R, D, S, I, V> = Scope & { attach(release: R): Outcome<D> } & Transfer<D, S, I, V>;

export type Alternatives<A> = {
  insert(...attempts: A[]): void;
  replace(...attempts: A[]): void;
};

export type MediaAdapter<A, R, D, S, I, V> = Scope & {
  attempts: readonly A[];
  select(attempt: A, alternatives: Alternatives<A>): Outcome<R>;
  exhausted(): Promise<"done">;
} & (
  // A multipart request can submit several independent, durable child jobs.
  { enqueueDownloads(release: R): Outcome<"queued"> } |
  Registration<R, D, S, I, V>
);

function checkScope(scope: Scope) {
  const keys = new Set(scope.items.map(item => typeof item === "string" ? item : itemKey(item)));
  if (!keys.size || keys.size !== scope.items.length) throw new Error("Expected distinct acquisition items");
  scope.assertActive();
}

// A job may resume at either boundary when the previous phase committed a
// child job in the same transaction as the release or download receipt.
export async function importVersion<S, I, V>(adapter: Scope & Import<S, I, V>, source: S): Promise<"retry" | "done"> {
  checkScope(adapter);
  const evidence = await adapter.inspect(source);
  if (evidence === "retry") return "retry";
  if (evidence === "done") return "done";
  adapter.assertActive();
  if ("stageForPublication" in adapter) return adapter.stageForPublication(evidence);
  const version = await adapter.claim(evidence);
  if (version === "retry") return "retry";
  if (version === "done") return "done";
  adapter.assertActive();
  return adapter.publish(version);
}

export async function receiveDownload<D, S, I, V>(adapter: Scope & Transfer<D, S, I, V>, attachment: D): Promise<"retry" | "done"> {
  checkScope(adapter);
  const source = await adapter.download(attachment);
  if (source === "retry") return "retry";
  if (source === "done") return "done";
  if ("enqueueImport" in adapter) {
    adapter.assertActive();
    return adapter.enqueueImport(source);
  }
  return importVersion(adapter, source);
}

// An interrupted add may already exist at the client. A refusal to attach
// cannot authorize a second add until the first has been reconciled.
export async function registerRelease<R, D, S, I, V>(adapter: Registration<R, D, S, I, V>, release: R,
  mode: "new" | "reconcile"): Promise<"retry" | "done"> {
  checkScope(adapter);
  const attachment = await adapter.attach(release);
  if (attachment === "done") return "done";
  if (attachment === "retry") {
    if (mode === "reconcile") throw new Error("Cannot reconcile pending registration");
    return "retry";
  }
  return receiveDownload(adapter, attachment);
}

export async function acquire<A, R, D, S, I, V>(adapter: MediaAdapter<A, R, D, S, I, V>): Promise<"done"> {
  checkScope(adapter);
  const queue = [...adapter.attempts];
  let queued = false;
  for (let position = 0; position < queue.length; position++) {
    adapter.assertActive();
    const release = await adapter.select(queue[position]!, {
      insert: (...entries) => { queue.splice(position + 1, 0, ...entries); },
      replace: (...entries) => { queue.splice(position + 1, queue.length, ...entries); },
    });
    if (release === "done") return "done";
    if (release === "retry") continue;
    if ("enqueueDownloads" in adapter) {
      adapter.assertActive();
      const outcome = await adapter.enqueueDownloads(release);
      if (outcome === "done") return "done";
      if (outcome === "queued") queued = true;
      continue;
    }
    if (await registerRelease(adapter, release, "new") === "done") return "done";
  }
  adapter.assertActive();
  return queued ? "done" : adapter.exhausted();
}
