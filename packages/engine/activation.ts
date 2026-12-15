// The publisher proves these exact bindings, not just the title or the
// existence of a file. Identity includes the ordered paths and media keys.
export type PublicationBinding = {itemId:string; identity:string};

export type VerificationWindow = { interval: number; deadline: number; scanAt: number };

// Wakes advance the next read, never the deadline or the next permitted scan.
export function verificationWindow(now: number, attempts = 120, retryMs = 5000): VerificationWindow {
  const interval = Math.max(1, retryMs);
  return { interval, deadline: now + Math.max(0, attempts - 1) * interval, scanAt: 0 };
}

export function verificationCheck(window: VerificationWindow, now: number) {
  const scan = now >= window.scanAt;
  return {
    scan, final: now >= window.deadline,
    afterScan: scan ? { ...window, scanAt: now + 30_000 } : window,
    nextRead: (after: number) => Math.min(after + window.interval, window.deadline),
  };
}

// A staged version may cover less than the request, but never more. Only
// splittable batches may reserve a successor for still-unfulfilled members.
export type PublicationBatch = {
  scope: readonly string[];
  finish?(): undefined;
  partial?: {
    // Late reservations may need work but cannot inherit an earlier proof.
    joined?(): readonly string[];
    missing(): readonly string[];
    enqueue(items: string[]): undefined;
  };
};

function assertScope(batch: PublicationBatch, projected: readonly string[]) {
  const scope = new Set(batch.scope);
  if (!scope.size || scope.size !== batch.scope.length || batch.scope.some(id => !id) ||
      projected.length !== new Set(projected).size ||
      projected.some(id => !scope.has(id)) || (!batch.partial && projected.length !== scope.size))
    throw new Error("Publication outside the acquisition scope");
}

// Runs under the same write lock as promotion. Read demand before closing
// the reservation, release it before allocating the remaining work.
function settle(batch: PublicationBatch, verified: readonly string[]) {
  const missing = new Set(batch.partial?.missing());
  if (verified.some(id => missing.has(id))) throw new Error("Verified publication still missing");
  const reserved = new Set([...batch.scope, ...(batch.partial?.joined?.() ?? [])]);
  const remaining = [...reserved].filter(id => missing.has(id));
  batch.finish?.();
  if (batch.partial && remaining.length) batch.partial.enqueue(remaining);
}

// When the operation outlived a previously committed projection, use the
// actual active members under the lock. A withdrawal is never a proof.
export function reconcileBatch(batch: PublicationBatch, result:
  { selected: readonly string[] } | { withdrawn: true }) {
  const verified = "selected" in result ? result.selected : [];
  if ("selected" in result && !verified.length) throw new Error("Missing selected publication");
  assertScope(batch, verified);
  settle(batch, verified);
}

export function exactCoverage(expected: readonly string[], actual: readonly string[]) {
  const ids = new Set(actual);
  return ids.size === actual.length && ids.size === expected.length &&
    new Set(expected).size === expected.length && expected.every(id => ids.has(id));
}

type Publisher<T> = {
  // An idempotent projection (for instance a directory of links) reconciles
  // all desired bindings. Independent writes need authoritative receipts.
  submit(missing: readonly string[]): Promise<unknown>;
  receipts?: {
    scope: readonly string[];
    wanted: readonly string[];
    submitted(): Promise<readonly string[]>;
    retract(obsolete: readonly string[]): Promise<void>;
    cancel(): T;
  };
};

type Publication<T> = {
  batch?: PublicationBatch;
  bindings(): readonly PublicationBinding[];
  assertActive?(): void;
  eligible?(): void;
  publisher?: Publisher<T>;
  // Independent writes require individual confirmations. Only an atomic
  // projection can acknowledge the batch with a boolean.
  verify(): Promise<boolean | readonly string[]>;
  promote(verified: string[]): T;
  unverified(): T;
  changed?(): T;
};

function snapshot(bindings: readonly PublicationBinding[]) {
  const proof = new Map<string,string>();
  for (const {itemId,identity} of bindings) {
    if (!itemId || !identity || proof.has(itemId)) throw new Error("Ambiguous publication bindings");
    proof.set(itemId,identity);
  }
  return proof;
}

// The returned action belongs in the same write transaction as activation
// and, for dispatched work, acknowledgement of the operation.
export async function prepareActivation<T>(input: Publication<T>): Promise<() => T> {
  const {publisher, assertActive} = input;
  const batch = input.batch && {...input.batch, scope:[...input.batch.scope]};
  const receipts = publisher?.receipts;
  assertActive?.();
  // Retracting a staged item needs proof of scope and withdrawal, not a
  // healthy file. Never retract by path or outside this publisher's scope.
  let accepted = new Set<string>();
  if (receipts) {
    const scope = new Set(receipts.scope);
    const wanted = new Set(receipts.wanted);
    if (!scope.size || scope.size !== receipts.scope.length || wanted.size !== receipts.wanted.length ||
        receipts.wanted.some(id => !id || !scope.has(id)) || receipts.scope.some(id => !id))
      throw new Error("Invalid publication scope");
    const submitted = async () => {
      const ids = await receipts.submitted();
      if (!Array.isArray(ids) || ids.some(id => !scope.has(id)) || new Set(ids).size !== ids.length)
        throw new Error("Unexpected submitted item");
      return new Set<string>(ids);
    };
    accepted = await submitted();
    assertActive?.();
    const obsolete = [...accepted].filter(id => !wanted.has(id));
    if (obsolete.length) {
      await receipts.retract(obsolete);
      assertActive?.();
      accepted = await submitted();
      assertActive?.();
      if ([...accepted].some(id => !wanted.has(id))) throw new Error("Retraction not verified");
    }
    if (!wanted.size) return () => {
      assertActive?.();
      return receipts.cancel();
    };
  }

  const expected = snapshot(input.bindings());
  const wanted = [...expected.keys()];
  if (!wanted.length) throw new Error("Empty publication");
  if (batch) assertScope(batch, wanted);
  if (receipts && !exactCoverage(receipts.wanted,wanted)) throw new Error("Publication changed coverage");
  function unchanged() {
    assertActive?.();
    const current = snapshot(input.bindings());
    return current.size === expected.size && wanted.every(id => current.get(id) === expected.get(id));
  }
  const missing = wanted.filter(id => !accepted.has(id));
  if (publisher && missing.length) {
    input.eligible?.();
    await publisher.submit(missing);
    if (!unchanged()) throw new Error("Publication changed during reconciliation");
  }
  const proof = await input.verify();
  const verified = Array.isArray(proof) ? exactCoverage(wanted,proof) : !receipts && proof === true;
  return () => {
    if (!unchanged()) {
      if (input.changed) return input.changed();
      throw new Error("Publication changed during verification");
    }
    if (!verified) return input.unverified();
    input.eligible?.();
    const result = input.promote([...wanted]);
    if (batch) settle(batch, wanted);
    return result;
  };
}

export async function activateVerified<T>(input: Publication<T> & {
  transaction(commit: () => T): T;
}): Promise<T> {
  const commit = await prepareActivation(input);
  return input.transaction(commit);
}
