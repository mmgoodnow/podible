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
  // The complete input stays fixed across waits even when demand narrows
  // the set of items that should actually be submitted.
  inventory?: { seal: string; read(): string; confirmFiles?(): Promise<void> };
  finish?(): undefined;
  partial?: {
    // Late reservations may need work but cannot inherit an earlier proof.
    joined?(): readonly string[];
    missing(): readonly string[];
    enqueue(items: string[]): undefined;
  };
};

export function assertPublicationSeal(expected: string, actual: string) {
  if (!expected || actual !== expected)
    throw new Error("Publication changed since staging");
}

export function assertPublicationInventory(inventory: NonNullable<PublicationBatch["inventory"]>, seal = inventory.seal) {
  assertPublicationSeal(seal, inventory.read());
}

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
  if ("selected" in result && batch.inventory) assertPublicationInventory(batch.inventory);
  assertScope(batch, verified);
  settle(batch, verified);
}

export function exactCoverage<T>(expected: readonly T[], actual: readonly T[]) {
  const ids = new Set(actual);
  return ids.size === actual.length && ids.size === expected.length &&
    new Set(expected).size === expected.length && expected.every(id => ids.has(id));
}

// A lost projection is not a lost source. Only an explicit inventory of
// missing, still-wanted work may authorize a replacement acquisition.
export function publicationRepair(input: {
  content: "present" | "missing" | "unknown" | "not-selected";
  view: "present" | "missing" | "conflict" | "unknown" | "not-selected";
  missingDemand: boolean;
}) {
  const { content, view, missingDemand } = input;
  if (content === "unknown" || view === "unknown" || view === "conflict") return "blocked";
  if (content === "present" && view === "missing") return "repair-view";
  if (missingDemand) return "queue-acquisition";
  return "none";
}

type Publisher<T> = {
  // An idempotent projection (for instance a directory of links) reconciles
  // all desired bindings. Independent writes need authoritative receipts.
  submit(missing: readonly string[]): Promise<unknown>;
  receipts?: {
    scope: readonly string[];
    submitted(): Promise<readonly string[]>;
    retract(obsolete: readonly string[]): Promise<void>;
    cancel(): T;
  };
};

export type DestinationResult =
  | {status:"ready"; bindings:readonly PublicationBinding[]}
  | {status:"pending"}
  | {status:"failed"};

export class PublicationDemandChanged extends Error {}

export class DestinationPending extends Error {
  constructor() { super("Publication destination is still processing"); }
}

// Atomic views can attest to the whole projection. Independently submitted
// items must return the exact IDs; never let one item's receipt cover another.
type Observation = boolean | readonly string[] | "pending";

export function destinationResult(bindings:readonly PublicationBinding[], observed:Observation, independent = false):DestinationResult {
  if (observed === "pending") return {status:"pending"};
  const verified = Array.isArray(observed) ? exactCoverage(bindings.map(b=>b.itemId),observed)
    : !independent && observed === true;
  return verified ? {status:"ready",bindings} : {status:"failed"};
}

export type Publication<T> = {
  batch?: PublicationBatch;
  bindings(): readonly PublicationBinding[];
  assertActive?(): void;
  eligible?(): void;
  publisher?: Publisher<T>;
  scan?(): Promise<void>;
  verify(): Promise<Observation>;
  confirm?(): Promise<void>;
  // A durable wait must park while the operation still owns its subscription.
  subscribe?(): () => never;
  // A staged projection can be narrower than the reservation that settles
  // after promotion. Only changes to the projection invalidate this proof.
  staged?: { items: readonly string[]; label: string };
  demand?: { current(): readonly string[] };
  pending?():T;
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

function matches(expected: ReadonlyMap<string,string>, bindings: readonly PublicationBinding[]) {
  const current = snapshot(bindings);
  return current.size === expected.size && bindings.every(({itemId,identity}) => expected.get(itemId) === identity);
}

// The returned action belongs in the same write transaction as activation
// and, for dispatched work, acknowledgement of the operation.
export function prepareActivation<T>(input: Publication<T>): Promise<() => T> {
  return prepare(input);
}

// A local selection has already read the bindings together with the files
// it will verify. Never take a second snapshot for that proof.
async function prepare<T>(input: Publication<T>, initial?: readonly PublicationBinding[]): Promise<() => T> {
  const batch = input.batch && {...input.batch, scope:[...input.batch.scope]};
  const { demand } = input;
  const staged = input.staged && [...input.staged.items];
  const scope = staged ?? batch?.scope;
  const inventory = batch?.inventory, seal = inventory?.seal;
  function bindings(phase: string) {
    if (inventory) assertPublicationInventory(inventory,seal);
    const rows = input.bindings();
    if (staged && !exactCoverage(staged,rows.map(row => row.itemId)))
      throw new Error("Staged " + input.staged!.label + " changed during " + phase);
    return rows;
  }
  const changed = () => {
    input.assertActive?.();
    return demand && scope && !exactCoverage(scope, demand.current());
  };
  function retry(): never {
    input.assertActive?.();
    // Don't release a fence if another projection replaced ours.
    if (staged) bindings("verification");
    throw new PublicationDemandChanged();
  }
  if (demand && !scope) throw new Error("Missing publication scope");
  if (staged && input.publisher?.receipts) throw new Error("Receipt scope must come from the batch");
  // A withdrawal invalidates even a failed observation. Never consume the
  // last retry on stale demand, or promote it after the async handoff.
  try {
    const commit = await observe(input, batch, initial, () => {
      if (changed()) throw new Error("Publication demand changed coverage");
    }, bindings);
    return () => changed() ? retry() : commit();
  } catch (error) {
    if (demand && changed()) return retry;
    throw error;
  }
}

async function observe<T>(input: Publication<T>, batch: PublicationBatch | undefined,
  initial: readonly PublicationBinding[] | undefined, assertActive: () => void,
  bindings: (phase: string) => readonly PublicationBinding[]): Promise<() => T> {
  const {publisher} = input;
  const receipts = publisher?.receipts;
  assertActive();
  const scope = new Set(receipts?.scope);
  const submitted = async (source: NonNullable<typeof receipts>) => {
    const ids = await source.submitted();
    assertActive();
    if (!Array.isArray(ids) || ids.some(id => !scope.has(id)) || new Set(ids).size !== ids.length)
      throw new Error("Unexpected submitted item");
    return new Set<string>(ids);
  };
  // Retracting a staged item needs proof of scope and withdrawal, not a
  // healthy file. Never retract by path or outside this publisher's scope.
  let accepted = new Set<string>();
  if (receipts) {
    const wanted = new Set(batch?.scope);
    if (!batch || batch.partial || !scope.size || scope.size !== receipts.scope.length || wanted.size !== batch.scope.length ||
        batch.scope.some(id => !id || !scope.has(id)) || receipts.scope.some(id => !id))
      throw new Error("Invalid publication scope");
    accepted = await submitted(receipts);
    const obsolete = [...accepted].filter(id => !wanted.has(id));
    if (obsolete.length) {
      await receipts.retract(obsolete);
      assertActive();
      accepted = await submitted(receipts);
      if ([...accepted].some(id => !wanted.has(id))) throw new Error("Retraction not verified");
    }
    if (!wanted.size) return () => receipts.cancel();
  }

  const expected = snapshot(initial ?? bindings("reconciliation"));
  const wanted = [...expected.keys()];
  if (!wanted.length) throw new Error("Empty publication");
  if (batch) assertScope(batch, wanted);
  function unchanged(phase: string) {
    assertActive();
    return matches(expected, bindings(phase));
  }
  const missing = wanted.filter(id => !accepted.has(id));
  if (publisher && missing.length) {
    input.eligible?.();
    await publisher.submit(missing);
    if (!unchanged("reconciliation")) throw new Error("Publication changed during reconciliation");
  }
  const projection = [...expected].map(([itemId,identity])=>({itemId,identity}));
  if (receipts) input.eligible?.();
  const suspend = input.subscribe?.();
  let proof:DestinationResult;
  try {
    if (input.scan) {
      await input.scan();
      assertActive();
    }
    const observed = await input.verify();
    proof = destinationResult(projection, observed, !!receipts);
    if (proof.status === "ready" && input.confirm) {
      assertActive();
      await input.confirm();
    }
  } catch (error) {
    // A busy destination is not a bad release. Retry the same selection;
    // access denial, a missing file or a failed identity check is not pending.
    if (!(error instanceof Error) || !("code" in error) ||
        !["EBUSY","EAGAIN","ESTALE","ETIMEDOUT"].includes(String(error.code))) throw error;
    proof = {status:"pending"};
  }
  if (proof.status === "pending" && suspend) {
    if (!unchanged("verification")) throw new Error("Publication changed during verification");
    return suspend();
  }
  // A positive catalog read can outlive an accepted write. Require both
  // proofs, in this order, before letting the operation commit.
  const verified = proof.status==="ready" && matches(expected,proof.bindings) &&
    (!receipts || exactCoverage(wanted,[...await submitted(receipts)]));
  if (verified && batch?.inventory?.confirmFiles) {
    assertActive();
    await batch.inventory.confirmFiles();
  }
  return () => {
    if (!matches(expected, bindings("verification"))) {
      if (input.changed) return input.changed();
      throw new Error("Publication changed during verification");
    }
    if (proof.status==="pending") {
      if (input.pending) return input.pending();
      throw new DestinationPending();
    }
    if (!verified) return input.unverified();
    input.eligible?.();
    const result = input.promote([...wanted]);
    if (batch) settle(batch, wanted);
    return result;
  };
}

export async function activateVerified<T, Result = T>(input: Publication<T> & {
  transaction(commit: () => T): Result;
}): Promise<Result> {
  const commit = await prepareActivation(input);
  return input.transaction(commit);
}

// Local files are already in place. Verify exactly the selection that
// supplied the bindings, then re-read only to compare under the write lock.
export async function activateSelection<E,T>(input: {
  read(): { bindings: readonly PublicationBinding[]; evidence: E } | undefined;
  assertActive?(): void;
  verify(evidence:E): Promise<boolean>;
  transaction(commit: () => T): T;
  promote(evidence:E): T;
  changed(): NoInfer<T>;
  unverified(): NoInfer<T>;
}) {
  input.assertActive?.();
  const selected = input.read();
  if (!selected?.bindings.length) return null;
  const commit = await prepare<T>({
    assertActive: input.assertActive,
    bindings: () => input.read()?.bindings ?? [],
    verify: () => input.verify(selected.evidence),
    changed: input.changed,
    unverified: input.unverified,
    promote: () => input.promote(selected.evidence),
  }, selected.bindings);
  return { result:input.transaction(commit), evidence:selected.evidence };
}

type PublishedFile = { id: string | number; path: string; size: number };
type SelectedMember = PublicationBinding & { files: readonly PublishedFile[] };

// A file can serve several items. Pin its order in each item independently,
// but check a shared file only once and reject conflicting descriptions.
export function publicationFiles(members: readonly SelectedMember[]) {
  const files = new Map<PublishedFile["id"],PublishedFile>();
  const bindings = members.map(({itemId,identity,files:parts}) => {
    if (!identity || !parts.length) throw new Error("Missing selected publication files");
    for (const file of parts) {
      const prior = files.get(file.id);
      if (prior && (prior.path !== file.path || prior.size !== file.size))
        throw new Error("Conflicting selected publication files");
      files.set(file.id,file);
    }
    return {itemId, identity:JSON.stringify([identity,parts])};
  });
  return { bindings, files:[...files.values()] };
}

// An operation may restart after committing but before updating the local
// view. This path has no publisher, selection or acquisition capability.
// Pin the selection across the physical check just as for a fresh activation.
export async function recoverCommitted<T>(input: {
  read(): readonly SelectedMember[];
  assertActive(): void;
  verify(files: readonly PublishedFile[]): Promise<boolean>;
  transaction(commit: () => T): T;
  acknowledge(): T;
  reconcile(receipt: T): Promise<void>;
  changed: string;
  unavailable: string;
}) {
  const committed = await activateSelection({
    read() {
      const {bindings,files} = publicationFiles(input.read());
      return {bindings,evidence:files};
    },
    assertActive: input.assertActive,
    transaction: input.transaction,
    verify: input.verify,
    changed() { throw new Error(input.changed); },
    unverified() { throw new Error(input.unavailable); },
    promote: input.acknowledge,
  });
  if (!committed) return null;
  input.assertActive();
  await input.reconcile(committed.result);
  input.assertActive();
  return committed.evidence;
}
