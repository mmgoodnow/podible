import type { Recovery, ViewObservation } from "./values/engine";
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

// Preserve the staged order. A destination may receive only the bindings
// covered by this grant, even when it accepted a larger set before restart.
export function publicationSubset<T extends {itemId:string}>(rows:readonly T[], ids:readonly string[]) {
  const wanted = new Set(ids);
  const subset = rows.filter(row=>wanted.has(row.itemId));
  if (!exactCoverage(ids,subset.map(row=>row.itemId))) throw Error("Incomplete publication coverage");
  Object.freeze(subset);
  return subset;
}

// Losing one object can invalidate several selected items. Preserve all
// unaffected selections and reacquire only members still in demand.
export function publicationRepair(observation: ViewObservation) {
  const { target, revision, coverage, content, view } = observation;
  if (!observation.wanted) return "cancelled";
  if (observation.blocked) return "protected";
  if (observation.mount !== "verified") return "unavailable";
  if (content === "unknown" || view === "unknown") return "unverified";
  if (view === "conflict") return "conflict";
  if (content === "present" && view === "missing") return "repair";
  if (!coverage) return content === "present" ? "duplicate" : "unverified";
  const { missing, members } = coverage;
  if ((content === "missing") !== !!missing.length || new Set(missing).size !== missing.length ||
      new Set(members.map(m=>m.item)).size !== members.length ||
      members.some(m=>!!m.version !== !!m.files.length)) return "unverified";
  const affected = members.filter(m => m.files.some(id => missing.includes(id)));
  const needed = members.filter(m => m.wanted && m.eligible && (!m.version || affected.includes(m)));
  if (missing.some(id => !needed.some(m => m.files.includes(id)))) return "protected";
  if (!needed.length) return "duplicate";
  return { kind:"recover-items",target,revision,missing,items:needed.map(m => m.item),
    selections:affected.map(m=>({item:m.item,version:m.version!})) } satisfies Recovery;
}

// Publisher adapters share one immutable snapshot. A scan must not rewrite
// the paths or episode identities subsequently presented for verification.
function pinEvidence<T>(value:T):T {
  if (value && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const child of Object.values(value)) pinEvidence(child);
  }
  return value;
}

type Publisher<T,E> = {
  // An idempotent projection (for instance a directory of links) reconciles
  // all desired bindings. Independent writes need authoritative receipts.
  submit(missing: readonly string[], evidence:E): Promise<unknown>;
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

export function destinationBusy(error: unknown) {
  return error instanceof Error && "code" in error &&
    ["EBUSY","EAGAIN","ESTALE","ETIMEDOUT"].includes(String(error.code));
}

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

export class PromotionRejected extends Error {}

export type ProjectionStage = () => number | { selected: readonly string[] } | false;
export type PublicationGuard = {
  expectedRevision:number;
  validate():void;
  verifyRoster():Promise<boolean>;
  onPromote?():void;
};
export type ProjectionMembers = {
  label:string;
  incomplete:string;
  wanted?():number[]|undefined;
  guard?:PublicationGuard;
  revision():number;
  complete():number[];
  selected():number[];
  staged():number[];
  abort():void;
  rescan():Promise<void>;
  key(id:number):string;
};

// A destination with a revisioned projection reads and writes its fence
// synchronously. Already-staged receipt publishers use their durable batch.
export type ProjectionGrant<T,Result> = {
  members?:ProjectionMembers;
  pending(): "other" | number | undefined;
  stage(revision?:number, ids?:number[]):void;
  reserve(action:ProjectionStage):ReturnType<ProjectionStage>;
  revision(value:number):void;
  selected():Result;
  cancelled:T;
  blocked:Result;
  withdrawn():void;
  rollback():Promise<void>;
};

type Projection<E> = {bindings:readonly PublicationBinding[];value:E;seal?:string};
export type Publication<T,E=void> = {
  seal?:string;
  initial?: readonly PublicationBinding[];
  batch?: PublicationBatch;
  bindings(): readonly PublicationBinding[] | Projection<E>;
  assertActive?(): void;
  eligible?(evidence:E): void;
  publisher?: Publisher<T,E>;
  scan?(evidence:E): Promise<void>;
  verify(evidence:E, ids:readonly string[]): Promise<Observation>;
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
export async function prepareActivation<T,E=void>(input: Publication<T,E>): Promise<() => T> {
  const {initial} = input;
  if (initial && (input.publisher || input.staged || input.batch?.inventory)) throw Error("Only local files may supply initial evidence");
  const batch = input.batch && {...input.batch, scope:[...input.batch.scope]};
  const { demand } = input;
  const staged = input.staged && [...input.staged.items];
  const scope = staged ?? batch?.scope;
  const inventory = batch?.inventory, seal = inventory?.seal;
  const expectedSeal = input.seal;
  function read(phase: string) {
    if (inventory) assertPublicationInventory(inventory,seal);
    const raw = input.bindings();
    const projection = "bindings" in raw ? raw : {bindings:raw,value:undefined as E,seal:undefined};
    if (expectedSeal!==undefined) assertPublicationSeal(expectedSeal,projection.seal ?? "");
    let rows = projection.bindings;
    if (input.publisher?.receipts && scope && "bindings" in raw) {
      if (!exactCoverage(input.publisher.receipts.scope,rows.map(row=>row.itemId)))
        throw Error("Incomplete staged publication inventory");
      rows = publicationSubset(rows,scope);
    }
    if (staged && !exactCoverage(staged,rows.map(row => row.itemId)))
      throw new Error("Staged " + input.staged!.label + " changed during " + phase);
    return {bindings:rows,value:projection.value};
  }
  const changed = () => {
    input.assertActive?.();
    return demand && scope && !exactCoverage(scope, demand.current());
  };
  function retry(): never {
    input.assertActive?.();
    // Don't release a fence if another projection replaced ours.
    if (staged) read("verification");
    throw new PublicationDemandChanged();
  }
  if (demand && !scope) throw new Error("Missing publication scope");
  if (staged && input.publisher?.receipts) throw new Error("Receipt scope must come from the batch");
  // A withdrawal invalidates even a failed observation. Never consume the
  // last retry on stale demand, or promote it after the async handoff.
  try {
    const commit = await observe(input, batch, initial, () => {
      if (changed()) throw new Error("Publication demand changed coverage");
    }, read);
    return () => changed() ? retry() : commit();
  } catch (error) {
    if (demand && changed()) return retry;
    throw error;
  }
}

async function observe<T,E>(input: Publication<T,E>, batch: PublicationBatch | undefined,
  initial: readonly PublicationBinding[] | undefined, assertActive: () => void,
  read: (phase: string) => Projection<E>): Promise<() => T> {
  const bindings = (phase:string)=>read(phase).bindings;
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

  const selected = initial ? {bindings:initial,value:undefined as E} : read("reconciliation");
  const expected = snapshot(selected.bindings);
  const evidence = pinEvidence(selected.value);
  const wanted = [...expected.keys()];
  if (!wanted.length) throw new Error("Empty publication");
  if (batch) assertScope(batch, wanted);
  function unchanged(phase: string) {
    assertActive();
    return matches(expected, bindings(phase));
  }
  const missing = wanted.filter(id => !accepted.has(id));
  if (publisher && missing.length) {
    input.eligible?.(evidence);
    await publisher.submit(missing,evidence);
    if (!unchanged("reconciliation")) throw new Error("Publication changed during reconciliation");
  }
  const projection = [...expected].map(([itemId,identity])=>({itemId,identity}));
  if (receipts) input.eligible?.(evidence);
  const suspend = input.subscribe?.();
  let proof:DestinationResult;
  try {
    if (input.scan) {
      await input.scan(evidence);
      assertActive();
    }
    const observed = await input.verify(evidence,Object.freeze([...wanted]));
    proof = destinationResult(projection, observed, !!receipts);
    if (proof.status === "ready" && input.confirm) {
      assertActive();
      await input.confirm();
    }
  } catch (error) {
    // A busy destination is not a bad release. Retry the same selection;
    // access denial, a missing file or a failed identity check is not pending.
    if (!destinationBusy(error)) throw error;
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
    if (!verified || proof.status!=="ready") return input.unverified();
    input.eligible?.(evidence);
    const ids = proof.bindings.map(binding=>binding.itemId);
    const result = input.promote([...ids]);
    if (batch) settle(batch,ids);
    return result;
  };
}

export async function activateVerified<T, Result = T, E=void>(input: Publication<T,E> & {
  grant?:ProjectionGrant<T,Result>;
  transaction(commit: () => T): Result;
  handoff?(result:NoInfer<Result>):Promise<void>;
}): Promise<Result> {
  const { grant, batch, assertActive:active } = input;
  const { members } = grant ?? {};
  const { guard, wanted } = members ?? {};
  let original:number[] | undefined;
  let fenced = false;
  async function handoff(result:Result) {
    if (input.handoff) {
      active?.();
      await input.handoff(result);
      active?.();
    }
    return result;
  }
  try {
    if (grant) {
      fenced = true;
      let completed!:Result;
      const revision = grant.reserve(() => {
        active?.();
        const prior = grant.pending();
        if (members && (guard || wanted)) {
          if (batch && prior === "other") return false;
          const selected = members.selected();
          if (selected.length && (guard ? members.revision()===guard.expectedRevision+1 &&
              members.complete().every(id=>selected.includes(id)) : prior===undefined)) {
            const result = {selected:selected.map(members.key)};
            if (batch) reconcileBatch(batch,result);
            completed = grant.selected();
            return result;
          }
          if (typeof prior==="number") original = members.staged();
          guard?.validate();
          const ids = guard ? undefined : wanted?.();
          if (ids && !ids.length) throw new PublicationDemandChanged();
          if (ids && original && !exactCoverage(original,ids)) {
            if (selected.length) throw new Error("Cannot restage a selected version");
            members.abort();
          }
          grant.stage(guard?.expectedRevision,ids);
        } else grant.stage();
        if (members) {
          original = members.staged();
          if (guard && !exactCoverage(original,members.complete()))
            throw new PromotionRejected(members.incomplete);
        }
        const revision = grant.pending();
        if (typeof revision!=="number") throw new Error("Missing staged publication");
        return revision;
      });
      fenced = false;
      if (revision===false) return grant.blocked;
      if (typeof revision!=="number") return handoff(completed);
      grant.revision(guard?.expectedRevision ?? revision);
    }
    const staged = original && members && original.map(members.key);
    const commit = await prepareActivation(staged && members ? {
      ...input, staged:{items:staged,label:members.label},
      demand:wanted && !guard ? {current:()=>wanted()?.map(members.key) ?? staged} : undefined,
      confirm:input.confirm && (async()=>{
        fenced = true;
        await input.confirm!();
        fenced = false;
      }),
    } : input);
    fenced = true;
    const result = input.transaction(commit);
    return handoff(result);
  } catch (error) {
    if (grant && members && (guard || wanted) && fenced) {
      grant.reserve(()=>{
        active?.();
        if (original && typeof grant.pending()==="number" && !members.selected().length &&
            exactCoverage(original,members.staged())) members.abort();
        return false;
      });
      await grant.rollback();
      await members.rescan();
    }
    if (grant && batch && wanted && error instanceof PublicationDemandChanged) {
      const settled = input.transaction(()=>{
        active?.();
        if (wanted()?.length!==0) throw error;
        reconcileBatch(batch,{withdrawn:true});
        return grant.cancelled;
      });
      grant.withdrawn();
      return settled;
    }
    throw error;
  }
}

// Local files are already in place. Verify exactly the selection that
// supplied the bindings, then re-read only to compare under the write lock.
type SelectionStatus = "active"|"retained";
export async function activateSelection<E,P,V,D>(input: {
  read(): { bindings: readonly PublicationBinding[]; publisher:P|null; evidence:E; destination?:D } | undefined;
  ledger:{
    stageSelection(version:V,publisher:P,items:readonly string[]):void;
    settleSelection(version:V,verified:readonly string[],incumbent:number|null,
      quality:"initial"|"replacement"|"denied",destination?:D):boolean;
  };
  version:V; incumbent:number|null; initial:boolean;
  assertActive?(): void;
  verify(evidence:E): Promise<string|null>;
  transaction(commit: () => SelectionStatus): SelectionStatus;
  rejection?(evidence:E):string|null;
  record(status:SelectionStatus,reason:string|null,evidence:E):void;
  changed:string;
}) {
  input.assertActive?.();
  const selected = input.read();
  if (!selected?.bindings.length) return;
  const {publisher,evidence,bindings,destination} = selected;
  if (publisher) input.ledger.stageSelection(input.version,publisher,bindings.map(b=>b.itemId));
  let failure:string|null = null;
  function settle(verified:readonly string[], reason:string|null):SelectionStatus {
    const quality = reason || !publisher ? "denied" : input.initial ? "initial" : "replacement";
    const accepted = input.ledger.settleSelection(input.version,verified,input.incumbent,quality,destination);
    const status = accepted ? "active" : "retained";
    input.record(status,accepted ? null : reason ?? input.changed,evidence);
    return status;
  }
  return activateVerified<SelectionStatus>({
    transaction:input.transaction, initial:bindings, assertActive:input.assertActive,
    bindings: () => input.read()?.bindings ?? [],
    verify:async () => (failure = await input.verify(evidence)) === null,
    changed:()=>settle([],input.changed),
    unverified:()=>settle([],failure ?? input.changed),
    promote:verified=>settle(verified,input.rejection?.(evidence) ?? null),
  });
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
  input.assertActive();
  const {bindings,files} = publicationFiles(input.read());
  if (!bindings.length) return null;
  await activateVerified({
    initial:bindings, bindings:()=>publicationFiles(input.read()).bindings,
    assertActive: input.assertActive, transaction: input.transaction,
    verify: () => input.verify(files),
    changed() { throw new Error(input.changed); },
    unverified() { throw new Error(input.unavailable); },
    promote: input.acknowledge, handoff:input.reconcile,
  });
  return files;
}
