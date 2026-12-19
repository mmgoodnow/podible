import { resumeAction, type Writer } from "./demand";

type RegistrationIdentity = {clientId:string; nativeId:string};

// A row can precede the first add. A selection can precede even the
// descriptor. Neither is a client receipt or permission to replace a writer.
export function registrationCustody(facts:{
  recorded:boolean; held:boolean; pin:"selection"|"dispatch"|undefined;
  reservation?:{prior:boolean; shared:boolean; consumers:number; sameOwner:boolean};
}) {
  const {recorded,held,pin,reservation} = facts;
  if (reservation && !recorded) throw Error("Missing reserved transfer");
  const shared = reservation?.shared ?? recorded;
  const handoff = reservation && !reservation.sameOwner;
  const unbound = reservation?.prior && !reservation.consumers && !handoff;
  return {
    shared, mustExist:shared || !!handoff,
    inspect:!!(held || pin || reservation?.prior || shared || handoff),
    protectBeforeRead:!!unbound && !held,
    pinOnDispatch:!unbound,
    pinOnAdoption:!!reservation && !shared && !unbound,
    requireHold:held || pin === "dispatch" || !!unbound,
    createDirectory:!recorded && pin !== "dispatch",
  };
}

function sameRegistration(expected:RegistrationIdentity, observed:RegistrationIdentity) {
  return !!expected.clientId && !!expected.nativeId && observed.clientId === expected.clientId &&
    observed.nativeId === expected.nativeId;
}

type Metadata = {infoHash:string};
type Target = {clientId:string; rootToken:string; rootPath:string};
type PartPin<C extends Metadata> = {part:number; key:string; cache:C};
type Intent<C extends Metadata> = PartPin<C> & Target & {baseline:string};
type Bound<C extends Metadata,R> = PartPin<C> & {releaseId:R};

// Registration can precede writer assignment, and joined writers may need
// no client call at all. Unlike reservation slots, these receipts are sparse.
export function partRegistration<C extends Metadata,R extends string | number>(
  adding:Intent<C> | undefined, submitted?:Bound<C,R>[]) {
  const receipt = (part:number) => submitted?.find(entry => entry.part === part);
  return {
    restore(part:number, key:string) {
      const pin = receipt(part) ?? (adding && part >= adding.part ? adding : undefined);
      if (pin && (pin.part !== part || pin.key !== key)) throw new Error("Registration changed parts");
      return pin;
    },
    intent(part:number, key:string, nativeId:string, target:Target & {baseline:string}) {
      if (!adding) return {part,key,...target};
      const expected = {clientId:adding.clientId,nativeId:adding.cache.infoHash};
      if (adding.part !== part || adding.key !== key || !sameRegistration(expected,{clientId:target.clientId,nativeId}) ||
          adding.rootToken !== target.rootToken || adding.rootPath !== target.rootPath)
        throw new Error("Registration moved before binding");
    },
    // Absence permits retry. A real but no longer admissible binding must
    // stay in inventory without becoming authority to continue this choice.
    settle(part:number, releaseId:R|null, admission?:{baseline:string; eligible:boolean}) {
      if (!adding || adding.part !== part) return;
      const {key,cache} = adding;
      if (releaseId === null) return {submitted, stopped:false};
      if (admission && (!admission.eligible || admission.baseline !== adding.baseline))
        return {submitted, stopped:true};
      const prior = receipt(part);
      if (prior && (prior.releaseId !== releaseId || prior.key !== key || prior.cache.infoHash !== cache.infoHash))
        throw new Error("Submitted part changed ownership");
      return {submitted:prior ? submitted : [...submitted ?? [],{part,key,cache,releaseId}], stopped:false};
    },
  };
}

// Run under the registration lock. A fresh intent may submit immediately;
// an interrupted one requires explicit absence, never a timeout or missing reply.
// Keep admission and dispatch synchronous with each other after the last read.
export async function ensureRegistration(input: {
  identity: RegistrationIdentity;
  assertActive(): void;
  prior: "fresh" | RegistrationIdentity | null;
  add(): Promise<RegistrationIdentity>;
}) {
  const {clientId,nativeId} = input.identity;
  input.assertActive();
  if (!clientId || !nativeId || input.prior === undefined) throw new Error("Unconfirmed registration identity");
  const existing = input.prior !== "fresh" && input.prior !== null;
  const ref = existing ? input.prior : await input.add();
  input.assertActive();
  if (!ref || ref === "fresh" || !sameRegistration({clientId,nativeId},ref))
    throw new Error("Torrent client returned another torrent identity");
  return {ref,existing};
}

// Called inside the binding transaction under the registration lock. Loss of
// demand or of eligibility may prevent a handoff, never erase a client effect.
export function settleObservedAdd<T>(intent:RegistrationIdentity, observed:RegistrationIdentity | null,
  bind:(ref:RegistrationIdentity) => T,
  acknowledge:(result:{kind:"bound"; ref:RegistrationIdentity; binding:T} | {kind:"absent"}) => void) {
  if (observed === null) {
    acknowledge({kind:"absent"});
    return "absent" as const;
  }
  if (!observed || !sameRegistration(intent,observed)) throw new Error("Registration changed during settlement");
  const binding = bind(observed);
  if (binding instanceof Promise) throw new Error("Registration binding must be synchronous");
  acknowledge({kind:"bound",ref:observed,binding});
  return "bound" as const;
}

// One position covers the whole choice. Submit in order, never
// past an unresolved call. The first part on resume may already exist at
// the client: submit must reconcile it before making another external call.
export type PartGroup<P,R> = {
  parts: readonly P[];
  prefix?: readonly NoInfer<R>[];
  before?(part: P, index: number): void;
  reservation?: RegistrationReader & {
    receipt(part:P, result:NoInfer<R>, index:number): PartReceipt;
  };
  rejected(result: R): boolean;
};

export async function submitParts<P, R>(group: PartGroup<P,R> & {
  submit(part: P, index: number, assertCurrent:()=>void): Promise<R>;
}): Promise<{results:R[]; assertAssigned():void}> {
  const {parts,prefix=[],reservation} = group;
  if (!parts.length || prefix.length > parts.length || (prefix.length && !reservation))
    throw new Error("Invalid registration position");
  const results: R[] = prefix.slice();
  let assertAssigned = () => {};
  if (prefix.length && reservation) {
    group.before?.(parts[prefix.length-1]!,prefix.length-1);
    const expected = reservation.read();
    if (!expected || expected.slots.length !== parts.length || assignedParts(expected) !== prefix.length ||
        !prefix.every((result,i) => {
          const receipt = reservation.receipt(parts[i]!,result,i);
          return !group.rejected(result) && matchesPart(expected,i,{...receipt,writer:receipt.writer ?? expected.owner});
        })) throw Error("Ordered choice changed");
    assertAssigned = reservationGuard(reservation,expected);
  }
  for (let i = prefix.length; i < parts.length; i++) {
    group.before?.(parts[i]!,i);
    assertAssigned();
    const part = parts[i]!;
    const guard = reservation && registrationGuard(reservation,parts.length,i);
    const result = await group.submit(part,i,guard?.assertCurrent ?? (() => {}));
    results.push(result);
    if (group.rejected(result))
      return {results,assertAssigned() { throw new Error("Cannot acknowledge a rejected choice"); }};
    if (guard && group.reservation) assertAssigned = guard.confirm(group.reservation.receipt(part,result,i));
  }
  // Check once more under the transaction releasing the coordinator.
  return {results,assertAssigned};
}

// A group read is all-or-nothing. Independent outputs can proceed on
// their own evidence only after every returned identity has been checked.
export async function readPartSnapshot<P,R>(parts:readonly P[], read:()=>Promise<readonly (R|null)[]>,
  validate:(part:P,row:R)=>void) {
  const snapshot = await read();
  if (!parts.length || snapshot.length !== parts.length) throw new Error("Incomplete registration snapshot");
  for (const [i,row] of snapshot.entries()) {
    if (row === undefined) throw new Error("Incomplete registration snapshot");
    if (row !== null) validate(parts[i]!,row);
  }
  return snapshot;
}

export type PartOutput = {
  writer:number; release:string; transfer?:string; nativeId:string; files:readonly string[];
};
type PartReceipt = {writer:number|null;release:string;transfer:string};
type Reservation = {
  owner:number|null;
  version?:string|null;
  slots:readonly {
    writer:number|null; offer:string; release:string|null; transfer:string|null;
  }[];
};
type Origin = {file:string; release:string|null; transfer:string|null; nativeId:string|null; clientId:string|null};
type RegistrationReader = {read():Reservation|null};

// Assigned parts form a contiguous prefix. A gap isn't permission to fill
// it: a later binding means this is not the reservation we started with.
function assignedParts(choice:Reservation) {
  const transfers = new Set<string>();
  if (!choice.owner) return;
  for (const [index,slot] of choice.slots.entries()) {
    if (!slot.offer) return;
    if (slot.writer === null) {
      if (slot.release !== null || slot.transfer !== null) return;
      continue;
    }
    if (index !== transfers.size || slot.writer !== choice.owner || !slot.release ||
        !slot.transfer || transfers.has(slot.transfer)) return;
    transfers.add(slot.transfer);
  }
  return transfers.size;
}

// Plan exactly one writer assignment. This also describes the only change
// a caller may accept across dispatch.
export function assignPart(choice:Reservation, position:number,
  binding:{writer:number;offer:string;release:string;transfer:string}) {
  const prior = choice.slots[position];
  if (!prior || prior.offer !== binding.offer || binding.writer !== choice.owner || !binding.release || !binding.transfer) return;
  const count = assignedParts(choice);
  if (count === undefined || position > count) return;
  if (position < count) {
    if (!matchesPart(choice,position,binding)) return;
    return {action:"keep",choice} as const;
  }
  const slots = choice.slots.slice();
  const {writer,offer,release,transfer} = binding;
  slots[position] = {writer,offer,release,transfer};
  const next = {...choice,slots};
  if (assignedParts(next) === undefined) return;
  return {action:"assign",choice:next} as const;
}

function reservationGuard({read}:RegistrationReader, plan:Reservation) {
  return () => {
    const current = read();
    if (!current || current.owner !== plan.owner || current.version !== plan.version || current.slots.length !== plan.slots.length ||
        current.slots.some(({offer,writer,release,transfer},i) => {
          const prior = plan.slots[i]!;
          return prior.offer !== offer || prior.writer !== writer || prior.release !== release || prior.transfer !== transfer;
        })) throw Error("Ordered choice changed");
  };
}

// Waiting for a lock, metadata or a client response can let another writer
// take over. Do not spend the original worker's authority on the new group.
function registrationGuard({read}: RegistrationReader, size:number, index:number) {
  const expected = read();
  const assigned = expected && assignedParts(expected);
  if (!expected || expected.slots.length !== size || assigned == null ||
      (assigned !== index && assigned !== index + 1)) throw new Error("Ordered choice changed");
  return {
    assertCurrent: reservationGuard({read},expected),
    confirm(receipt:PartReceipt) {
      // Only this part can gain a writer. A join with no new job must
      // still be backed by the exact producer we saw before dispatch.
      const prior = expected.slots[index]!;
      const writer = receipt.writer ?? prior.writer;
      const plan = writer && assignPart(expected,index,{...receipt,writer,offer:prior.offer});
      if (!plan) throw new Error("Ordered choice changed");
      const verify = reservationGuard({read},plan.choice);
      verify();
      return verify;
    },
  };
}

type PartIdentity = {writer:number|null;release:string;offer?:string;transfer?:string};

export function ownsPart(choice:Reservation, position:number, part:PartIdentity) {
  return assignedParts(choice) !== undefined && matchesPart(choice,position,part);
}

function matchesPart(choice:Reservation, position:number, part:PartIdentity) {
  const slot = choice.slots[position];
  return !!slot && !!slot.transfer && part.writer !== null && slot.writer === part.writer &&
    slot.release === part.release && (part.offer === undefined || slot.offer === part.offer) &&
    slot.transfer === part.transfer;
}

export type PartEvidence = {
  offer:string;
  source?:{writer:Writer; release:string; transfer?:string};
};

// Only the selection owner may continue its recorded prefix.
export function resumeParts(choice:Reservation, evidence:readonly PartEvidence[],
  authority:{writer:number; through:number}) {
  if (evidence.length < 2 || evidence.length !== choice.slots.length || authority.writer !== choice.owner) return;
  const assigned = assignedParts(choice);
  if (assigned === undefined || authority.through !== assigned - 1) return;
  const writers:Writer[] = [];
  for (const [index,{offer,source}] of evidence.entries()) {
    const slot = choice.slots[index]!;
    if (offer !== slot.offer || !!source !== (index < assigned)) return;
    if (!source) continue;
    const {writer,release,transfer} = source;
    if (!matchesPart(choice,index,{writer:writer.id,offer,release,transfer}) || resumeAction(writer) === "unavailable") return;
    writers.push(writer);
  }
  return {writers,assigned};
}

// A single output is assigned by the job's acquisition. Multiple parts
// also need the original order. Both must agree with the inventory.
export function completeParts(choice:Reservation | PartReceipt, outputs:readonly PartOutput[],
  origins:readonly Origin[]) {
  if ("slots" in choice) {
    if (outputs.length < 2 || choice.slots.length !== outputs.length || assignedParts(choice) !== outputs.length) return false;
    if (!outputs.every((output,i) => matchesPart(choice,i,output))) return false;
  } else {
    const output = outputs[0];
    if (!choice.writer || !choice.release || !choice.transfer || outputs.length !== 1 ||
        output?.writer !== choice.writer || output.release !== choice.release ||
        (output.transfer !== undefined && output.transfer !== choice.transfer)) return false;
  }
  const expected = new Map<string,{release:string;transfer:string|null;nativeId:string}>();
  for (const [i,output] of outputs.entries()) {
    const slot = "slots" in choice ? choice.slots[i]! : choice;
    if (!output.nativeId || !output.files.length) return false;
    for (const file of output.files) {
      if (expected.has(file)) return false;
      expected.set(file,{release:output.release,transfer:slot.transfer,nativeId:output.nativeId});
    }
  }
  // Several items can reference the same file, but only one part supplied it.
  const seen = new Set<string>();
  for (const {file,release,transfer,nativeId,clientId} of origins) {
    const slot = expected.get(file);
    if (!clientId?.trim() || !slot || slot.release !== release || slot.transfer !== transfer ||
        slot.nativeId !== nativeId) return false;
    seen.add(file);
  }
  return seen.size === expected.size;
}
