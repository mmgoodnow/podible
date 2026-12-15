type RegistrationIdentity = {clientId:string; nativeId:string};

// Called inside the binding transaction under the registration lock. Loss of
// demand or of eligibility may prevent a handoff, never erase a client effect.
export function settleObservedAdd<T>(intent:RegistrationIdentity, observed:RegistrationIdentity | null,
  bind:(ref:RegistrationIdentity) => T,
  acknowledge:(result:{kind:"bound"; ref:RegistrationIdentity; binding:T} | {kind:"absent"}) => void) {
  if (observed === null) {
    acknowledge({kind:"absent"});
    return "absent" as const;
  }
  if (!observed || !intent.clientId || !intent.nativeId || intent.clientId !== observed.clientId ||
      intent.nativeId !== observed.nativeId) throw new Error("Registration changed during settlement");
  const binding = bind(observed);
  if (binding instanceof Promise) throw new Error("Registration binding must be synchronous");
  acknowledge({kind:"bound",ref:observed,binding});
  return "bound" as const;
}

// One position covers the whole choice. Submit in order, never
// past an unresolved call. The first part on resume may already exist at
// the client: submit must reconcile it before making another external call.
export async function submitParts<P, R>(group: {
  parts: readonly P[];
  start?: number;
  before?(part: P, index: number): void;
  submit(part: P, index: number): Promise<R>;
  rejected(result: R): boolean;
}): Promise<R[]> {
  const {parts, start = 0} = group;
  if (!Number.isSafeInteger(start) || start < 0 || start >= parts.length)
    throw new Error("Invalid registration position");
  const results: R[] = [];
  for (let i = start; i < parts.length; i++) {
    group.before?.(parts[i]!,i);
    const result = await group.submit(parts[i]!,i);
    results.push(result);
    if (group.rejected(result)) break;
  }
  return results;
}

// Move the subscription to the first incomplete member, then take another
// snapshot to close the read/subscribe race. Never stitch together results
// from different instants or spin if completion keeps changing.
export async function observeParts<P, R extends {complete:boolean}>(group: {
  parts: readonly P[];
  subscribed: number;
  snapshot(subscribe: number): Promise<readonly (R | null)[]>;
  validate(part:P, row:R): void;
}): Promise<{rows:R[]} | {missing:P} | "waiting"> {
  let subscribed = group.subscribed;
  for (let read = 0; read < 2; read++) {
    if (!Number.isSafeInteger(subscribed) || subscribed < 0 || subscribed >= group.parts.length)
      throw new Error("Invalid transfer subscription");
    const snapshot = await group.snapshot(subscribed);
    if (snapshot.length !== group.parts.length) throw new Error("Incomplete registration snapshot");
    const rows: R[] = [];
    let missing = -1;
    for (const [index,row] of snapshot.entries()) {
      if (row === null) {
        missing = index;
        continue;
      }
      group.validate(group.parts[index]!,row);
      rows.push(row);
    }
    if (missing !== -1) return {missing:group.parts[missing]!};
    const pending = rows.findIndex(row => !row.complete);
    if (pending === -1) return {rows};
    if (pending === subscribed) return "waiting";
    subscribed = pending;
  }
  return "waiting";
}

export type PartOutput = {
  writer:number|null; release:string; transfer?:string; files:readonly string[];
};
type Reservation = {
  owner:number|null;
  slots:readonly {
    writer:number|null; offer:string; release:string|null; transfer:string|null;
    role:"inline"|"delegate"|"replaced"|null;
  }[];
};
type Origin = {file:string; release:string|null; transfer:string|null};

export function ownsPart(choice:Reservation, role:"inline"|"delegate", position:number,
  part:{writer:number|null; release:string; offer?:string; transfer?:string}) {
  const slot = choice.slots[position];
  return !!slot && slot.role === role && !!slot.transfer && part.writer !== null && slot.writer === part.writer &&
    slot.release === part.release && (part.offer === undefined || slot.offer === part.offer) &&
    (role === "inline" ? slot.writer === choice.owner && slot.offer === part.release && slot.transfer === part.transfer
      : slot.writer !== choice.owner);
}

// The reservation says who should supply each part. The output says who
// actually did, and the file inventory must independently agree with both.
export function completeParts(choice:Reservation, role:"inline"|"delegate", outputs:readonly PartOutput[],
  origins:readonly Origin[]) {
  if (outputs.length < 2 || choice.slots.length !== outputs.length) return false;
  const expected = new Map<string,Reservation["slots"][number]>();
  for (const [i,output] of outputs.entries()) {
    const slot = choice.slots[i]!;
    if (!output.files.length || !ownsPart(choice,role,i,output)) return false;
    for (const file of output.files) {
      if (expected.has(file)) return false;
      expected.set(file,slot);
    }
  }
  // Several items can reference the same file, but only one part supplied it.
  const seen = new Set<string>();
  for (const {file,release,transfer} of origins) {
    const slot = expected.get(file);
    if (!slot || slot.release !== release || slot.transfer !== transfer) return false;
    seen.add(file);
  }
  return seen.size === expected.size;
}

export type RecoveryOwner = "parent" | "child" | "stop";

// Inline transfers already have a single writer: the operation lease. If
// parts are delegated to separate jobs, serialize their recovery with the
// parent in the same transaction as the rejection and any new work.
export function recoveryReservation(read: () => RecoveryOwner | undefined, save: (owner: RecoveryOwner) => void) {
  return {
    get delegated() {
      const owner = read();
      return owner === "child" || owner === "stop";
    },
    get decided() { return read() !== undefined; },
    claim(actor: "parent" | "child", action: "next" | "stop") {
      const prior = read();
      // A replay of the parent can continue its recorded ranking. A child
      // still records its own failure, but cannot start a second recovery.
      if (prior) return prior === "parent" && actor === "parent" ? action : "stop";
      save(action === "next" ? actor : "stop");
      return action;
    },
  };
}
