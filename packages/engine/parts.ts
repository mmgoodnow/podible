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

export type RecoveryOwner = "parent" | "child" | "stop";

// A live member is a reservation for the whole choice only if every other
// position is accounted for. Retry cancelled writers together, or let the
// selection owner repair the missing handoff instead of joining a fragment.
export function rejoinChoice(slots:readonly {writer:number|null}[],
  status:(writer:number)=>"active"|"complete"|"withdrawn"|"unavailable") {
  const resume = new Set<number>();
  for (const {writer} of slots) {
    if (writer === null) return null;
    const state = status(writer);
    if (state === "unavailable") return null;
    if (state === "withdrawn") resume.add(writer);
  }
  return resume;
}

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
