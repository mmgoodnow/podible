type Reservation = {
  owner:number|null;
  version?:string|null;
  slots:readonly {
    writer:number|null; offer:string; release:string|null; transfer:string|null;
  }[];
};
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

function recoverPrefix<R>(choice:Reservation,writer:number,offers:readonly string[],confirmed:number|undefined,
  restore:(index:number,release:string,transfer:string)=>R, receipt:(result:R,index:number)=>PartIdentity) {
  if (writer !== choice.owner || offers.length < 2 || offers.length !== choice.slots.length ||
      choice.slots.some((slot,i) => slot.offer !== offers[i])) return;
  const count = assignedParts(choice);
  if (count === undefined || (confirmed !== undefined && confirmed !== count)) return;
  const prefix:R[] = [];
  for (let i=0;i<count;i++) {
    const slot = choice.slots[i]!;
    const result = restore(i,slot.release!,slot.transfer!);
    if (!matchesPart(choice,i,receipt(result,i))) return;
    prefix.push(result);
  }
  return prefix;
}

// The reservation, not the last attempted add, determines what to skip.
// A journal cursor is an independent constraint, never a source of receipts.
export function orderedRegistration<R>(input:{
  read:RegistrationReader["read"]; writer:number; offers:readonly string[]; confirmed?:number;
  restore(index:number,release:string,transfer:string):R;
  receipt(result:R,index:number):PartReceipt;
}) {
  const {writer,offers,confirmed,restore,receipt} = input;
  const choice = input.read();
  const prefix = choice && recoverPrefix(choice,writer,offers,confirmed,restore,receipt);
  if (!prefix) throw Error("Mismatched selection checkpoint");
  const read = () => {
    const current = input.read();
    if (!current || current.owner !== writer || current.version !== choice.version ||
        current.slots.some((slot,i) => slot.offer !== offers[i])) throw Error("Ordered choice changed");
    return current;
  };
  return {prefix,reservation:{read,receipt:(_:unknown,result:R,index:number) => receipt(result,index)}};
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
type PartReceipt = {writer:number|null;release:string;transfer:string};
type PartIdentity = {writer:number|null;release:string;offer?:string;transfer?:string};

function matchesPart(choice:Reservation, position:number, part:PartIdentity) {
  const slot = choice.slots[position];
  return !!slot && !!slot.transfer && part.writer !== null && slot.writer === part.writer &&
    slot.release === part.release && (part.offer === undefined || slot.offer === part.offer) &&
    slot.transfer === part.transfer;
}
