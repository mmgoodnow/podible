// Seed obligations belong to the transfer, not to each item it supplied.
export const MINIMUM_SEED_SECONDS = 30 * 24 * 60 * 60;

export function seedObligation(seconds: number | null, highWater = 0) {
  if (seconds === null || !Number.isSafeInteger(seconds) || seconds < 0 ||
      !Number.isSafeInteger(highWater) || highWater < 0 || seconds < highWater) return "unknown";
  return seconds < MINIMUM_SEED_SECONDS ? "protected" : "minimum-met";
}

// A hash identifies content, not an instance of a client's registration.
// Adapters supply opaque digests, never daemon sessions or tracker URLs.
export type RemovalProof = {
  registration: string;
  trackers: string;
  // Ordered by tracker identity, never by the client's presentation order.
  announcedAt: number[];
  seedSeconds: number;
};
export type RemovalObligation = "minimum" | "confirmed-unregistered-orphan";

type Review = {
  clientId:string;
  nativeId:string;
  run():Promise<Pick<RetirementResult<unknown>,"status"|"interruption">>;
  deferred?():void;
};

type Candidate = Review & {due?:number;busy():boolean};

// A demand can cover several registrations. Withdrawal needs proof for all
// members; after withdrawal advance at most one unsettled record per turn.
export type RetirementGroup = {
  createdAt: string;
  withdrawn: boolean;
  inventory(): {
    members: readonly (Candidate & {
      retired(): boolean;
      observe(): Promise<RemovalProof | null>;
      seedFloor(): number;
    })[];
    transaction(effect: () => void): void;
    withdraw(): void;
    finish(): void;
  } | null;
  deferred(): void;
};

type Entry = Candidate | RetirementGroup;

// The same registration can surface through several inventories. Reconcile
// a prior dispatch before discovery; never spend a second send in this pass.
export async function beginRetirementPass(pending:readonly Review[], now:()=>number = Date.now,
  inventories: readonly (() => Iterable<Entry> | AsyncIterable<Entry>)[] = [],
  admission?: { limit: number; available(): boolean }) {
  const seen = new Set<string>();
  let next = Infinity, admitted = 0;
  async function review(row:Review & {due?:number;busy?():boolean},pending:boolean) {
    if (!row.clientId || !row.nativeId) throw new Error("Missing retirement identity");
    const key = JSON.stringify([row.clientId,row.nativeId]);
    if (seen.has(key)) return;
    seen.add(key);
    if (!pending && row.due !== undefined) {
      if (!Number.isFinite(row.due)) throw new Error("Invalid retirement deadline");
      if (row.due > now()) {
        next = Math.min(next,row.due);
        return;
      }
    }
    try {
      if (pending || (!row.busy?.() && (!admission || (admitted < admission.limit && admission.available())))) {
        if (!pending) admitted++;
        const result = await row.run();
        if (result.interruption) throw result.interruption.error;
        if (result.status === "retired" || result.status === "aborted") return;
      }
    } catch (error) {
      if (!row.deferred) throw error;
      row.deferred();
    }
    next = Math.min(next,now()+3_600_000);
  }
  async function group(row: RetirementGroup) {
    const due = Date.parse(row.createdAt) + MINIMUM_SEED_SECONDS * 1000;
    if (!Number.isFinite(due)) throw Error("Invalid retirement age");
    if (now() < due) {
      next = Math.min(next,due);
      return;
    }
    const inventory = row.inventory();
    if (!inventory) return;
    const {members, transaction, finish, withdraw} = inventory;
    if (row.withdrawn) {
      const member = members.find(m => !m.retired());
      if (member) await review(member,false);
      else transaction(finish);
      return;
    }
    const proofs: RemovalProof[] = [];
    for (const member of members) {
      if (member.busy()) return;
      const proof = await member.observe();
      if (!permitsRemoval(proof,null,member.seedFloor(),"minimum")) return;
      proofs.push(proof);
    }
    transaction(() => {
      if (members.every((member,index) => !member.busy() &&
          permitsRemoval(proofs[index]!,null,member.seedFloor(),"minimum"))) withdraw();
    });
  }
  for (const row of pending) await review(row,true);
  // Read lazily: a preceding removal may change custody or exhaust reservations.
  for (const inventory of inventories)
    for await (const candidate of inventory()) {
      if ("inventory" in candidate) {
        try { await group(candidate); }
        catch { candidate.deferred(); }
      } else await review(candidate,false);
    }
  return {
    consider:(row:Candidate) => review(row,false),
    get deadline() { return Number.isFinite(next) ? next : null; },
  };
}

export function permitsRemoval(
  current: RemovalProof | null,
  previous: RemovalProof | null,
  floor: number,
  obligation: RemovalObligation,
): current is RemovalProof {
  if (!current || !/^[a-f0-9]{64}$/.test(current.registration) || !/^[a-f0-9]{64}$/.test(current.trackers))
    return false;
  if (!Array.isArray(current.announcedAt) || !current.announcedAt.some(t => t > 0) ||
      current.announcedAt.some(t => !Number.isSafeInteger(t) || t < 0)) return false;
  if (previous && (!Number.isSafeInteger(previous.seedSeconds) ||
      current.registration !== previous.registration || current.trackers !== previous.trackers ||
      !Array.isArray(previous.announcedAt) || current.announcedAt.length !== previous.announcedAt.length ||
      previous.announcedAt.some((t,i) => !Number.isSafeInteger(t) || t < 0 || t > current.announcedAt[i]!) ||
      seedObligation(current.seedSeconds,previous.seedSeconds) === "unknown")) return false;
  const status = seedObligation(current.seedSeconds,floor);
  return status === "minimum-met" || (status === "protected" && obligation === "confirmed-unregistered-orphan");
}

export type RetirementPhase = "planned" | "dispatching" | "uncertain" | "retired" | "aborted";
export type RetirementReceipt = {phase:RetirementPhase; removalProof?:RemovalProof|null};
type Interruption = {status:"interrupted";authorized:boolean;error:unknown};
type RetirementResult<T> = {
  status:"blocked"|"pending"|"retired"|"aborted";
  intent:T|null;
  blockers:string[];
  interruption?:Interruption;
};
export type RetirementEvidence<T extends RetirementReceipt> =
  | {kind:"absent"}
  | {kind:"blocked"; blocker:string}
  | {kind:"abort"; reason:string}
  | {
      kind:"present";
      observed:RemovalProof|null;
      obligation:RemovalObligation;
      seedFloor():number;
      verifyFiles?():Promise<boolean | void>;
      plan(proof:RemovalProof):T|null;
      eligible?(intent:T):boolean;
      verify?(intent:T):Promise<boolean>;
      remove(intent:T, authorize:(fresh:RemovalProof|null)=>boolean):Promise<void>;
      confirmAbsent(intent:T):Promise<boolean>;
      notSent?(error:unknown):boolean;
    };

// Only the saved send boundary can explain absence. A failed verification
// on replay cannot prove that the original command was never sent.
export async function executeRetirement<T extends RetirementReceipt>(input:{
  prior:T|null;
  active():void;
  observe():Promise<RetirementEvidence<T>>;
  advance(intent:T,phase:Exclude<RetirementPhase,"planned">,reason:string,proof?:RemovalProof,firstSend?:boolean):T;
  checkpoint?(stage:"intent-committed"|"dispatch-committed"|"remove-returned"):Promise<void>;
}):Promise<RetirementResult<T>> {
  const {active,advance} = input;
  let intent = input.prior;
  const result = (status:"blocked"|"pending"|"retired"|"aborted",...blockers:string[]) => ({status,intent,blockers});
  active();
  if (intent?.phase === "retired" || intent?.phase === "aborted") return result(intent.phase);
  const dispatched = intent?.phase === "dispatching" || intent?.phase === "uncertain";
  const abort = (reason:string) => {
    if (!intent || dispatched) return result(intent ? "pending" : "blocked",reason);
    intent = advance(intent,"aborted",reason);
    return result("aborted");
  };
  const evidence = await input.observe();
  active();
  if (evidence.kind === "blocked") return result(dispatched ? "pending" : "blocked",evidence.blocker);
  if (evidence.kind === "abort") return abort(evidence.reason);
  if (evidence.kind === "absent") {
    if (!intent || !dispatched) return result("blocked","missing-dispatch");
    intent = advance(intent,"retired","Exact record is absent after record-only dispatch; files and bindings were retained.");
    return result("retired");
  }
  const {observed,obligation,seedFloor} = evidence;
  if ((intent && !intent.removalProof) || !permitsRemoval(observed,intent?.removalProof ?? null,seedFloor(),obligation))
    return intent?.phase === "planned" ? abort("Removal evidence changed before dispatch.")
      : result(intent ? "pending" : "blocked","registration-proof-unavailable");
  if (evidence.verifyFiles) {
    const verified = await evidence.verifyFiles();
    active();
    if (verified === false || !permitsRemoval(observed,intent?.removalProof ?? null,seedFloor(),obligation))
      return abort("File or registration evidence changed before dispatch.");
  }
  if (!intent) {
    intent = evidence.plan(observed);
    if (!intent) return result("blocked","registration-in-use");
    await input.checkpoint?.("intent-committed");
    active();
  }
  if (evidence.eligible && !evidence.eligible(intent))
    return dispatched ? result("pending","registration-in-use") : abort("Consumers changed before dispatch.");
  intent = advance(intent,"dispatching","Record-only remove may be in flight; retain the writer fence.",observed);
  await input.checkpoint?.("dispatch-committed");
  active();
  if (evidence.verify && !await evidence.verify(intent)) return abort("Dispatch verification failed before removal.");
  active();
  const expected = {...observed,announcedAt:[...observed.announcedAt]};
  const dispatch = intent;
  let open = true, checked = false, authorized = false;
  let interruption:Interruption|undefined;
  const uncertain = () => {
    intent = advance(intent!,"uncertain","Removal unconfirmed; retain the fence and reconcile the exact record before replay.");
    return {...result("pending"),...(interruption && {interruption})};
  };
  const rejected = () => dispatched ? uncertain() : abort("Final registration evidence changed before any remove was sent.");
  if (!permitsRemoval(observed,null,seedFloor(),obligation)) return rejected();
  try {
    await evidence.remove(dispatch,fresh => {
      if (!open || checked) throw new Error("Expired or repeated record removal dispatch");
      checked = true;
      active();
      const floor = seedFloor();
      if (!permitsRemoval(fresh,expected,floor,obligation) || !dispatch.removalProof ||
          !permitsRemoval(fresh,dispatch.removalProof,floor,obligation) ||
          (evidence.eligible && !evidence.eligible(dispatch))) return false;
      intent = advance(dispatch,"dispatching","Final registration evidence verified for record-only removal.",fresh,!dispatched);
      authorized = true;
      return true;
    });
    if (!checked) throw new Error("Missing record removal authorization");
  } catch (error) {
    interruption = {status:"interrupted",authorized,error};
  } finally {
    open = false;
  }
  active();
  if (interruption) {
    if (!authorized && !dispatched && evidence.notSent?.(interruption.error))
      return abort("Client verification failed before any remove was sent.");
  } else if (authorized) {
    await input.checkpoint?.("remove-returned");
    active();
    const absent = await evidence.confirmAbsent(intent);
    active();
    if (absent === true) {
      intent = advance(intent,"retired","Exact record absence confirmed; files, original bindings and observation history were retained.");
      return result("retired");
    }
  } else return rejected();
  return uncertain();
}

export interface UseInventory {
  completeInventory: boolean;
  bindingDigest: string;
  domainBindings: number;
  activeConsumers: number;
  activeAcquisitions: number;
  activePublications: number;
}

// Evidence must be about this exact registration. Missing evidence is not zero.
export function unusedRegistration(binding: string, snapshot: UseInventory) {
  return !!binding && snapshot.completeInventory === true && snapshot.bindingDigest === binding &&
    snapshot.domainBindings === 0 && snapshot.activeConsumers === 0 &&
    snapshot.activeAcquisitions === 0 && snapshot.activePublications === 0;
}
