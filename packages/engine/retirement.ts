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
export type ClaimRemoval = (authorize:(previous:RemovalProof|null)=>RemovalProof|null)=>boolean;

type Review = {
  clientId:string;
  nativeId:string;
  run(pending:boolean):Promise<boolean>;
  deferred?():void;
};

// The same registration can surface through several inventories. Reconcile
// a prior dispatch before discovery; never spend a second send in this pass.
export async function beginRetirementPass(pending:readonly Review[], now:()=>number = Date.now,
  inventories: readonly (() => Iterable<Candidate> | AsyncIterable<Candidate>)[] = []) {
  const seen = new Set<string>();
  let next = Infinity;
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
      if ((pending || !row.busy?.()) && await row.run(pending)) return;
    } catch (error) {
      if (!row.deferred) throw error;
      row.deferred();
    }
    next = Math.min(next,now()+3_600_000);
  }
  for (const row of pending) await review(row,true);
  // Read lazily: a preceding removal may change custody or exhaust reservations.
  for (const inventory of inventories)
    for await (const candidate of inventory()) await review(candidate,false);
  return {
    consider:(row:Candidate) => review(row,false),
    get deadline() { return Number.isFinite(next) ? next : null; },
  };
}

type Candidate = Review & {due?:number;busy():boolean};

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

type PresentRecord = {
  observed: RemovalProof|null;
  obligation: RemovalObligation;
  seedFloor(): number;
  // Claim and persist the latest evidence synchronously at the point of send.
  claim: ClaimRemoval;
  remove(authorize:(fresh:RemovalProof|null)=>boolean):Promise<void>;
  confirmAbsent():Promise<boolean>;
};

// A null record is confirmed absence on the original client. An existing
// record with incomplete proof is never interchangeable with absence.
export async function retireRecord(input:{
  dispatchedBefore:boolean; active():void; record:PresentRecord|null; finish():void;
}) {
  input.active();
  const {record} = input;
  if (record === null) {
    if (!input.dispatchedBefore) return {status:"defer"} as const;
  } else {
    const {observed,obligation} = record;
    if (!permitsRemoval(observed,null,record.seedFloor(),obligation)) return {status:"defer"} as const;
    const expected = {...observed,announcedAt:[...observed.announcedAt]};
    let open = true, checked = false, authorized = false;
    try {
      await record.remove(fresh => {
        if (!open || checked) throw new Error("Expired or repeated record removal dispatch");
        checked = true;
        input.active();
        const floor = record.seedFloor();
        if (!permitsRemoval(fresh,expected,floor,obligation)) return false;
        let verified = false;
        const claimed = record.claim(previous => {
          if (!permitsRemoval(fresh,previous,floor,obligation)) return null;
          verified = true;
          return fresh;
        });
        authorized = claimed === true && verified;
        return authorized;
      });
      if (!checked) throw new Error("Missing record removal authorization");
    } catch (error) {
      input.active();
      return {status:"interrupted",authorized,error} as const;
    } finally {
      open = false;
    }
    input.active();
    if (!authorized) return {status:"defer"} as const;
    const absent = await record.confirmAbsent();
    input.active();
    if (absent !== true) return {status:"uncertain"} as const;
  }
  input.finish();
  return {status:"retired"} as const;
}

export type RetirementPhase = "planned" | "dispatching" | "uncertain" | "retired" | "aborted";
type Receipt = {phase:RetirementPhase; removalProof?:RemovalProof|null};
export type RetirementEvidence<T extends Receipt> =
  | {kind:"absent"}
  | {kind:"blocked"; blocker:string}
  | {kind:"abort"; reason:string}
  | (Omit<PresentRecord,"claim"|"remove"|"confirmAbsent"> & {
      kind:"present";
      plan(proof:RemovalProof):T|null;
      eligible?(intent:T):boolean;
      verify?(intent:T):Promise<boolean>;
      remove(intent:T, authorize:(fresh:RemovalProof|null)=>boolean):Promise<void>;
      confirmAbsent(intent:T):Promise<boolean>;
      notSent?(error:unknown):boolean;
    });

// Only the saved send boundary can explain absence. A failed verification
// on replay cannot prove that the original command was never sent.
export async function executeRetirement<T extends Receipt>(input:{
  prior:T|null;
  active():void;
  observe():Promise<RetirementEvidence<T>>;
  advance(intent:T,phase:Exclude<RetirementPhase,"planned">,reason:string,proof?:RemovalProof,firstSend?:boolean):T;
  checkpoint?(stage:"intent-committed"|"dispatch-committed"|"remove-returned"):Promise<void>;
}) {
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
  const sent = await retireRecord({
    active,dispatchedBefore:dispatched,
    record:{
      observed,obligation,seedFloor,
      claim:authorize => {
        const checked = authorize(intent!.removalProof ?? null);
        if (!checked || (evidence.eligible && !evidence.eligible(intent!))) return false;
        intent = advance(intent!,"dispatching","Final registration evidence verified for record-only removal.",checked,!dispatched);
        return true;
      },
      remove:authorize => evidence.remove(intent!,authorize),
      confirmAbsent:async () => {
        await input.checkpoint?.("remove-returned");
        active();
        return evidence.confirmAbsent(intent!);
      },
    },
    finish:() => {
      intent = advance(intent!,"retired","Exact record absence confirmed; files, original bindings and observation history were retained.");
    },
  });
  if (sent.status === "retired") return result("retired");
  if (sent.status === "defer" && !dispatched) return abort("Final registration evidence changed before any remove was sent.");
  if (sent.status === "interrupted" && !sent.authorized && !dispatched && evidence.notSent?.(sent.error))
    return abort("Client verification failed before any remove was sent.");
  intent = advance(intent,"uncertain","Removal unconfirmed; retain the fence and reconcile the exact record before replay.");
  return {...result("pending"),interruption:sent.status === "interrupted" ? sent : undefined};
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
