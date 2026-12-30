import { eligibility } from "./values/preference";
import type { Allocation, Demand, ImportGrant, ReservationRequest, Slice } from "./values/engine";
import type { Catalog, Source } from "./values/evidence";
import type { LibraryItemRef } from "./item";
import { requestGraceEnd } from "./retention";

export function sameImport(before: ImportGrant | undefined, after: ImportGrant | undefined) {
  return !!before && !!after && before.owner === after.owner && before.item === after.item &&
    before.selection === after.selection && before.releases.length === after.releases.length &&
    before.releases.every((id,position) => id === after.releases[position]);
}

// Existing readings are pinned to their original catalog. New subjects outside
// the reservation can coexist with them only if all prior evidence still means
// the same thing, including ambiguous labels and previously complete groups.
export function preservesCatalogScope(before: Catalog, after: Catalog) {
  if (after.subjects.length <= before.subjects.length) return false;
  const known = new Set(before.subjects.map(s => s.id));
  const reserved = new Set(before.items.map(i => i.id));
  const members = new Set([...reserved, ...(before.itemSets?.flatMap(g => g.items) ?? [])]);
  const complete = new Set(before.itemSets?.filter(g => g.items.length > 1 && g.items.every(i => reserved.has(i))).map(g => g.id));
  const label = (value: string) => /^\d+$/.test(value) ? String(Number(value)) : value.toUpperCase();
  const labels = new Set(before.numbers.flatMap(t => t.rows.map(r => label(r.label))));
  function scope(c: Catalog) {
    const origin = (source: Source) => source.revision === c.revision ? source.provider : source;
    return JSON.stringify([
      c.work, c.items, c.searches, c.subjects.filter(s => known.has(s.id)),
      c.groups.map(({ source, subjects, ...group }) => [origin(source), group, subjects.filter(id => known.has(id))]),
      c.numbers.map(({ source, rows, ...table }) => [origin(source), table,
        rows.filter(r => known.has(r.subject) || labels.has(label(r.label)))]),
      c.itemSets?.flatMap(g => {
        const items = complete.has(g.id) ? g.items : g.items.filter(id => members.has(id));
        return items.length ? [[g.id, items]] : [];
      }) ?? [],
    ]);
  }
  return scope(before) === scope(after);
}

// Changes to the audience are independent of changes to the grant. A
// compatible join may share an item, but cannot enlarge its scope or pin.
export function sameGrant(before: readonly Demand[], after: readonly Demand[], requireOverlap = true) {
  const claims = new Map(before.map(d => [d.id,d]));
  const grant = (d: Demand) => JSON.stringify([d.item,d.purpose,d.pin?.kind,d.pin?.id,
    d.pin?.kind === "ordered" ? d.pin.releases : d.pin?.revision]);
  const grants = new Set(before.map(grant));
  if (claims.size!==before.length || new Set(after.map(d=>d.id)).size!==after.length) return false;
  const retained = new Set<string>();
  for (const d of after) {
    const prior = claims.get(d.id);
    if (d.state !== "wanted" || (prior && (d.actor !== prior.actor || d.source !== prior.source ||
        d.generation !== prior.generation || grant(d) !== grant(prior)))) return false;
    if (prior || !requireOverlap) retained.add(grant(d));
  }
  return before.length > 0 && before.every(d => d.state === "wanted" && retained.has(grant(d))) &&
    after.every(d => grants.has(grant(d)) && retained.has(grant(d)));
}

// A parked writer can observe a changing subset of its sealed reservation.
// Every retained item still needs a surviving grant. Neither pins nor a new
// authority can be inherited from a claimant who withdrew.
export function canRefreshDemand(s: Slice, observed: readonly Demand[], boundary: "parked" | "start" | "publication" | "registration" | "returning") {
  const before = s.demands.filter(d => d.state === "wanted");
  if (boundary === "parked" && !s.wakes.length) return false;
  const after = observed.filter(d => d.state === "wanted");
  const absent = observed.filter(d => d.state === "withdrawn");
  if (observed.length !== after.length + absent.length || new Set(observed.map(d=>d.id)).size !== observed.length) return false;
  // Only a fresh reservation of the same unpinned roster may replace
  // every claimant. An ordinary audience change still requires overlap.
  if (boundary === "returning") {
    const items = new Set(before.map(d=>d.item));
    return !!items.size && !s.importGrant && !s.versions.length && !s.publications.length &&
      !absent.length && [...before,...after].every(d=>d.purpose==="library" && !d.pin && items.has(d.item)) &&
      after.length>0 && new Set(after.map(d=>d.item)).size===items.size &&
      s.wakes.some(w=>w.why==="transfer-poll") && s.wakes.every(w=>w.why==="transfer-poll");
  }
  if (sameGrant(before,after,boundary !== "publication" && boundary !== "registration")) return true;
  if ((boundary !== "parked" && boundary !== "registration") ||
      s.publications.length || s.versions.some(v => v.status === "private")) return false;
  const [owner,...others] = s.acquisitions.filter(a => a.phase === "waiting" || a.phase === "open");
  if (!owner || others.length) return false;
  const scope = new Set<string>(owner.items);
  const old = new Set(before.map(d => d.item)), next = new Set(after.map(d => d.item));
  // Never enlarge a pending registration to an item which was absent
  // when the client write was authorized.
  if (boundary === "registration" && after.some(d => !old.has(d.item))) return false;
  if ([...before,...observed].some(d => d.purpose !== "library" || d.pin || !scope.has(d.item)) ||
      after.some(d => before.some(p => p.id === d.id && p.item !== d.item))) return false;
  // A missing claimant or suspended item is never proof of withdrawal.
  if (before.some(d => !next.has(d.item) && !absent.some(w => w.id === d.id && w.item === d.item &&
      w.actor === d.actor && w.generation === d.generation && w.source === d.source))) return false;
  return sameGrant(before.filter(d => next.has(d.item)), after.filter(d => old.has(d.item)));
}

export type RequestClaim = Readonly<{
  source: "direct" | "seerr" | "adopted";
  requestId: number;
  userId: number;
  createdAt: string;
}>;

export type Claim = RequestClaim | Readonly<{
  source: "library";
  userId: number | null;
  createdAt: string;
}>;

/** Active reasons to keep one item under one quality policy. An eviction
 * suspends acquisition, not the claims. Neither grants ownership of files. */
export type ItemDemand = Readonly<{
  item: LibraryItemRef;
  claims: readonly Claim[];
  evicted: boolean;
}>;

export function desiredAvailability(demand: ItemDemand) {
  return !demand.claims.length ? "unrequested" : demand.evicted ? "evicted" : "present";
}

export function requesterCount(claims: readonly Claim[]) {
  return new Set(claims.map(claim => claim.userId)).size;
}

/** Reserve each item once. A single request can join multiple in-flight
 * batches, and still need a new batch for the uncovered remainder. */
export function allocateItems<Id, Job>(ids: readonly Id[], reservations: Iterable<{
  job: Job; items: readonly Id[];
}>) {
  const needed = new Set(ids);
  const joined = new Set<Job>();
  for (const { job, items } of reservations) {
    for (const item of items) if (needed.delete(item)) joined.add(job);
    if (!needed.size) break;
  }
  return { needed: [...needed], joined: [...joined] };
}

// A failed search need not run again. An owner that already touched the
// client or the publisher, however, cannot be replaced by another search.
export type Writer<Owner = number> = {
  id: Owner;
  state: "live" | "failed" | "complete" | "cancelled" | "archived";
  outstanding: boolean;
  retained?: boolean;
};
export type Admission<Id, Job, Owner = number> = {
  job: Job;
  items: readonly Id[];
  // A viewer may only request one item, but a retry affects the entire pack.
  footprint?: readonly string[];
  writers: readonly Writer<Owner>[];
};
export type Resume<Owner = number> = { id: Owner; action: "wake" | "retry" | "restart" };

export function resumeAction(writer: Writer<unknown>): Resume["action"] | "complete" | "unavailable" {
  if (writer.state === "live") return "wake";
  if (writer.state === "complete") return "complete";
  if (writer.state === "failed" && writer.outstanding) return "retry";
  if (writer.state === "cancelled" && writer.retained) return "restart";
  return "unavailable";
}

export function ownsReservation(writer: Writer<unknown>) {
  const action = resumeAction(writer);
  return action === "wake" || action === "retry" || action === "restart";
}

// A request to fill a library can already be satisfied. An explicit
// attempt, a repair or a decision to improve it can still require work.
// A missing date (null) means no known release time. Absence of the field
// means that this item has no calendar restriction.
export function admissionEligibility(members: ReservationRequest["members"], intent: "ensure" | "attempt", reason: "initial" | "upgrade" | "recovery", at: number) {
  const satisfied = new Set<string>(), deferred: string[] = [];
  for (const member of members) {
    if (intent === "ensure" && reason === "initial" && member.active &&
        (member.playback === undefined || (member.playback &&
          eligibility(member.playback.profile, member.playback.terms) === "eligible"))) satisfied.add(member.id);
    else if (member.eligibleAt !== undefined && (!member.eligibleAt || !(Date.parse(member.eligibleAt) <= at)))
      deferred.push(member.id);
  }
  // A named upgrade is indivisible. Independently grouped claims each
  // authorize their own reservation, even when supplied by one feed page.
  const wholeRoster = reason === "upgrade" && !members.some(m => m.group !== undefined);
  return { satisfied, deferred, wholeRoster };
}

/** Allocate by item, resume by writer. One worker can own many items and
 * one item can require several workers. Never wake just part of a choice. */
export function planAdmission<Id, Job, Owner = number>(ids: readonly Id[], candidates: readonly Admission<Id, Job, Owner>[],
  satisfied?: ReadonlySet<Id>) {
  const live: Admission<Id,Job,Owner>[] = [];
  const pending: Admission<Id,Job,Owner>[] = [];
  const scope = new Set(ids.filter(id => !satisfied?.has(id)));
  for (const row of candidates) {
    const actions = row.writers.map(resumeAction);
    if (actions.includes("unavailable")) continue;
    if (actions.includes("wake")) live.push(row);
    else if (actions.includes("retry") || actions.includes("restart")) pending.push(row);
    // An incumbent does not settle an interrupted upgrade.
    if (satisfied && row.writers.some(writer => writer.outstanding && ownsReservation(writer)))
      for (const item of row.items) if (satisfied.has(item)) scope.add(item);
  }
  // A live owner takes precedence over an older, failed attempt. A failed
  // batch cannot be restarted for a subset another worker doesn't own.
  const allocation = allocateItems([...scope],live.map(row => ({job:row,items:row.items})));
  const needed = new Set(allocation.needed);
  const joined = allocation.joined;
  const occupied = new Set(live.flatMap(row => row.items));
  const reserved = new Set(live.flatMap(row => row.footprint ?? []));
  for (const row of pending) {
    if (!row.items.some(item => needed.has(item))) continue;
    if (row.items.some(item => occupied.has(item)) || row.footprint?.some(key => reserved.has(key)))
      throw new Error("Overlapping acquisition reservations");
    for (const key of row.footprint ?? []) reserved.add(key);
    for (const item of row.items) {
      occupied.add(item);
      needed.delete(item);
    }
    joined.push(row);
  }
  const actions = new Map<Owner, Resume<Owner>>();
  for (const { writers } of joined) for (const writer of writers) {
    const action = resumeAction(writer);
    if (action === "complete" || action === "unavailable") continue;
    const previous = actions.get(writer.id);
    if (previous && previous.action !== action) throw new Error("Conflicting reservation actions");
    actions.set(writer.id, { id: writer.id, action });
  }
  return { needed: [...needed], joined: [...new Set(joined.map(row => row.job))], actions: [...actions.values()] };
}

// The catalog supplies ordered grouping facts, never an allocation function.
// Slice after joining, so a shared member cannot leave an oversized remainder.
export function admissionGroups(needed:readonly string[], groups:ReadonlyMap<string,string>, limit:number) {
  if (!Number.isSafeInteger(limit) || limit < 1) throw Error("Invalid acquisition limit");
  const result:string[][] = [];
  let last:string|undefined;
  for (const item of needed) {
    const group = groups.get(item);
    if (group === undefined) throw Error("Unknown acquisition member");
    if (last !== group || result.at(-1)!.length === limit) result.push([]);
    result.at(-1)!.push(item);
    last = group;
  }
  return result;
}

// Allocate in the reducer. A named approval covers the whole roster, so
// joining just one existing owner must never start a smaller substitute.
export function reserveItems(request: ReservationRequest, at: number): Allocation {
  const {members, owners, work, intent, reason, search, prior, limit} = request;
  const groups = search ? new Map([[search, search]]) :
    new Map(members.map(m => [m.id, m.group ?? "group"]));
  if (!work || !groups.size || (!search && groups.size !== members.length) ||
      new Set(owners.map(o => o.id)).size !== owners.length) throw Error("Invalid reservation snapshot");
  const {satisfied, deferred, wholeRoster} = admissionEligibility(members, intent, reason, at);
  const excluded = new Set(deferred);
  const eligible = [...groups.keys()].filter(id => !excluded.has(id));
  // An explicit selection can supersede a parked, empty search for the
  // exact same item. Never split a shared reservation or take over an effect.
  const [owner] = owners;
  const replace = request.explicitChoice && !search && !prior && eligible.length===1 && members.length===1 &&
    owners.length===1 && owner?.state==="live" && !owner.outstanding && owner.waitingForRelease &&
    owner.items.length===1 && owner.items[0]===eligible[0] && owner.footprint.length===1 &&
    owner.footprint[0]===eligible[0] && !satisfied.has(eligible[0]!) ? owner : undefined;
  const candidates = replace ? [] : owners.filter(o=>!o.retained || (reason==="initial" && !search && !prior &&
    o.state==="cancelled" && o.outstanding && o.footprint.length===o.items.length &&
    o.footprint.every(id=>o.items.includes(id) && eligible.includes(id) && !members.find(m=>m.id===id)?.active) &&
    !owners.some(other=>other!==o && ownsReservation(other) && other.footprint.some(id=>o.footprint.includes(id)))));
  const plan = planAdmission<string, string, string>(prior ? [] : eligible, candidates.map(o => ({
    job: o.id, items: o.items, footprint: o.footprint, writers: [o],
  })), satisfied);
  if (prior) plan.joined.push(prior);
  const start = wholeRoster && plan.joined.length ? [] :
    admissionGroups(plan.needed, groups, limit ?? Number.MAX_SAFE_INTEGER);
  const needed = new Set(start.flat());
  const release: Allocation["release"] = search ? [] : replace ?
    [{id:replace.id, items:replace.items, finish:true, cancelWait:true}] : owners.flatMap(owner => {
    if (owner.state !== "failed" && owner.state !== "archived") return [];
    const items = owner.items.filter(item => needed.has(item));
    if (!items.length) return [];
    if (owner.outstanding || items.some(id => !owner.footprint.includes(id)))
      throw Error("Cannot replace unresolved item writer");
    return [{id: owner.id, items, finish: items.length === owner.footprint.length}];
  });
  // A second claimant adds no evidence and must preserve a provider cooldown
  // or retry deadline. Newly delivered evidence can wake the existing owner.
  const resume = plan.actions.filter(action => action.action !== "wake" || request.signal)
    .map(action => action.action === "wake" && request.signal === "retry"
      ? {id:action.id, action:"retry-search" as const} : action);
  return {work, reason, satisfied: [...satisfied], deferred, joined: plan.joined,
    resume, release, start: search ? start.map(() => []) : start};
}

export type Authority = "request" | "independent" | "both" | "unknown";
export type Reservation = {
  id: string;
  authority: Authority;
  wanted: boolean;
  uncertain: boolean;
  stagedWrites: boolean;
};

// Live demand can veto a stop even if the history is incomplete. Absence
// alone cannot authorize cancelling a manual choice or an unknown grant.
export function reservationAction(reservation: Reservation) {
  if (reservation.wanted || reservation.authority === "independent" || reservation.authority === "both")
    return "keep";
  if (reservation.uncertain || reservation.authority !== "request") return "hold";
  return reservation.stagedWrites ? "settle" : "cancel";
}

export type ClaimHistory = { itemId:string; withdrawals:readonly (string | null)[] };

// Schedule review when the first newly unclaimed item reaches grace.
// A particular registration must wait for its LAST consumer instead.
export function withdrawalPlan(items: readonly ClaimHistory[], reservations: readonly Reservation[]) {
  const cancel = new Set<string>(), reconcile = new Set<string>();
  for (const reservation of reservations) {
    const action = reservationAction(reservation);
    if (action === "cancel") cancel.add(reservation.id);
    // A partial withdrawal can leave the job wanted, but the publisher
    // still has to reconcile the reduced set of items.
    if (reservation.stagedWrites && (action === "settle" || action === "keep")) reconcile.add(reservation.id);
  }
  let reviewAt: number | null = null;
  const released: string[] = [];
  for (const {itemId,withdrawals} of items) {
    const due = requestGraceEnd(withdrawals);
    if (due === null) continue;
    released.push(itemId);
    reviewAt = Math.min(reviewAt ?? due,due);
  }
  return { cancel, reconcile, released, reviewAt };
}

export type WithdrawalPlan = ReturnType<typeof withdrawalPlan>;

// A publisher must settle its own writes. Validate every writer before stopping any.
export function withdrawalCommands<Identity = number>(plan: WithdrawalPlan, owner: (attempt: string) => Writer<Identity> & { pendingOutputs?:boolean }) {
  const cancel: Identity[] = [], close: string[] = [], resume: Resume<Identity>[] = [];
  const seen = new Set<Identity>();
  const claim = (id: Identity) => {
    if (seen.has(id)) throw new Error("Conflicting withdrawal writers");
    seen.add(id);
    return id;
  };
  for (const attempt of [...plan.reconcile, ...plan.cancel]) {
    const writer = owner(attempt);
    const id = claim(writer.id);
    if (plan.cancel.has(attempt) && !writer.pendingOutputs) {
      cancel.push(id);
      close.push(attempt);
      continue;
    }
    const action = resumeAction(writer);
    if (action !== "wake" && action !== "retry") throw new Error("Cannot resume publication owner");
    resume.push({ id, action });
  }
  return { cancel, close, resume, repair: close.length > 0 || plan.released.length > 0, reviewAt: plan.reviewAt };
}

export function registrationGraceEnd(items: readonly ClaimHistory[]) {
  let due: number | null = null;
  for (const {withdrawals} of items) {
    const end = requestGraceEnd(withdrawals);
    if (end === null) return null;
    due = Math.max(due ?? end,end);
  }
  return due;
}
