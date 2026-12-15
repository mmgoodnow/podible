import type { LibraryItemRef } from "./item";
import { requestGraceEnd } from "./retention";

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

export type RequestLifetime = Readonly<{ createdAt: string; withdrawnAt: string | null }>;

/** Only a new lifetime restarts retention grace. Replays preserve both timestamps. */
export function transitionRequest(previous: RequestLifetime | null, action: "request" | "withdraw", now: string) {
  if (action === "request")
    return previous?.withdrawnAt === null ? previous : { createdAt: now, withdrawnAt: null };
  return previous?.withdrawnAt === null ? { ...previous, withdrawnAt: now } : previous;
}

/** Scope is the work's actual owner, not the user who happened to queue it. */
export function endsAcquisition(scope: "shared" | "withdrawn-request" | "other-request", remainingClaims: number) {
  return scope === "shared" ? remainingClaims === 0 : scope === "withdrawn-request";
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

export function registrationGraceEnd(items: readonly ClaimHistory[]) {
  let due: number | null = null;
  for (const {withdrawals} of items) {
    const end = requestGraceEnd(withdrawals);
    if (end === null) return null;
    due = Math.max(due ?? end,end);
  }
  return due;
}
