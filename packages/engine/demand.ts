import type { LibraryItemRef } from "./item";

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
