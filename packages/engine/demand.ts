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
