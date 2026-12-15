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
