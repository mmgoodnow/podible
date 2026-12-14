// Seed obligations belong to the transfer, not to each item it supplied.
export const MINIMUM_SEED_SECONDS = 30 * 24 * 60 * 60;

export function seedObligation(seconds: number | null, highWater = 0) {
  if (seconds === null || !Number.isSafeInteger(seconds) || seconds < 0 ||
      !Number.isSafeInteger(highWater) || highWater < 0 || seconds < highWater) return "unknown";
  return seconds < MINIMUM_SEED_SECONDS ? "protected" : "minimum-met";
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
