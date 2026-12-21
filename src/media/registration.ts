import { requireFamilyIdentity, type FamilyIdentity } from "@podible/application/formats";
import type { ItemPolicy, PolicyEvidence } from "@podible/engine/item";
import type { JobType } from "../app-types";

export type Inventory = {
  catalog: { hasBooks(): boolean };
  movies: { hasTargets(): boolean };
  tv: { hasTargets(): boolean };
};

const inputs = new WeakSet<object>();

export function requireRegistrationInput(input: object) {
  if (!inputs.has(input)) throw Error("Unregistered family input");
}

export function register<
  I extends FamilyIdentity & { jobs: { acquire: JobType; feed: JobType } },
  P extends ItemPolicy<PolicyEvidence>,
  E extends { readonly family: string } | undefined = undefined,
>(identity: I, policy: P, active: (inventory: Inventory) => boolean, evidence?: E) {
  if (identity.family !== policy.family) throw Error("Mismatched family policy");
  if (evidence && evidence.family !== identity.family) throw Error("Mismatched family evidence");
  const entry = { ...requireFamilyIdentity(identity), identity, policy, active };
  const input = Object.freeze({ descriptor: Object.freeze<typeof entry>(entry), evidence });
  inputs.add(input);
  return input;
}
