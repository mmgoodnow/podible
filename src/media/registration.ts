import { requireFamilyIdentity, type FamilyIdentity } from "@podible/application/formats";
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
  E extends { readonly family: string } | undefined = undefined,
>(identity: I, active: (inventory: Inventory) => boolean, evidence?: E) {
  if (evidence && evidence.family !== identity.family) throw Error("Mismatched family evidence");
  const entry = { ...requireFamilyIdentity(identity), identity, active };
  const input = Object.freeze({ descriptor: Object.freeze<typeof entry>(entry), evidence });
  inputs.add(input);
  return input;
}
