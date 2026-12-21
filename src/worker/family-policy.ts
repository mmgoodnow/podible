import type { ItemPolicy, PolicyEvidence } from "@podible/engine/item";
import type { FamilyAdapter, FamilyRegistration } from "../media/formats";

type Policy<P extends ItemPolicy<PolicyEvidence>> =
  Pick<P, "family" | "catalog" | "rank" | "assess" | "coverage" | "publication">;

export type PolicyFor<A extends FamilyAdapter> = Policy<FamilyRegistration<A>["policy"]>;

// Do not grant the task the registration, its provider sources or any
// optional capabilities. Preserve the concrete evidence types on each method.
export function policyGrant<P extends ItemPolicy<PolicyEvidence>>(policy: P): Policy<P> {
  return {
    family: policy.family,
    catalog: policy.catalog.bind(policy),
    rank: policy.rank.bind(policy),
    assess: policy.assess.bind(policy),
    coverage: policy.coverage.bind(policy),
    publication: policy.publication.bind(policy),
  };
}
