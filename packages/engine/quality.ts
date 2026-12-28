import { eligibility, has, rate } from "./values/preference";
import type { Slice } from "./values/engine";
import type { Description, Terms } from "./values/evidence";

export { has };

export function sameTerms(a: Terms, b: Terms) {
  return a.length === b.length && a.every(t => has(b, t)) && b.every(t => has(a, t));
}

// Both an individual improvement and a set consolidation must satisfy the
// current profile. Only ordinary discovery can start with incomplete labels.
export function evaluate(s: Pick<Slice, "catalog" | "policy">, claim: Description,
  evidence: "partial" | "declared" | "identified" | "final") {
  const item = s.catalog.items.find(i => i.id === claim.item);
  const profile = s.policy.profiles.find(p => p.item === claim.item)?.profile;
  if (!item || !profile) return;
  const terms = [...claim.edition, ...claim.quality].filter(t => evidence !== "final" ||
    !s.catalog.fields.some(f => f.key === t[0] && f.evidence === "observed") || has(claim.observed, t));
  const status = eligibility(profile, terms);
  if (status === "ineligible" || (evidence === "final" && status !== "eligible")) return;
  for (const term of item.identity) {
    if (claim.edition.some(t => t[0] === term[0] && t[1] !== term[1])) return;
    // A listing can lead us to more evidence. Before downloading, require
    // a positive match for every property the file list can establish.
    const probe = s.catalog.fields.some(f => f.key === term[0] && f.evidence === "observed");
    if (evidence === "partial" || (evidence === "declared" && probe)) continue;
    if (!has(evidence === "final" && probe ? claim.observed : terms, term)) return;
  }
  return { item, profile, ...rate(profile, terms) };
}
