import type { Slice } from "./values/engine";
import type { Description, Profile, Term, Terms } from "./values/evidence";

export function has(terms: Terms, [field, value]: Term) {
  return terms.some(t => t[0] === field && t[1] === value);
}

export function sameTerms(a: Terms, b: Terms) {
  return a.length === b.length && a.every(t => has(b, t)) && b.every(t => has(a, t));
}

// A preferred property can break a tie within a tier but never outrank the next tier.
export function score(profile: Profile, terms: Terms) {
  const tier = profile.tiers.findIndex(row => row.every(t => has(terms, t)));
  const preferences = profile.prefer.filter(t => has(terms, t)).length;
  const rank = (tier === -1 ? 0 : profile.tiers.length - tier) * (profile.prefer.length + 1) + preferences;
  return { rank, matched: profile.tiers[tier] };
}

// Both an individual improvement and a set consolidation must satisfy the
// current profile. Only ordinary discovery can start with incomplete labels.
export function evaluate(s: Pick<Slice, "catalog" | "policy">, claim: Description,
  evidence: "partial" | "identified" | "final") {
  const item = s.catalog.items.find(i => i.id === claim.item);
  const profile = s.policy.profiles.find(p => p.item === claim.item)?.profile;
  if (!item || !profile) return;
  const terms = [...claim.edition, ...claim.quality];
  if (profile.exclude.some(t => has(terms, t))) return;
  for (const term of item.identity) {
    if (claim.edition.some(t => t[0] === term[0] && t[1] !== term[1])) return;
    const observed = evidence === "final" && s.catalog.fields.some(f => f.key === term[0] && f.evidence === "observed");
    if (evidence !== "partial" && !has(observed ? claim.observed : terms, term)) return;
  }
  return { item, profile, ...score(profile, terms) };
}
