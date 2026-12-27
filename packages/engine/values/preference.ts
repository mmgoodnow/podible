import type { Profile, Term, Terms } from "./evidence";

export function has(terms: Terms, [key, value]: Term) {
  return terms.some(t => t[0] === key && t[1] === value);
}

// Validate the entire ordering at registration, independent of which
// properties a particular release happens to have.
export function validateProfile(profile: Profile): Profile {
  if ((profile.tiers.length + 1) * 2 ** profile.prefer.length > 2 ** 53)
    throw Error("Preference ordering exceeds integer precision");
  if (profile.require?.some(group => !group.length)) throw Error("Empty preference requirement");
  return profile;
}

// Best tier first. Each flag outranks all following flags combined, and
// even all the flags together cannot make up the distance between tiers.
export function rate(profile: Profile, terms: Terms) {
  const index = profile.tiers.findIndex(row => row.every(t => has(terms, t)));
  let rank = index === -1 ? 0 : profile.tiers.length - index;
  for (const t of profile.prefer) rank = rank * 2 + Number(has(terms, t));
  return { rank, matched: profile.tiers[index] };
}

function requirements(profile: Profile, terms: Terms) {
  const rejected = profile.exclude.filter(t => has(terms, t)).map(([key]) => key + " is excluded");
  const missing: string[] = [];
  for (const group of profile.require ?? []) {
    if (group.some(t => has(terms, t))) continue;
    const fields = [...new Set(group.map(([key]) => key))];
    // A multi-valued field may have both known and unobserved members.
    if (fields.some(key => !terms.some(t => t[0] === key) || has(terms, [key, ""])))
      missing.push(fields.join(" or ") + " is unknown");
    else rejected.push(fields.join(" or ") + " is not allowed");
  }
  return { eligibility: rejected.length ? "ineligible" as const :
    missing.length ? "needs-verification" as const : "eligible" as const, reasons: [...rejected, ...missing] };
}

export function eligibility(profile: Profile, terms: Terms) {
  return requirements(profile, terms).eligibility;
}

// Compatibility report for existing consumers. The displayed tier is
// zero-based from the lowest tier, while the policy is best-first.
export function describe(profile: Profile, terms: Terms) {
  const { rank, matched } = rate(profile, terms);
  const tier = matched ? profile.tiers.length - 1 - profile.tiers.indexOf(matched) : null;
  const breakdown = profile.prefer.map((t, i) => ({
    rule: t.join(" "), contribution: has(terms, t) ? 2 ** (profile.prefer.length - i - 1) : 0,
  }));
  return { ...requirements(profile, terms), tier, rank, preferenceScore: rank % 2 ** profile.prefer.length, breakdown };
}

export function compare(profile: Profile, previous: Terms, candidate: Terms): "unknown" | "better" | "equal" | "worse" {
  const from = eligibility(profile, previous), to = eligibility(profile, candidate);
  if (to !== "eligible" || from === "needs-verification") return "unknown";
  if (from === "ineligible") return "better";
  const before = rate(profile, previous).rank, after = rate(profile, candidate).rank;
  return before === after ? "equal" : before > after ? "worse" : "better";
}

export function accepts(profile: Profile, previous: Terms | null, candidate: Terms, repair = false) {
  if (!previous) return eligibility(profile, candidate) === "eligible";
  const change = compare(profile, previous, candidate);
  return change === "better" || (repair && change === "equal");
}

// Provider-assisted ranking can defer a tie or an ungraded row for more
// evidence. All comparisons use the same absolute rank as ordinary intake.
export function unambiguousOrder(profile: Profile, rows: readonly Terms[]) {
  const ordered = rows.map((terms, index) => ({ index, ...rate(profile, terms) }));
  if (ordered.some(row => !row.matched || eligibility(profile, rows[row.index]!) !== "eligible")) return [];
  ordered.sort((a, b) => b.rank - a.rank);
  if (ordered.length > 1 && ordered[0]!.rank === ordered[1]!.rank) return [];
  return ordered.map(row => row.index);
}
