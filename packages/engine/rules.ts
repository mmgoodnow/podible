import { itemKey, type LibraryItemRef } from "./item";
import { desiredAvailability, type ItemDemand } from "./demand";

type Fulfillment = {
  available: boolean;
  allowReplacement: () => boolean;
};

// Presence alone is not demand. A saved version may still be available to
// seed even when no acquisition is allowed. Re-evaluate at dispatch.
export function admitItem(demand: ItemDemand, fulfillment: Fulfillment) {
  if (desiredAvailability(demand) !== "present") return null;
  const { item } = demand;
  if (!fulfillment.available) return { item, purpose: "initial" as const };
  return fulfillment.allowReplacement() ? { item, purpose: "replacement" as const } : null;
}

export function acceptCandidate(phase: "release" | "imported", evidence: {
  eligibility: "eligible" | "ineligible" | "needs-verification";
  blocked?: boolean;
  improvesOrRepairs(): boolean;
}) {
  if (evidence.blocked || evidence.eligibility === "ineligible") return false;
  if (evidence.eligibility === "needs-verification") return phase === "release";
  return evidence.eligibility === "eligible" && evidence.improvesOrRepairs();
}

export type CandidateEvidence = {
  eligibility: "eligible" | "ineligible" | "needs-verification";
  improvement: "better" | "equal" | "worse" | "unknown";
};

// Ranking orders options; it is not permission to replace an incumbent.
// Uncertain compatibility can justify inspection, but not a known downgrade.
export function candidateRejection(phase: "release" | "imported", replacing: boolean, facts: CandidateEvidence) {
  if (facts.eligibility === "ineligible") return "unsupported";
  if (replacing && (facts.improvement === "equal" || facts.improvement === "worse")) return "not-improved";
  if (acceptCandidate(phase, {
    eligibility: facts.eligibility,
    improvesOrRepairs: () => !replacing || facts.improvement === "better",
  })) return null;
  return facts.eligibility === "eligible" ? "not-improved" : "invalid-files";
}

// Optional matches cannot invalidate a primary selection. An index assigned
// to multiple parts is ambiguous for every part, not just the later one.
export function resolveMatchingCopies<T>(offers: readonly T[], parts: readonly number[], matches: unknown): T[][] {
  const groups = parts.map(() => [] as T[]);
  if (!Array.isArray(matches) || matches.length !== parts.length || !matches.every(Array.isArray)) return groups;
  const owners = new Map<number, number>();
  const primary = new Set(parts);
  for (const [part, indexes] of matches.entries()) {
    for (const index of indexes) {
      if (!Number.isSafeInteger(index) || index < 0 || !offers[index] || primary.has(index)) continue;
      const owner = owners.get(index);
      owners.set(index, owner === undefined || owner === part ? part : -1);
    }
  }
  for (const [index, part] of owners) if (part >= 0) groups[part]!.push(offers[index]!);
  return groups;
}

// Resolve decisions against the server's list, including any follow-up
// searches. Never accept a URL or an invented index from a reviewer.
export function resolveReleaseIndexes<T>(offers: readonly T[], indexes: readonly number[], claimed = new Set<number>()) {
  return indexes.map(index => {
    if (!Number.isSafeInteger(index) || index < 0 || index >= offers.length || !offers[index])
      throw new Error("Release selection references an unknown index");
    if (claimed.has(index)) throw new Error("Release selection indexes must be unique");
    claimed.add(index);
    return offers[index]!;
  });
}

// A file can cover many items, or one item can require several ordered
// files. A format must opt into the latter; a second TV mapping is a conflict.
export function fileClaims<F, K>(items: readonly LibraryItemRef[], files: readonly F[], key: (file: F) => K,
  options: { multipart?: boolean; itemLabel?: string } = {}) {
  const wanted = new Set(items.map(itemKey));
  const available = new Map(files.map(file => [key(file), file]));
  if (wanted.size !== items.length) throw new Error("Import received a duplicate item");
  if (available.size !== files.length) throw new Error("Import received a duplicate file");
  const assigned = new Set<string>();
  return (fileKey: K, coverage: readonly LibraryItemRef[]) => {
    const file = available.get(fileKey);
    if (!file) throw new Error("Import selected an unknown or duplicate file");
    if (!coverage.length) throw new Error("Import selected a file without an item");
    const keys = coverage.map(itemKey);
    if (new Set(keys).size !== keys.length || keys.some(id => !wanted.has(id) || (!options.multipart && assigned.has(id))))
      throw new Error("Import selected an unknown or duplicate " + (options.itemLabel ?? "item"));
    available.delete(fileKey);
    for (const id of keys) assigned.add(id);
    return file;
  };
}
