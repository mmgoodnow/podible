import { itemKey, type LibraryItemRef } from "./item";
import { exactCoverage } from "./activation";
import { desiredAvailability, type ItemDemand } from "./demand";

export { itemKey };
export type { Assignments, FileRecord, Inspection, ItemPolicy, ItemScope, Listing } from "./item";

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

type Item = LibraryItemRef | string;
const identity = (item: Item) => typeof item === "string" ? item : itemKey(item);

// File-first plans may be partial. Item-first plans must cover the entire
// scope and retain each item's own file order, even for shared files.
export function fileClaims<F, K, I extends Item>(items: readonly I[], files: readonly F[], key: (file: F) => K,
  options: { multipart?: boolean; itemLabel?: string } = {}) {
  const wanted = new Set(items.map(identity));
  const available = new Map(files.map(file => [key(file), file]));
  if (wanted.size !== items.length) throw new Error("Import received a duplicate item");
  if (available.size !== files.length) throw new Error("Import received a duplicate file");
  const used = new Map<K, F>();
  function claim(fileKey: K, coverage: readonly I[]) {
    if (!available.has(fileKey)) throw new Error("Import selected an unknown or duplicate file");
    const file = available.get(fileKey)!;
    if (!coverage.length) throw new Error("Import selected a file without an item");
    const keys = coverage.map(identity);
    if (new Set(keys).size !== keys.length || keys.some(id => !wanted.has(id)))
      throw new Error("Import selected an unknown or duplicate " + (options.itemLabel ?? "item"));
    available.delete(fileKey);
    used.set(fileKey, file);
    if (!options.multipart) for (const id of keys) wanted.delete(id);
    return file;
  }
  claim.candidate = (id: K) => available.get(id);
  claim.sources = <P extends { files: readonly F[] }>(parts: readonly P[]) => {
    const sources = parts.map(({ files, ...part }) => ({
      ...part, fileIds: files.map(key).filter(id => used.has(id)),
    }));
    return { sources, unused: sources.find(source => !source.fileIds.length) };
  };
  claim.complete = (rows: readonly { itemId: I; fileIds: readonly K[] }[]) => {
    if (used.size || !exactCoverage([...wanted], rows.map(row => identity(row.itemId))) || rows.some(row => !row.fileIds.length))
      throw new Error("Incomplete or ambiguous item coverage");
    const owners = new Map<K, I[]>();
    for (const { itemId, fileIds } of rows) for (const id of fileIds) {
      const group = owners.get(id) ?? [];
      group.push(itemId);
      owners.set(id, group);
    }
    for (const [id, group] of owners) claim(id, group);
    return rows.map(({ itemId, fileIds }) => ({ itemId, files: fileIds.map(id => used.get(id)!) }));
  };
  return claim;
}
