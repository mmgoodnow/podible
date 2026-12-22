import type { CandidateEvidence, candidateRejection } from "./rules";

/** One independently fulfillable part of a work, not a request, file or transfer. */
export type LibraryItemRef<Format extends string = string> = Readonly<{ media: Format; id: number }>;

// Format is part of identity: the ebook and audiobook can share a catalog row.
export function itemKey({ media, id }: LibraryItemRef): string {
  return media + ":" + id;
}

export type Work = {
  workId: string;
  items: { id: string; format: string; policyKey: string }[];
};
export type Listing = Readonly<{ id: string; provider: string; externalId: string }>;
export type FileRecord = { id: string; path: string; sizeBytes: number };
export type Coverage = { itemId: string; files: FileRecord[] }[];
export type ItemScope = {
  workId: string;
  readonly action: "initial" | "upgrade" | "recovery" | "reuse";
  items: Readonly<Work["items"][number] & { wanted: boolean; active: string | null; files: FileRecord[] }>[];
};

export type Assignments = readonly { itemId: string; fileIds: readonly string[] }[];
export type Inspection = { phase: "release" } | { phase: "imported"; files: readonly FileRecord[] };

// Independent files may cover several items, but no item can be split across
// independent decisions. Complete groups also allow ordered, multipart items.
export function importedFiles<I extends { id: string }>(input: {
  items: readonly I[];
  coverage: readonly Coverage[number][];
  mode: "complete" | "independent";
  assess(item: I, inspection: Extract<Inspection, { phase: "imported" }>): CandidateEvidence;
  reject?(assessment: CandidateEvidence): ReturnType<typeof candidateRejection>;
}): { files: Set<string> } | { rejection: "coverage" | NonNullable<ReturnType<typeof candidateRejection>> } {
  const rows = new Map(input.coverage.map(row => [row.itemId, row.files]));
  const roster = new Set(input.items.map(item => item.id));
  if (rows.size !== input.coverage.length || roster.size !== input.items.length)
    throw Error("Ambiguous imported item coverage");
  if (input.coverage.some(row => !roster.has(row.itemId))) throw Error("Unknown imported item");
  if (input.mode === "complete" && rows.size !== roster.size) return { rejection: "coverage" };
  const accepted = new Set<string>();
  const denied = new Set<string>();
  for (const item of input.items) {
    const files = rows.get(item.id);
    if (!files) continue;
    if (!files.length || (input.mode === "independent" && files.length !== 1))
      throw Error("Invalid imported file group");
    const facts = input.assess(item, { phase: "imported", files });
    const reason = input.reject?.(facts) ?? (facts.eligibility === "eligible" ? null : "invalid-files");
    if (reason && input.mode === "complete") return { rejection: reason };
    for (const file of files) (reason ? denied : accepted).add(file.id);
  }
  for (const id of denied) accepted.delete(id);
  return accepted.size ? { files: accepted } : { rejection: "invalid-files" };
}

export type PolicyEvidence = {
  catalog: string | number | object;
  rank: object;
  assess: object;
  coverage: object;
  publication: object;
};

/** All policy calls are synchronous. Evidence can describe domain facts, never
 * effects. The controller owns the item roster, discovery indexes and file IDs. */
export type ItemPolicy<E extends PolicyEvidence> = {
  family: string;
  position?(itemId: string): number;
  catalog(catalogId: string | number, evidence: E["catalog"]): Work;
  rank(scope: ItemScope, offers: readonly Listing[], evidence: E["rank"]): readonly (readonly number[])[];
  assess(item: ItemScope["items"][number], parts: readonly Listing[], inspection: Inspection,
    evidence: E["assess"]): CandidateEvidence;
  coverage(scope: ItemScope, files: readonly FileRecord[], evidence: E["coverage"]): Assignments;
  publication(itemId: string, destinationId: string, evidence: E["publication"]): string;
};
