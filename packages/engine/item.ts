import type { CandidateEvidence } from "./rules";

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
  action: "initial" | "upgrade" | "reuse";
  items: (Work["items"][number] & { wanted: boolean; active: string | null; files: FileRecord[] })[];
};

export type Assignments = readonly { itemId: string; fileIds: readonly string[] }[];
export type Inspection = { phase: "release" } | { phase: "imported"; files: readonly FileRecord[] };
export type PolicyEvidence = {
  catalog: unknown;
  rank: unknown;
  assess: unknown;
  coverage: unknown;
  publication: unknown;
};
type ResolvedEvidence = { catalog: Work; rank: void; assess: void; coverage: void; publication: void };

/** All policy calls are synchronous. Evidence can describe domain facts, never
 * effects. The controller owns the item roster, discovery indexes and file IDs. */
export type ItemPolicy<E extends PolicyEvidence = ResolvedEvidence> = {
  family: string;
  catalog(catalogId: string | number, evidence: E["catalog"]): Work;
  rank(scope: ItemScope, offers: readonly Listing[], evidence: E["rank"]): readonly (readonly number[])[];
  assess(item: ItemScope["items"][number], parts: readonly Listing[], inspection: Inspection,
    evidence: E["assess"]): CandidateEvidence;
  coverage(scope: ItemScope, files: readonly FileRecord[], evidence: E["coverage"]): Assignments;
  publication(itemId: string, destinationId: string, evidence: E["publication"]): string;
};

export function itemScope(work: Work, action: ItemScope["action"]): ItemScope {
  return { workId: work.workId, action, items: work.items.map(item => ({
    ...item, wanted: true, active: null, files: [],
  })) };
}

/** Host binding for external catalogs. Resolution is not a policy method. */
export type ItemFamily = ItemPolicy & {
  position?(itemId: string): number;
  resolve(catalogId: string): Promise<Work>;
};
