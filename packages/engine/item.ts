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

/** Family code interprets catalog and release facts, never jobs or database state. */
export type ItemFamily = {
  family: string;
  /** Stable catalog position within a work, independent of request or file order. */
  position?(itemId:string):number;
  resolve(catalogId: string): Promise<Work>;
  // Each alternative is an ordered list of indexes into the discovery batch.
  rank(scope: ItemScope, offers: readonly Listing[]): readonly (readonly number[])[];
  assess(item: ItemScope["items"][number], parts: readonly Listing[], evidence:
    { phase: "release" } | { phase: "imported"; files: readonly FileRecord[] }): CandidateEvidence;
  coverage(scope: ItemScope, files: readonly FileRecord[]): readonly { itemId: string; fileIds: readonly string[] }[];
};
