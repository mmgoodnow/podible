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
