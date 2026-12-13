/** One independently fulfillable part of a work, not a request, file or transfer. */
export type LibraryItemRef = Readonly<{ media: string; id: number }>;

// Format is part of identity: the ebook and audiobook can share a catalog row.
export function itemKey({ media, id }: LibraryItemRef): string {
  return media + ":" + id;
}
