// Keep the feed iteration order stable for workers resuming an existing sync.
export const screenFormats = ["movie", "tv"] as const;
export const bookFormats = ["audio", "ebook"] as const;
export const libraryFormats = [...screenFormats, ...bookFormats] as const;

export type BookFormat = (typeof bookFormats)[number];
export type ScreenFormat = (typeof screenFormats)[number];
export type LibraryFormat = (typeof libraryFormats)[number];

/** One independently fulfillable part of a work, not a request, file or transfer. */
export type LibraryItemRef<Format extends string = string> = Readonly<{ media: Format; id: number }>;

// Format is part of identity: the ebook and audiobook can share a catalog row.
export function itemKey({ media, id }: LibraryItemRef): string {
  return media + ":" + id;
}
