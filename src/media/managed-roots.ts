import type { AppSettings } from "@podible/application/settings-schema";

// Root IDs and labels are part of existing torrent ownership records.
export const managedRoots = {
  books: { label: "Podible Books", storageRoot: (settings: AppSettings) => settings.libraryRoot, layout: "library" },
  movies: { label: "Podible Movies", storageRoot: (settings: AppSettings) => settings.movies.managedRoot, layout: "objects" },
  tv: { label: "Podible TV", storageRoot: (settings: AppSettings) => settings.tv.managedRoot, layout: "objects" },
} as const;
export type RootId = keyof typeof managedRoots;
export const rootIds = Object.freeze(Object.keys(managedRoots) as RootId[]);
