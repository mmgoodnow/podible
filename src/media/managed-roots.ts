export type StorageRoots = {
  libraryRoot: string;
  movies: { managedRoot: string };
  tv: { managedRoot: string };
};

export function storageRoots(settings: StorageRoots): StorageRoots {
  return { libraryRoot: settings.libraryRoot, movies: { managedRoot: settings.movies.managedRoot },
    tv: { managedRoot: settings.tv.managedRoot } };
}

// Root IDs and labels are part of existing torrent ownership records.
export const managedRoots = {
  books: { label: "Podible Books", storageRoot: (settings: StorageRoots) => settings.libraryRoot, layout: "library" },
  movies: { label: "Podible Movies", storageRoot: (settings: StorageRoots) => settings.movies.managedRoot, layout: "objects" },
  tv: { label: "Podible TV", storageRoot: (settings: StorageRoots) => settings.tv.managedRoot, layout: "objects" },
} as const;
export type RootId = keyof typeof managedRoots;
export const rootIds = Object.freeze(Object.keys(managedRoots) as RootId[]);
