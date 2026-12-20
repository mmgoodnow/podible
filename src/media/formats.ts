import type { AppSettings, JobType } from "../app-types";
import { bookFamily as book } from "@podible/books/family";
import { movieFamily as movie } from "@podible/movies/family";
import { tvFamily as tv } from "@podible/tv/family";
import type { CatalogClients, CatalogPolicy } from "./item-family";

const localCatalogs = [book,movie,tv] as const;

// Both processes import the same statically linked policies. No descriptor
// owns an external client or loads code based on a request or setting.
export function linkFamilies(clients?:CatalogClients,...catalogs:CatalogPolicy[]) {
  if (!!clients !== !!catalogs.length) throw Error("Catalog policies and clients must be linked together");
  const policies = [...localCatalogs,...catalogs] as const;
  const names = new Set<string>();
  for (const {family} of policies) {
    if (!family.trim() || names.has(family)) throw Error("Unsupported or ambiguous media family");
    names.add(family);
  }
  return {policies,clients};
}

export const linkedFamilies = linkFamilies();
export const [bookFamily,movieFamily,tvFamily] = linkedFamilies.policies;

export function usesExternalCatalog(policy:typeof linkedFamilies.policies[number]):policy is CatalogPolicy {
  return !localCatalogs.some(local => local === policy);
}

type Inventory = {
  catalog: { hasBooks(): boolean };
  movies: { hasTargets(): boolean };
  tv: { hasTargets(): boolean };
};

// Root IDs and labels are part of existing torrent ownership records.
export const managedRoots = {
  books: { label: "Podible Books", storageRoot: (settings: AppSettings) => settings.libraryRoot, layout: "library" },
  movies: { label: "Podible Movies", storageRoot: (settings: AppSettings) => settings.movies.managedRoot, layout: "objects" },
  tv: { label: "Podible TV", storageRoot: (settings: AppSettings) => settings.tv.managedRoot, layout: "objects" },
} as const;
export type RootId = keyof typeof managedRoots;
export const rootIds = Object.freeze(Object.keys(managedRoots) as RootId[]);

type Family = {
  feed: JobType;
  acquire: JobType;
  hasItems(repo: Inventory): boolean;
  rootId: RootId;
};

export const bookFormats = ["audio", "ebook"] as const;
export type BookFormat = typeof bookFormats[number];

// These names are persisted. Both book formats can be acquired in one job.
export const bookJobs = {
  feed: "book_feed_match", acquire: "acquire", import: "import",
  hasItems: repo => repo.catalog.hasBooks(),
  rootId: "books",
} as const satisfies Family & { import: JobType };

// Declaration order is persisted in the feed worker's resume sequence.
export const formatJobs = {
  movie: { feed: "movie_feed_match", acquire: "movie_acquire",
    hasItems: repo => repo.movies.hasTargets(), rootId: "movies" },
  tv: { feed: "tv_feed_match", acquire: "tv_acquire",
    hasItems: repo => repo.tv.hasTargets(), rootId: "tv" },
  audio: bookJobs,
  ebook: bookJobs,
} as const satisfies Record<string, Family>;

export type LibraryFormat = keyof typeof formatJobs;
export const libraryFormats = Object.freeze(Object.keys(formatJobs) as LibraryFormat[]);
const families = new Set(Object.values(formatJobs));

export function activeFormats(repo: Inventory) {
  const enabled = new Set([...families].filter(family => family.hasItems(repo)));
  return libraryFormats.filter(format => enabled.has(formatJobs[format]));
}

export function acquisitionRoot(kind: JobType) {
  for (const family of families) if (family.acquire === kind) return managedRoots[family.rootId].storageRoot;
}
