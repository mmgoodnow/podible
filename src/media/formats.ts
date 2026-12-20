import { formatJobs, libraryFormats } from "@podible/application/formats";
import type { AppSettings, JobType } from "../app-types";
import { bookFamily as book } from "@podible/books/family";
import { movieFamily as movie } from "@podible/movies/family";
import { tvFamily as tv } from "@podible/tv/family";
import type { CatalogClients, ItemFamily } from "./item-family";
import type { ItemPolicy, PolicyEvidence } from "@podible/engine/item";

const builtins = [book,movie,tv] as const satisfies readonly ItemPolicy<PolicyEvidence>[];

export function linkFamilies(clients?:CatalogClients,...catalogs:ItemFamily[]) {
  if (!!clients !== !!catalogs.length) throw Error("Catalog policies and clients must be linked together");
  const descriptors = [...builtins,...catalogs] as const;
  const names = new Set<string>();
  for (const {family} of descriptors) {
    if (!family.trim() || names.has(family)) throw Error("Unsupported or ambiguous media family");
    names.add(family);
  }
  return {descriptors,clients};
}

export const linkedFamilies = linkFamilies();
export const [bookFamily,movieFamily,tvFamily] = linkedFamilies.descriptors;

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

const families = new Set(Object.values(formatJobs) satisfies { feed: JobType; acquire: JobType; rootId: RootId }[]);
const hasItems: Record<RootId, (repo: Inventory) => boolean> = {
  books: repo => repo.catalog.hasBooks(),
  movies: repo => repo.movies.hasTargets(),
  tv: repo => repo.tv.hasTargets(),
};

export function activeFormats(repo: Inventory) {
  const enabled = new Set([...families].filter(family => hasItems[family.rootId](repo)));
  return libraryFormats.filter(format => enabled.has(formatJobs[format]));
}

export function acquisitionRoot(kind: JobType) {
  for (const family of families) if (family.acquire === kind) return managedRoots[family.rootId].storageRoot;
}
