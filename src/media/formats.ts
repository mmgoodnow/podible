import { formatJobs, libraryFormats } from "@podible/application/formats";
import { managedRoots, type RootId } from "./managed-roots";
import type { JobType } from "../app-types";
import { bookFamily as book } from "@podible/books/family";
import { movieFamily as movie } from "@podible/movies/family";
import { tvFamily as tv } from "@podible/tv/family";
import type { CatalogClients, ItemFamily } from "./item-family";
import type { ItemPolicy, PolicyEvidence } from "@podible/engine/item";

export { managedRoots, rootIds, type RootId } from "./managed-roots";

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
