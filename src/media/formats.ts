import { bookFormats, formatJobs, libraryFormats, type LibraryFormat } from "@podible/application/formats";
import { managedRoots, type RootId } from "./managed-roots";
import type { JobType } from "../app-types";
import { bookFamily as book } from "@podible/books/family";
import { movieFamily as movie } from "@podible/movies/family";
import { tvFamily as tv } from "@podible/tv/family";
import type { CatalogClients, ItemFamily } from "./item-family";
import type { ItemPolicy, PolicyEvidence } from "@podible/engine/item";

export { managedRoots, rootIds, type RootId } from "./managed-roots";

type Inventory = {
  catalog: { hasBooks(): boolean };
  movies: { hasTargets(): boolean };
  tv: { hasTargets(): boolean };
};

type Jobs = { feed: JobType; acquire: JobType };
export const catalogJobs = Object.freeze({feed: "torrent_reuse_feed", acquire: "item_lifecycle"} as const satisfies Jobs);

function registration<P extends ItemPolicy<PolicyEvidence>, const B extends {jobs: Jobs}>(policy: P, binding: B) {
  return Object.freeze({family: policy.family, policy, ...binding});
}

// Both book formats share a worker and a root. Poll order, unlike family
// order, is persisted, so always enumerate the installed format vocabulary.
function indexed<P extends ItemPolicy<PolicyEvidence>, F extends LibraryFormat>(
  policy: P, formats: readonly [F, ...F[]], active: (inventory: Inventory) => boolean,
) {
  const jobs = formatJobs[formats[0]] satisfies Jobs & {rootId: RootId};
  if (formats.some(format => formatJobs[format] !== jobs)) throw Error("Mismatched discovery binding");
  return registration(policy, {kind: "indexed", formats: Object.freeze([...formats]), active, jobs});
}

const indexedFamilies = Object.freeze([
  indexed(book, bookFormats, repo => repo.catalog.hasBooks()),
  indexed(movie, ["movie"], repo => repo.movies.hasTargets()),
  indexed(tv, ["tv"], repo => repo.tv.hasTargets()),
] as const);

function unique(entries: readonly string[]) {
  const names = new Set<string>();
  for (const family of entries) {
    if (typeof family !== "string" || !/^[a-zA-Z0-9_.:-]{1,64}$/.test(family) || names.has(family))
      throw Error("Unsupported or ambiguous media family");
    names.add(family);
  }
  return names;
}

export const indexedFormats = Object.freeze(libraryFormats.map(format => {
  const matches = indexedFamilies.filter(entry => entry.formats.some(key => key === format));
  if (matches.length !== 1) throw Error("Missing or duplicate format registration");
  return format;
}));

function complete<T extends object>(value: T, ...methods: (keyof T)[]) {
  if (methods.some(name => typeof value?.[name] !== "function")) throw Error("Missing family binding");
}

function validate({descriptors, clients}: typeof linkedFamilies) {
  unique(descriptors.map(entry => entry.family));
  for (const binding of indexedFamilies)
    if (!descriptors.includes(binding)) throw Error("Missing or mismatched built-in family");
  const catalogs: ItemFamily[] = [];
  for (const {family, policy, jobs, kind} of descriptors) {
    if (policy.family !== family) throw Error("Mismatched family policy");
    complete(policy, "catalog", "rank", "assess", "coverage", "publication");
    if (kind === "catalog") {
      if (jobs !== catalogJobs) throw Error("Mismatched catalog jobs");
      catalogs.push(policy);
    }
  }
  if (Boolean(clients) !== Boolean(catalogs.length)) throw Error("Catalog policies and clients must be linked together");
  if (clients) {
    complete(clients.indexer, "search", "recent", "fetch");
    complete(clients.publisher, "publish", "submitted", "verify", "retract");
    complete(clients.client, "inspect", "ensureAdded", "files", "quiesce", "recheck", "resume", "removeRecord");
    complete(clients.transmission, "readIdentity", "fetcher");
    if (!clients.client.id?.trim() || !clients.root?.trim() || !clients.client.capabilities)
      throw Error("Missing catalog client binding");
    for (const entry of catalogs) {
      complete(entry, "resolve");
      complete(entry.sources, "display", "lookup", "snapshot", "listings", "probe", "inventory", "destination");
    }
    const names = unique(clients.indexer.families);
    if (names.size !== catalogs.length || catalogs.some(entry => !names.has(entry.family) || entry.sources.family !== entry.family))
      throw Error("Mismatched catalog binding");
  }
  return Object.freeze(catalogs);
}

const installations = new WeakSet<object>();
export function linkFamilies(clients?: CatalogClients, ...catalogs: ItemFamily[]) {
  const descriptors = Object.freeze([...indexedFamilies, ...catalogs.map(policy =>
    registration(policy, {kind: "catalog", jobs: catalogJobs}))] as const);
  const link = Object.freeze({descriptors, clients});
  validate(link);
  installations.add(link);
  return link;
}

export function validateFamilies(link: typeof linkedFamilies) {
  const catalogs = validate(link);
  if (!installations.has(link)) throw Error("Unlinked family configuration");
  return catalogs;
}

export const linkedFamilies = linkFamilies();
export const [books, movies, series] = linkedFamilies.descriptors;
export const bookFamily = books.policy, movieFamily = movies.policy, tvFamily = series.policy;

export function activeFormats(repo: Inventory) {
  const enabled = new Set(indexedFamilies.filter(family => family.active(repo)).map(family => family.jobs));
  return indexedFormats.filter(format => enabled.has(formatJobs[format]));
}

export function acquisitionRoot(kind: JobType) {
  for (const {jobs} of indexedFamilies) if (jobs.acquire === kind) return managedRoots[jobs.rootId].storageRoot;
}
