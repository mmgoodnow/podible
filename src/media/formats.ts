import { familyById as byId, familyByStorage as byStorage, formatJobs, libraryFormats,
  orderedIdentity, orderedJobs, type FamilyAdapter } from "@podible/application/formats";
import { books, bookInput } from "./book-registration";
import { movies, movieInput } from "./movie-registration";
import { series, tvInput } from "./tv-registration";
import { register, requireRegistrationInput, type Inventory } from "./registration";
import type { JobType } from "../app-types";
import { managedRoots } from "./managed-roots";
import { bindEvidence, type CatalogClients, type FamilyRegistration, type ItemFamily, type OrderedEvidence } from "./item-family";

export { managedRoots, rootIds, type RootId } from "./managed-roots";
export { books, movies, series, orderedJobs, type FamilyAdapter, type FamilyRegistration };
export const productionFamilies = Object.freeze([bookInput, movieInput, tvInput] as const);

export function orderedRegistration(input: OrderedEvidence) {
  const { family, position, catalog, rank, assess, coverage, publication, formats } = input;
  const policy = { family, position, catalog, rank, assess, coverage, publication };
  return register(orderedIdentity(family, formats), policy, () => true, bindEvidence(policy, input));
}

type FamilyInput = typeof productionFamilies[number] | ReturnType<typeof orderedRegistration>;
type LinkedFamilies = {
  readonly descriptors: readonly FamilyRegistration[];
  readonly clients?: CatalogClients;
  readonly evidence: { readonly size: number; get(id: string): ItemFamily | undefined };
};

export type FamilyProviders<Result> = {
  [K in FamilyAdapter]: (registration: FamilyRegistration<K>) => Result;
};

export function bindFamily<Result, A extends FamilyAdapter = FamilyAdapter>(
  registration: FamilyRegistration<A>, providers: FamilyProviders<Result>,
): Result {
  requireRegistration(registration);
  const adapter: A = registration.adapter;
  return providers[adapter](registration);
}

const registrations = new WeakSet<object>();

function requireRegistration<R extends { family: string; policy: { family: string } }>(entry: R): R {
  if (!registrations.has(entry) || entry.policy.family !== entry.family)
    throw Error("Unsupported or ambiguous media family");
  return entry;
}

function unique(entries: readonly string[]) {
  const keys = new Set<string>();
  for (const key of entries) {
    if (typeof key !== "string" || !/^[a-zA-Z0-9_.:-]{1,64}$/.test(key) || keys.has(key))
      throw Error("Unsupported or ambiguous media family");
    keys.add(key);
  }
  return keys;
}

export function familyByStorage(key: string, registrations: readonly FamilyRegistration[] = linkedFamilies.descriptors): FamilyRegistration {
  return requireRegistration(byStorage(key, registrations));
}

export function familyById(key: string, registrations: readonly FamilyRegistration[] = linkedFamilies.descriptors): FamilyRegistration {
  return requireRegistration(byId(key, registrations));
}

function complete<T extends object>(value: T, ...methods: (keyof T)[]) {
  if (methods.some(name => typeof value?.[name] !== "function")) throw Error("Missing family binding");
}

function validate({ descriptors, clients, evidence }: LinkedFamilies) {
  // The two namespaces may coincide on one registration, never across two.
  unique(descriptors.flatMap(({ family, storageFamily }) =>
    family === storageFamily ? [family] : [family, storageFamily]));
  unique(descriptors.flatMap(entry => [...entry.formats]));
  for (const input of productionFamilies)
    if (!descriptors.includes(input.descriptor)) throw Error("Missing or mismatched built-in family");
  for (const { family, policy } of descriptors) {
    if (policy.family !== family) throw Error("Mismatched family policy");
    complete(policy, "catalog", "rank", "assess", "coverage", "publication");
  }
  for (const format of libraryFormats) {
    const registration = byStorage(formatJobs[format].rootId, descriptors);
    if (registration.jobs !== formatJobs[format] || !registration.formats.some(name => name === format))
      throw Error("Missing or mismatched format registration");
  }
  if (Boolean(clients) !== Boolean(evidence.size)) throw Error("Catalog policies and clients must be linked together");
  if (!clients) return;
  complete(clients.indexer, "search", "recent", "fetch");
  complete(clients.publisher, "publish", "submitted", "verify", "retract");
  complete(clients.client, "inspect", "ensureAdded", "files", "quiesce", "recheck", "resume", "removeRecord");
  complete(clients.transmission, "readIdentity", "fetcher");
  if (!clients.client.id?.trim() || !clients.root?.trim() || !clients.client.capabilities)
    throw Error("Missing catalog client binding");
  const names = unique(clients.indexer.families);
  if (names.size !== evidence.size) throw Error("Mismatched catalog binding");
  for (const name of names) {
    const provider = evidence.get(name);
    if (!provider || provider.family !== name || provider.sources.family !== name || byId(name, descriptors).adapter !== "ordered")
      throw Error("Mismatched catalog binding");
    complete(provider, "resolve");
    complete(provider.sources, "display", "lookup", "snapshot", "listings", "probe", "inventory", "destination");
  }
}

const installations = new WeakSet<object>();
export function linkFamilies<const T extends readonly FamilyInput[]>(inputs: T, clients?: CatalogClients) {
  const evidence = new Map<string, ItemFamily>();
  // Array.map preserves the order and arity of the statically linked tuple.
  const descriptors = Object.freeze(inputs.map(input => {
    requireRegistrationInput(input);
    const { descriptor, evidence: provider } = input;
    if ((descriptor.adapter === "ordered") !== Boolean(provider))
      throw Error("Missing or mismatched family evidence");
    if (provider) evidence.set(descriptor.family, provider);
    return descriptor;
  })) as { readonly [K in keyof T]: T[K]["descriptor"] };
  const link = Object.freeze({ descriptors, clients, evidence: Object.freeze({
    size: evidence.size, get: (id: string) => evidence.get(id),
  }) });
  validate(link);
  installations.add(link);
  for (const entry of descriptors) registrations.add(entry);
  return link;
}

export function validateFamilies(link: LinkedFamilies) {
  validate(link);
  if (!installations.has(link)) throw Error("Unlinked family configuration");
  return link.descriptors;
}

export const linkedFamilies: LinkedFamilies = linkFamilies(productionFamilies);

// The feed cursor is persisted in format order, not registration order.
export function activeFormats(repo: Inventory, registrations: readonly FamilyRegistration[] = linkedFamilies.descriptors) {
  const enabled = new Set(registrations.filter(entry => entry.active(repo)).flatMap(entry => [...entry.formats]));
  return libraryFormats.filter(format => enabled.has(format));
}

export function acquisitionRoot(kind: JobType, registration: FamilyRegistration, storage?: {contentRoot:string}) {
  const {jobs} = requireRegistration(registration);
  if (kind !== jobs.acquire) return;
  if ("rootId" in jobs) return managedRoots[jobs.rootId].storageRoot;
  if (!storage?.contentRoot) throw Error("Missing registered acquisition storage");
  return () => storage.contentRoot;
}
