import type { DaemonBinding, RetirementDaemon, transmissionRetirementDaemon } from "./torrent-retirement-transmission";
import type { Selection } from "@podible/application/item-command";
import type { TorrentClient } from "./torrent-client";
import type { FamilyAdapter, FamilyIdentity } from "@podible/application/formats";
import type { Inventory } from "./registration";
import type { Coverage, ItemScope, Work } from "@podible/engine/item";

// Registrations describe a provider identity. Readers and the engine consume
// plain evidence, never a provider-supplied ranking or coverage function.
export type FamilyRegistration<A extends FamilyAdapter = FamilyAdapter> = {
  [K in A]: FamilyIdentity<K> & {
    readonly identity: FamilyIdentity<K>;
    readonly active: (inventory: Inventory) => boolean;
  }
}[A];

export type CatalogDisplay = {
  readonly family: string;
  display(workId: string, itemId: string): { title: string; itemTitle: string; position: number } | null;
};

// A locator identifies a release, not a catalog work or a request.
export type ItemListing = { title: string; offer: Selection };
type Recent = {
  page(offset: number, limit: number): Promise<{ results: ItemListing[]; count: number; total: number | null }>;
};

type CatalogSource = CatalogDisplay & { lookup(id: string): Promise<Work> };
export type ItemFamily = {
  readonly family: string;
  sources: CatalogSource;
  resolve(id: string): Promise<Work>;
};
export type OrderedEvidence = {
  readonly family: string;
  readonly formats: readonly [string, ...string[]];
  readonly sources: CatalogSource;
};

export function bindEvidence(input: OrderedEvidence): ItemFamily {
  const { family, sources } = input;
  if (sources.family !== family) throw Error("Mismatched catalog binding");
  const provider: ItemFamily = { family, sources, resolve: id => sources.lookup(id) };
  Object.defineProperty(provider, "family", { writable: false, configurable: false });
  return provider;
}

export type CatalogClients = {
  root:string;
  client:TorrentClient;
  transmission:Parameters<typeof transmissionRetirementDaemon>[1];
  indexer:{
    families: readonly string[];
    search:ItemServices["discover"];
    fetch:ItemServices["metainfo"];
    recent:ItemServices["recent"];
  };
  publisher:Pick<ItemServices,"publish"|"submitted"|"verify"|"retract">;
};

export function familyFor<T extends { family: string } = ItemFamily>(families: readonly T[] | undefined, key: string) {
  const matches = families?.filter(entry => entry.family === key);
  if (matches?.length !== 1) throw new Error("Unsupported or ambiguous media family");
  return matches[0]!;
}

/** Read-before-write reconciliation and a stable effect key are both required:
 * the client may have completed an earlier call without acknowledging it. */
export type ItemServices = {
  readonly registrations: readonly FamilyRegistration[];
  families: readonly ItemFamily[];
  displays: readonly CatalogDisplay[];
  storage: {contentRoot:string; downloadRoot:string};
  metainfo(selection: Selection): Promise<Uint8Array>;
  discover(scope: ItemScope): Promise<Selection[]>;
  recent(family: string): Promise<Recent>;
  client: TorrentClient;
  // Idempotent per (version, item): a crash can hide both the acknowledgement
  // and the external effect until the consumer's index catches up.
  publish(version: string, coverage: Coverage): Promise<void>;
  // Remove only these staged bindings. Never remove a file, another version
  // of the item, or another item sharing the same file.
  retract(version: string, itemIds: readonly string[]): Promise<void>;
  // Reconcile interrupted writes at the publisher, not its downstream index.
  // Omission means definitely absent; throw if acceptance is unknown.
  submitted(version: string, itemIds: readonly string[]): Promise<string[]>;
  // Only an explicit indexing delay may wait. Missing or extra IDs are a failed proof.
  verify(version: string, coverage: Coverage): Promise<string[] | "pending">;
  ownershipTag: string;
  retirement: RetirementDaemon<DaemonBinding>;
};
