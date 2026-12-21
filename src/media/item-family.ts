import type { DaemonBinding, RetirementDaemon, transmissionRetirementDaemon } from "./torrent-retirement-transmission";
import type { Selection } from "@podible/application/item-command";
import type { TorrentClient } from "./torrent-client";
import type { Coverage, FileRecord, Inspection, ItemPolicy, PolicyEvidence, ItemScope, Listing, Work } from "@podible/engine/item";

export type CatalogDisplay = {
  readonly family: string;
  display(workId: string, itemId: string): { title: string; itemTitle: string; position: number } | null;
};

// Check each integration against its concrete policy before heterogeneous
// descriptors enter the registry. Only observations cross into the policy.
export function catalogDescriptor<P extends ItemPolicy<PolicyEvidence>>(policy:P, sources:CatalogDisplay & {
  lookup(id:string):Promise<Parameters<P["catalog"]>[1]>;
  snapshot(work:Work):Parameters<P["catalog"]>[1];
  listings(offers:readonly Listing[]):Parameters<P["rank"]>[2];
  probe(current:readonly FileRecord[], parts:readonly Listing[], inspection:Inspection):Parameters<P["assess"]>[3];
  inventory(files:readonly FileRecord[]):Parameters<P["coverage"]>[2];
  destination(itemId:string):Parameters<P["publication"]>[2];
}) {
  if (policy.family !== sources.family) throw Error("Mismatched catalog binding");
  const descriptor = {
    ...policy, sources,
    async resolve(id:string):Promise<Work> {
      return this.catalog(id,await sources.lookup(id));
    },
  };
  Object.defineProperty(descriptor, "family", { writable: false, configurable: false });
  return descriptor;
}
export type ItemFamily = ReturnType<typeof catalogDescriptor>;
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
  families: readonly ItemFamily[];
  displays: readonly CatalogDisplay[];
  storage: {contentRoot:string; downloadRoot:string};
  metainfo(selection: Selection): Promise<Uint8Array>;
  discover(scope: ItemScope): Promise<Selection[]>;
  recent(family:string):Promise<readonly {workId:string;offers:Selection[]}[]>;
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
