import type { DaemonBinding, RetirementDaemon, transmissionRetirementDaemon } from "./torrent-retirement-transmission";
import { z } from "zod";
import { reuseDigest } from "./reuse-plan";
import type { TorrentClient } from "./torrent-client";
import type { Coverage, FileRecord, Inspection, ItemPolicy, PolicyEvidence, ItemScope, Listing, Work } from "@podible/engine/item";
export type { Coverage, FileRecord, ItemPolicy, ItemScope, Work } from "@podible/engine/item";

// Only opaque identifiers cross checkpoints. Provider credentials, paths and
// release bodies are never part of the job or supplied by the requesting user.
const key = z.string().trim().min(1).max(512);
export const catalogWork = z.strictObject({
  workId: key, items: z.array(z.strictObject({ id: key, format: key, policyKey: key })).min(1)
    .refine(items => new Set(items.map(item => item.id)).size === items.length, "Duplicate catalog item"),
}) satisfies z.ZodType<Work>;
const transfer = z.strictObject({ id: key, clientId: key, nativeId: key });
export const itemOffer = z.strictObject({
  release: z.strictObject({ id: key, provider: key, externalId: key }) satisfies z.ZodType<Listing>, transfer,
});
export const selection = itemOffer.extend({matchingCopies:itemOffer.array().max(2000).optional()});
export const releaseChoice = z.strictObject({parts:z.tuple([itemOffer]).rest(itemOffer)});
export type ReleaseChoice = z.infer<typeof releaseChoice>;
export function orderedChoice(writer:number, position:number) {
  return {id:"choice:"+writer+":"+position,writer};
}
export const feedSource = z.strictObject({
  family:key, releaseIds:z.array(z.number().int().positive()).min(1).max(2000),
});
export const itemCommand = z.strictObject({
  v: z.literal(1), workId: key, id: z.string().uuid(), action: z.enum(["initial","upgrade","retire"]),
  feed:feedSource.optional(),
}).refine(command=>!command.feed || command.action==="initial");
export type ItemCommand = z.infer<typeof itemCommand>;
export function itemJobKey(id:string,feed?:ItemCommand["feed"]) {
  return "item-job:"+id+(feed ? ":"+reuseDigest(feed) : "");
}
export type Selection = z.infer<typeof selection>;
export type Transfer = Selection["transfer"];

// Check each integration against its concrete policy before heterogeneous
// descriptors enter the registry. Only observations cross into the policy.
export function catalogDescriptor<P extends ItemPolicy<PolicyEvidence>>(policy:P, sources:{
  lookup(id:string):Promise<Parameters<P["catalog"]>[1]>;
  snapshot(work:Work):Parameters<P["catalog"]>[1];
  listings(offers:readonly Listing[]):Parameters<P["rank"]>[2];
  probe(current:readonly FileRecord[], parts:readonly Listing[], inspection:Inspection):Parameters<P["assess"]>[3];
  inventory(files:readonly FileRecord[]):Parameters<P["coverage"]>[2];
  destination(itemId:string):Parameters<P["publication"]>[2];
}) {
  return {
    ...policy, sources,
    async resolve(id:string):Promise<Work> {
      return this.catalog(id,await sources.lookup(id));
    },
  };
}
export type ItemFamily = ReturnType<typeof catalogDescriptor>;
export type CatalogClients = {
  root:string;
  client:TorrentClient;
  transmission:Parameters<typeof transmissionRetirementDaemon>[1];
  indexer:{search:ItemServices["discover"];fetch:ItemServices["metainfo"];recent?:ItemServices["recent"]};
  publisher:Pick<ItemServices,"publish"|"submitted"|"verify"|"retract">;
};

export function familyFor(families: readonly ItemFamily[] | undefined, key: string) {
  const matches = families?.filter(entry => entry.family === key);
  if (matches?.length !== 1) throw new Error("Unsupported or ambiguous media family");
  return matches[0]!;
}

/** Read-before-write reconciliation and a stable effect key are both required:
 * the client may have completed an earlier call without acknowledging it. */
export type ItemServices = {
  families: readonly ItemFamily[];
  storage: {contentRoot:string; downloadRoot:string};
  metainfo(selection: Selection): Promise<Uint8Array>;
  discover(scope: ItemScope): Promise<Selection[]>;
  recent?(family:string):Promise<readonly {workId:string;offers:Selection[]}[]>;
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
