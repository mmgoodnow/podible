import { z } from "zod";
import type { TorrentClient, TorrentRef, TorrentSnapshot } from "./torrent-client";
import type { Coverage, ItemFamily, ItemScope, Listing, Work } from "@podible/engine/item";
export type { Coverage, FileRecord, ItemFamily, ItemScope, Work } from "@podible/engine/item";

// Only opaque identifiers cross checkpoints. Provider credentials, paths and
// release bodies are never part of the job or supplied by the requesting user.
const key = z.string().trim().min(1).max(512);
export const catalogWork = z.strictObject({
  workId: key, items: z.array(z.strictObject({ id: key, format: key, policyKey: key })).min(1)
    .refine(items => new Set(items.map(item => item.id)).size === items.length, "Duplicate catalog item"),
}) satisfies z.ZodType<Work>;
const transfer = z.strictObject({ id: key, clientId: key, nativeId: key });
export const selection = z.strictObject({
  release: z.strictObject({ id: key, provider: key, externalId: key }) satisfies z.ZodType<Listing>, transfer,
});
export const releaseChoice = z.strictObject({parts:z.tuple([selection]).rest(selection)});
export type ReleaseChoice = z.infer<typeof releaseChoice>;
export function orderedChoice(writer:number, position:number) {
  return {id:"choice:"+writer+":"+position,writer};
}
export const itemCommand = z.strictObject({
  v: z.literal(1), workId: key, id: z.string().uuid(), action: z.enum(["initial","upgrade","reuse","retire"]),
});
export type ItemCommand = z.infer<typeof itemCommand>;
export type Selection = z.infer<typeof selection>;
export type Transfer = Selection["transfer"];

export function familyFor(families: readonly ItemFamily[] | undefined, key: string) {
  const matches = families?.filter(entry => entry.family === key);
  if (matches?.length !== 1) throw new Error("Unsupported or ambiguous media family");
  return matches[0]!;
}

// Retirement needs a session-fenced record and tracker evidence from the
// same daemon read. Neither an infohash nor a normal snapshot is sufficient.
export type RetirementObservation = {
  snapshot: TorrentSnapshot;
  proof: import("@podible/engine/retirement").RemovalProof | null;
  members: readonly {index:number; path:string; size:number}[];
};

/** Read-before-write reconciliation and a stable effect key are both required:
 * the client may have completed an earlier call without acknowledging it. */
export type ItemServices = {
  families: readonly ItemFamily[];
  storage: {contentRoot:string; downloadRoot:string};
  metainfo(selection: Selection): Promise<Uint8Array>;
  discover(scope: ItemScope): Promise<Selection[]>;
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
  readRetirement(ref: TorrentRef): Promise<RetirementObservation | null>;
  // Re-read under the same session, authorize synchronously at dispatch,
  // and remove only the numeric record, never data. No session retry.
  removeRecord(ref: TorrentRef, operationId: string, beforeSend: (fresh: RetirementObservation) => boolean): Promise<void>;
};
