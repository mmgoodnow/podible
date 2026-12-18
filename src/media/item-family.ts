import { z } from "zod";
import type { TransferObservation } from "@podible/engine/observation";
import type { CandidateEvidence } from "@podible/engine/rules";

// Only opaque identifiers cross checkpoints. Provider credentials, paths and
// release bodies are never part of the job or supplied by the requesting user.
const key = z.string().trim().min(1).max(512);
export const catalogWork = z.strictObject({
  workId: key, items: z.array(z.strictObject({ id: key, format: key, policyKey: key })).min(1)
    .refine(items => new Set(items.map(item => item.id)).size === items.length, "Duplicate catalog item"),
});
const transfer = z.strictObject({ id: key, clientId: key, nativeId: key });
export const selection = z.strictObject({
  release: z.strictObject({ id: key, provider: key, externalId: key }), transfer,
});
export const releaseChoice = selection.extend({additional:selection.array().min(1).optional()});
export type ReleaseChoice = z.infer<typeof releaseChoice>;
export function choiceParts({release,transfer,additional}: ReleaseChoice): Selection[] {
  return [{release,transfer}, ...additional ?? []];
}
export function orderedChoice(writer:number, position:number) {
  return {id:"choice:"+writer+":"+position,writer};
}
export const itemCommand = z.strictObject({
  v: z.literal(1), workId: key, id: z.string().uuid(), action: z.enum(["initial","upgrade","reuse","retire"]),
});
export type ItemCommand = z.infer<typeof itemCommand>;
export type Work = z.infer<typeof catalogWork>;
export type Selection = z.infer<typeof selection>;
export type Transfer = Selection["transfer"];
export type FileRecord = { id: string; path: string; sizeBytes: number };
export type Coverage = { itemId: string; files: FileRecord[] }[];
export type ItemScope = {
  workId: string;
  action: Exclude<ItemCommand["action"],"retire">;
  items: { id: string; format: string; policyKey: string; wanted: boolean; active: string | null; files: FileRecord[] }[];
};

/** Family code interprets catalog and release facts, never jobs or database state. */
export type ItemFamily = {
  family: string;
  /** Stable catalog position within a work, independent of request or file order. */
  position?(itemId:string):number;
  resolve(catalogId: string): Promise<Work>;
  rank(scope: ItemScope, offers: readonly Selection[]): readonly (Selection | readonly Selection[])[];
  assess(item: ItemScope["items"][number], choice: ReleaseChoice, evidence:
    { phase: "release" } | { phase: "imported"; files: readonly FileRecord[] }): CandidateEvidence;
  coverage(scope: ItemScope, files: readonly FileRecord[]): readonly { itemId: string; fileIds: readonly string[] }[];
};

export function familyFor(families: readonly ItemFamily[] | undefined, key: string) {
  const matches = families?.filter(entry => entry.family === key);
  if (matches?.length !== 1) throw new Error("Unsupported or ambiguous media family");
  return matches[0]!;
}

export type Registration = TransferObservation & {
  transfer: Transfer; owned: boolean; seedOnly: boolean;
  files: FileRecord[]; seedSeconds: number | null;
  // Stable only for this exact client session and record. No raw credentials.
  registrationDigest: string;
  // Null if current tracker health cannot be established.
  trackerSetDigest: string | null;
  announcedAt: number[];
};

/** Read-before-write reconciliation and a stable effect key are both required:
 * the client may have completed an earlier call without acknowledging it. */
export type ItemServices = {
  families: readonly ItemFamily[];
  discover(scope: ItemScope): Promise<Selection[]>;
  // Null means definitely absent. Throw if the client cannot confirm.
  observe(transfer: Transfer): Promise<Registration | null>;
  // One consistent client snapshot, in the requested order. Never combine
  // independent reads as proof of a complete group. Throw if unsupported.
  observeGroup(transfers: readonly Transfer[]): Promise<readonly (Registration | null)[]>;
  register(selection: Selection, intent: { key: string; mode: "download" } |
    { key: string; mode: "seed-only"; files: readonly FileRecord[] }): Promise<void>;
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
  // Re-read the exact record, then call beforeSend synchronously at dispatch.
  // A false result forbids removal. Never silently retry against a new instance.
  removeRecord(transfer: Transfer, operationId: string, beforeSend: (fresh: Registration) => boolean): Promise<void>;
};
