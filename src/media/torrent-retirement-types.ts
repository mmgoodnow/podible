import { z } from "zod";
import { removalIntent, removalProofSchema } from "@podible/lifecycle/registration";
import { rootIds } from "./managed-roots";

import type { TvLibrary } from "../tv/publication";
import type { RetirementDaemon, RetirementDaemonSnapshot } from "./torrent-retirement-transmission";

export type TorrentRetirementAdapters = { fence?: TorrentRetirementFence; daemon?: RetirementDaemon | null;
  now?: () => number; readIdentityDigest?: () => string;
  movieLibrary?: Pick<import("../movies/publication").MovieLibrary,"verify">;
  packLibrary?: Pick<TvLibrary, "verify">;
  afterCheckpoint?: (stage: "intent-committed" | "dispatch-committed" | "remove-returned") => Promise<void> };

const digest = z.string().regex(/^[a-f0-9]{64}$/);
const count = z.number().int().nonnegative().safe();
export const retirementPreviewParamsSchema = z.object({
  source: z.enum(["all", "books", "screen"]).default("all"), offset: count.default(0),
  limit: z.number().int().min(1).max(20).default(10),
}).strict();
export const retirementGetParamsSchema = z.object({ operationId: z.string().uuid() }).strict();
export const retirementSampleSchema = z.object({
  observedAt: z.iso.datetime(), actualSeedSeconds: count,
  trackers: z.array(z.object({ key: digest, announcedAt: count })).min(1).max(64),
});
export const retirementEvidenceSchema = z.object({
  bindingKey: digest, bindingDigest: digest, observedAt: z.iso.datetime(),
  trackerSetDigest: digest.nullable(), complete: z.boolean(), actualSeedSeconds: count.nullable(),
  allTrackersExplicitlyUnregistered: z.boolean(), samples: z.array(retirementSampleSchema).max(3),
});
export type RetirementEvidence = z.infer<typeof retirementEvidenceSchema>;
const packRetirementLocatorSchema = z.strictObject({
  targetId: z.number().int().positive().safe(), packVersionId: z.number().int().positive().safe(),
});
export const replacementSchema = z.string().min(1);
const sourceProofSchema = z.strictObject({ anchorDigest: digest, seedSeconds: count });
export const testItemSchema = z.strictObject({ kind: z.enum(["book", "movie", "tv"]), itemId: z.number().int().positive().safe() });
export type TestItem = z.infer<typeof testItemSchema>;
export const retirementIntentSchema = z.object({
  ...removalIntent.shape,
  operationId: z.string().uuid(), source: z.enum(["books", "screen"]),
  bindingKey: digest, bindingDigest: digest, infoHash: z.string().regex(/^[a-f0-9]{40}$/),
  createdAt: z.iso.datetime(), updatedAt: z.iso.datetime(),
  daemonSessionDigest: digest, daemonIdentityDigest: digest, daemonRecordId: z.number().int().positive().safe(),
  proofDigest: digest, consumerRevision: z.string(), configurationDigest: digest,
  removalProof: removalProofSchema.extend({announcedAt:removalProofSchema.shape.announcedAt.max(64)}).optional(),
  reason: z.string(),
  jobId: z.number().int().positive().safe(), executionKey: z.string().min(1),
  testItem: testItemSchema.optional(),
  testSeedSeconds: count.optional(),
  replacement: replacementSchema.optional(),
  withdrawnWork: z.string().min(1).optional(),
  sourceProof: sourceProofSchema.optional(),
  // Only for reconciliation of removals issued by earlier builds.
  packNomination: packRetirementLocatorSchema.optional(),
  packProof: sourceProofSchema.optional(),
});
export type RetirementIntent = z.infer<typeof retirementIntentSchema>;
export const retirementIntentViewSchema = retirementIntentSchema.pick({
  operationId: true, source: true, bindingKey: true, phase: true, createdAt: true, updatedAt: true, reason: true,
}).extend({ recordOnly: z.literal(true), filesDeleted: z.literal(false) });
export const retirementPreviewSchema = z.object({
  automaticConfigured: z.boolean(), recordOnly: z.literal(true), filesDeleted: z.literal(false),
  source: z.enum(["all", "books", "screen"]), offset: count, nextOffset: count.nullable(),
  sourceRows: count.default(0), scannedCount: count.default(0), excludedCount: count.default(0),
  items: z.array(z.object({
    bindingKey: digest, media: z.enum(rootIds), label: z.string(),
    titles: z.array(z.object({ title: z.string(), href: z.string() })).max(3).default([]), technicalLabel: z.string().default(""),
    disposition: z.enum(["candidate", "protected", "unknown", "pending", "complete"]).default("unknown"), explanation: z.string().default(""),
    evidenceQualified: z.boolean(), eligible: z.boolean(), blockers: z.array(z.string()),
  })),
});
export type RetirementIntentView = z.infer<typeof retirementIntentViewSchema>;

export type RetirementBinding = {
  key: string; media: "books" | "movies" | "tv"; label: string; hash: string;
  clientId: string; directory: string; root: string; rootToken: string | null; bindingDigest: string; registered?:{work:string;item:string};
  displaced?: { versionId: string; acquisitionId: string; replacement?: string; withdrawnWork?:string };
};
export type RetirementConsumerSnapshot = {
  completeInventory: boolean; domainBindings: number; activeConsumers: number; activeAcquisitions: number; activePublications: number;
  bindingDigest: string; configurationDigest: string; revision: string;
};
export type RetirementClaim = { id: string; generation: number };
/** Required integration boundary. Every producer/user of this binding must honor the same durable gate. */
export interface TorrentRetirementFence {
  inspect(binding: RetirementBinding): RetirementConsumerSnapshot;
  claim(binding: RetirementBinding, operationId: string, expected: RetirementConsumerSnapshot): RetirementClaim;
  assert(binding: RetirementBinding, operationId: string, claim: RetirementClaim, expected: RetirementConsumerSnapshot): void;
  finish(binding: RetirementBinding, operationId: string, claim: RetirementClaim, outcome: "retired" | "aborted-before-dispatch"): void;
}


export type RegistrationProof = {
  digest: string;
  candidate(snapshot: RetirementDaemonSnapshot): NonNullable<RetirementDaemonSnapshot["record"]>;
  verify(candidate: RetirementDaemonSnapshot, daemon: RetirementDaemon, active: () => void): Promise<string>;
  verifyAnchor(candidate: RetirementDaemonSnapshot, daemon: RetirementDaemon, active: () => void): Promise<string>;
};
