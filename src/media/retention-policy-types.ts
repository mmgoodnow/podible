import type { RemovalResult } from "@podible/lifecycle/evictions";
import { isVideoExtension } from "@podible/video/containers";
import { z } from "zod";

const count = z.number().int().nonnegative().safe();
const id = z.number().int().positive().safe();
export const retentionPolicySchema = z.object({
  minimumFreeBytes: count.default(20 * 1024 ** 3),
}).strict();
export type RetentionPolicy = z.infer<typeof retentionPolicySchema>;
export const DEFAULT_RETENTION_POLICY = retentionPolicySchema.parse({});
export const RETENTION_PRESSURE_INTERVAL_MS = 5 * 60_000;
export const retentionPreviewParamsSchema = z.object({ targetId: id.optional(), afterTargetId: count.optional(), limit: id.max(100).optional() }).strict();
export const retentionEvictParamsSchema = z.object({ targetId: id, expectedRevision: id, reason: z.string().trim().min(1).max(1000) }).strict();
export const retentionEvictResultSchema = z.object({ evictionId: z.string().uuid(), jobId: id }).strict();

export const observedFile = z.object({
  id: z.string(), relativePath: z.string(), presence: z.enum(["present", "missing", "unknown"]),
  ownership: z.enum(["verified-owned", "unknown"]), references: z.enum(["verified-unshared", "shared", "unknown"]),
  physicalId: z.string().nullable(), linkCount: count.nullable(),
  mtimeNs: z.string().nullable(), ctimeNs: z.string().nullable(),
  allocatedBytes: count.nullable(), verifiedReclaimableBytes: count.nullable(),
});
export type ObservedFile = z.infer<typeof observedFile>;
export const seedObligation = z.object({
  id: z.string(), remainingSeedableCopies: count.nullable(), verifiedSecondsSeeded: count.nullable(),
  requiredSecondsSeeded: count.nullable(), otherRequirements: z.literal("unknown"),
});

export const physicalRemovalFile = z.object({
  id: z.string().uuid(), relativePath: z.string().min(1), sizeBytes: count,
  device: z.string().regex(/^\d+$/), inode: z.string().regex(/^\d+$/),
  mtimeNs: z.string().regex(/^\d+$/), ctimeNs: z.string().regex(/^\d+$/),
  allocatedBytes: count, reclaimableBytes: count,
}).strict();
export const retentionFilePlanSchema = physicalRemovalFile.refine((file) => {
  const extension = file.relativePath.slice(file.relativePath.lastIndexOf("."));
  return isVideoExtension(extension) && file.relativePath === `files/${file.id.slice(0, 2)}/${file.id}${extension}`;
});
export const retentionEvictionPlanSchema = z.object({
  id: z.string().uuid(), targetId: id, mode: z.enum(["operator", "pressure"]), reason: z.string().trim().min(1).max(1000),
  expectedRevision: count, expectedTargetRevision: count, activeVersionId: id,
  intentRevision: id, targetRevision: id,
  settingsHash: z.string().regex(/^[a-f0-9]{64}$/), contentId: z.string().uuid(), device: z.string().regex(/^\d+$/),
  files: z.array(retentionFilePlanSchema).min(1).max(1000), createdAt: z.string().datetime(),
}).strict();
export type RetentionEvictionPlan = z.infer<typeof retentionEvictionPlanSchema>;
export type RetentionFilePlan = z.infer<typeof retentionFilePlanSchema>;
export type RetentionEviction = {
  id: string; jobId: number; plan: RetentionEvictionPlan; finishedAt: string | null; result: RemovalResult | null;
};
export type RetentionDisk = z.infer<typeof retentionDiskSchema>;
export const retentionDiskSchema = z.object({
  state: z.enum(["known", "unknown"]), filesystem: z.string().nullable(), device: z.string().nullable(),
  totalBytes: count.nullable(), availableBytes: count.nullable(), observedAt: z.string().datetime(), reason: z.string(),
}).strict();
export const retentionPreviewSchema = z.object({
  mode: z.literal("pressure-preview"), disk: retentionDiskSchema, pressure: z.boolean().nullable(),
  candidates: z.array(z.object({
    targetId: id, title: z.string(), eligible: z.boolean(), blockers: z.array(z.string()),
    expectedRevision: count.nullable(), expectedTargetRevision: count, reclaimableBytes: count.nullable(),
    playCount: count.nullable(), lastViewedAt: z.string().nullable(),
  }).strict()), nextAfterTargetId: id.nullable(),
}).strict();
