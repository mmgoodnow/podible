import { z } from "zod";
import { decisionSummary, historyLimit } from "@podible/application/decision-summary";
import { machineId, serverSchema } from "../application/plex-selection";
import { waitingPackSchema } from "../tv/decision";
import { feedGapDiagnosticsSchema } from "../media/feed-gap";
import { copyDispatchId } from "../media/reuse-history";
import { reviewInput, reviewOutput, scanInput, confirmInput } from "../media/library-intake";
import { migrationPlanParams, migrationPlanSchema, migrationPreviewParams, migrationPreviewSchema } from "../application/admin-migration";
import { rehearsalAdvanceInput, rehearsalInput, rehearsalStatusResult } from "../application/admin-rehearsal";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";

const empty = z.object({}).strict();
const id = z.number().int().positive().safe();
const count = z.number().int().nonnegative().safe();
const safeErrorSchema = z.object({ code: z.string(), message: z.string() });
export const adminWebUsersSchema = z.object({ users: z.array(z.object({
  id, provider: z.string(), username: z.string(), displayName: z.string().nullable(), isAdmin: z.boolean(),
  createdAt: z.string(), updatedAt: z.string(),
})) });
export const adminWebPlexServersSchema = z.object({
  authMode: z.literal("plex"), ownerTokenConfigured: z.boolean(), ownerTokenExpired: z.boolean().nullable(),
  selectedMachineId: z.string().nullable(), servers: z.array(serverSchema),
  source: z.enum(["fresh", "cache", "stale-cache", "not-configured", "unavailable"]),
  fetchedAt: z.string().nullable(), error: z.string().nullable(),
});
const decisionsSchema = z.array(decisionSummary).max(historyLimit).optional();
export const adminWebJobSchema = z.object({
  id, type: z.string(), status: z.enum(["queued", "running", "succeeded", "failed", "cancelled"]),
  bookId: id.nullable(), releaseId: id.nullable(), attempts: count, maxAttempts: count,
  nextWakeAt: z.string().nullable(), error: safeErrorSchema.nullable(),
  decisions: decisionsSchema,
  recovery: z.enum(["running", "automatic-retry", "scheduled-wake", "queued", "manual-retry", "cancelled", "complete", "unknown"]),
});
const workSchema = z.object({
  key: z.string(), title: z.string(), media: z.enum(["book", "movie", "tv", "system"]),
  targetId: id.nullable(), href: z.string().nullable(), stage: z.string().nullable(), job: adminWebJobSchema,
  scope: z.string().nullable().optional(),
  waitingPack: waitingPackSchema.optional(),
});
const incidentSchema = z.object({
  copyDispatchId: copyDispatchId.optional(),
  decisions: decisionsSchema,
  key: z.string(), title: z.string(), detail: z.string(), code: z.string(), jobId: id.nullable(), href: z.string().nullable(),
  recovery: adminWebJobSchema.shape.recovery, nextWakeAt: z.string().nullable(),
});
export const adminWebOpsSchema = z.object({
  observedAt: z.string(), summary: z.object({ activeAcquisitions: count, downloads: count, incidents: count, waiting: count, nextWakeAt: z.string().nullable() }),
  activeAcquisitions: z.array(workSchema),
  recentStops: z.array(workSchema.pick({title:true,href:true,job:true})).max(10).optional(),
  downloads: z.array(workSchema.extend({
    torrentId: id.optional(),
    bytesDone: count.nullable(), sizeBytes: count.nullable(), bytesPerSecond: count.nullable(),
    observedAt: z.string().nullable(), telemetry: z.enum(["live", "recorded", "unknown"]), problem: safeErrorSchema.nullable(),
    state: z.enum(["checking", "download-queued", "downloading", "stopped", "seeding"]).nullable().optional(),
  })),
  incidents: z.array(incidentSchema),
  feeds: z.array(z.object({
    id: z.string(), provider: z.string(), mediaType: z.string(), state: z.enum(["healthy", "cooldown", "unavailable", "unknown"]),
    lastSuccessAt: z.string().nullable(), lastPolledAt: z.string().nullable(), retryAt: z.string().nullable(), nextPollAt: z.string().nullable(),
    error: safeErrorSchema.nullable(), gap: z.boolean(), gapSince: z.string().nullable(),
    gapDiagnostics: feedGapDiagnosticsSchema.nullable(),
  })),
  storage: z.array(z.object({
    media: z.enum(["book", "movie", "tv"]), root: z.string().nullable(),
    capacityState: z.enum(["known", "unknown", "not-configured"]), identityState: z.enum(["verified", "unknown", "mismatch", "not-configured"]),
    totalBytes: count.nullable(), availableBytes: count.nullable(), reason: z.string(),
  })),
  diagnostics: z.object({ recentJobs: z.array(adminWebJobSchema), warnings: z.array(z.string()), truncated: z.boolean() }),
});
export type AdminWebOps = z.infer<typeof adminWebOpsSchema>;

export const adminWebRouter = defineRouter({
  migrationPlan: defineMethod(adminQuery,
    "Compare existing libraries against saved Podible records. Does not change libraries, files or clients.",
    migrationPlanParams, migrationPlanSchema),
  migrationPreview: defineMethod(adminQuery,
    "Preview existing Radarr or Sonarr inventory without importing, acquiring or claiming files.",
    migrationPreviewParams, migrationPreviewSchema),
  migrationRehearsal: defineMethod(adminQuery, "Read the current isolated migration rehearsal.",
    empty, rehearsalStatusResult),
  prepareMigrationRehearsal: defineMethod(adminMutation, "Record a bounded, exact single-title staging manifest.",
    rehearsalInput, rehearsalStatusResult),
  advanceMigrationRehearsal: defineMethod(adminMutation, "Stage or roll back a bounded batch of rehearsal links.",
    rehearsalAdvanceInput, rehearsalStatusResult),
  importReview: defineMethod(adminQuery, "Review protected files and torrents.", reviewInput, reviewOutput),
  importInventory: defineMethod(adminMutation, "Record existing files and torrents without controlling them.",
    scanInput, reviewOutput),
  confirmImport: defineMethod(adminMutation, "Associate a protected file with a library item.",
    confirmInput, reviewOutput),
  users: defineMethod(adminQuery, "Read user account metadata, never sessions or credentials.",
    empty, adminWebUsersSchema),
  plexServers: defineMethod(adminQuery, "Read Plex access-control server metadata with token-scoped cache freshness.",
    empty, adminWebPlexServersSchema),
  selectPlexServer: defineMethod(adminMutation,
    "Select an exact freshly verified Plex server without replacing other settings.",
    z.object({ machineId }).strict(), z.object({ selectedMachineId: z.string() })),
  ops: defineMethod(adminQuery,
    "Read active media work, genuine failures, provider cooldowns, and verified/unknown storage facts.",
    z.object({ includeJobs: z.boolean().default(false) }).strict(), adminWebOpsSchema),
  retryCopyDispatch: defineMethod(adminMutation, "Explain how to replace a retired release check with a backfill.",
    z.object({ id: copyDispatchId }).strict(), z.object({ queued: z.literal(true) })),
  refresh: defineMethod(adminMutation, "Queue one bounded full-library refresh through the existing transactional outbox.",
    empty, z.object({ jobId: id, shared: z.boolean() })),
});
