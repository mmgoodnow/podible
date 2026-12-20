import { z } from "zod";
import { rootIds } from "./managed-roots";

import { MINIMUM_SEED_SECONDS } from "@podible/engine/retirement";
export { MINIMUM_SEED_SECONDS };
export const STEWARDSHIP_INTERVAL_MS = 5 * 60_000;
export const stewardshipSourceSchema = z.enum(["books", "screen"]);
export const stewardshipStatusSourceSchema = z.enum(["all", "books", "screen"]);
export const stewardshipStatusParamsSchema = z.object({
  view: z.enum(["attention", "all"]).default("all"),
  source: stewardshipStatusSourceSchema.default("all"), offset: z.number().int().nonnegative().default(0),
  limit: z.number().int().min(1).max(50).default(25),
}).strict();
export const stewardshipCollectParamsSchema = z.object({ operationId: z.string().uuid() }).strict();
export const stewardshipObservationSchema = z.object({
  observedAt: z.iso.datetime(), bindingDigest: z.string().regex(/^[a-f0-9]{64}$/),
  ownership: z.enum(["verified-private-binding", "binding-unverified", "missing-record", "engine-unavailable"]),
  state: z.enum(["seeding", "seed-queued", "downloading", "download-queued", "checking", "paused-complete", "paused-incomplete", "unknown"]),
  complete: z.boolean().nullable(), bytesRemaining: z.number().nonnegative().nullable(),
  daemonError: z.enum(["none", "tracker-warning", "tracker-error", "storage-error", "unknown"]),
  trackerState: z.enum(["healthy", "confirmed-error", "confirmed-unregistered", "unknown"]),
  trackerCount: z.number().int().nonnegative(), trackerErrorCount: z.number().int().nonnegative(),
  trackerUnknownCount: z.number().int().nonnegative(),
  trackerSetDigest: z.string().nullable(), announcementTime: z.number().int().nonnegative().nullable(),
  actualSeedSeconds: z.number().int().nonnegative().nullable(), seedCounterRegressed: z.boolean(),
  seedProtection: z.enum(["protected", "minimum-met", "unknown"]),
  remainingSeedSeconds: z.number().int().nonnegative().nullable(),
  consistentUnregisteredAnnouncements: z.number().int().nonnegative(),
  repeatedUnregistered: z.boolean(), reason: z.string(),
});
export const stewardshipItemSchema = z.object({
  key: z.string(), media: z.enum(rootIds), label: z.string(),
  titles: z.array(z.object({ title: z.string(), href: z.string() })).max(3).default([]), titlesTruncated: z.boolean().default(false),
  technicalLabel: z.string().default(""),
  observation: stewardshipObservationSchema.nullable(), stale: z.boolean(),
  retirementAllowed: z.literal(false), retirementBlockers: z.array(z.string()),
});
export const stewardshipCollectResultSchema = z.object({
  operationId: z.string().uuid(), collectedAt: z.iso.datetime(), source: stewardshipSourceSchema,
  offset: z.number().int().nonnegative(), observedCount: z.number().int().nonnegative(),
  excludedCount: z.number().int().nonnegative(), unavailableReason: z.string().nullable(),
});
export const stewardshipStatusSchema = z.object({
  mode: z.literal("observe-only"), destructiveActionsEnabled: z.literal(false),
  minimumSeedSeconds: z.literal(MINIMUM_SEED_SECONDS), source: stewardshipStatusSourceSchema,
  view: z.enum(["attention", "all"]).default("all"),
  summary: z.object({ scope: z.literal("current-private-bindings"), total: z.number().int().nonnegative(),
    healthy: z.number().int().nonnegative(), attention: z.number().int().nonnegative(), excluded: z.number().int().nonnegative() }).nullable().default(null),
  offset: z.number().int().nonnegative(), sourceRows: z.number().int().nonnegative(),
  scannedCount: z.number().int().nonnegative(), excludedCount: z.number().int().nonnegative(),
  nextOffset: z.number().int().nonnegative().nullable(), engineConfigured: z.boolean(),
  unavailableReason: z.string().nullable(), lastCollection: stewardshipCollectResultSchema.nullable(),
  items: z.array(stewardshipItemSchema),
});
export type StewardshipSource = z.infer<typeof stewardshipSourceSchema>;
export type StewardshipStatusSource = z.infer<typeof stewardshipStatusSourceSchema>;
export type StewardshipObservation = z.infer<typeof stewardshipObservationSchema>;
export type StewardshipStatus = z.infer<typeof stewardshipStatusSchema>;
export type StewardshipCollectResult = z.infer<typeof stewardshipCollectResultSchema>;
export function stewardshipHealth(item: { observation: StewardshipObservation | null; stale: boolean }): "healthy" | "problem" | "unknown" {
  const o = item.observation;
  if (!o || item.stale || o.ownership !== "verified-private-binding") return "unknown";
  if (o.daemonError === "storage-error" || o.trackerState === "confirmed-error" || o.trackerState === "confirmed-unregistered" || o.state === "paused-incomplete") return "problem";
  if (o.daemonError !== "none" || o.trackerState === "unknown" || o.state === "unknown" || o.seedCounterRegressed || o.actualSeedSeconds === null || o.seedProtection === "unknown") return "unknown";
  return "healthy";
}
export type StewardshipPanelApi = {
  status(input: z.input<typeof stewardshipStatusParamsSchema>): Promise<StewardshipStatus>;
  collect(input: z.input<typeof stewardshipCollectParamsSchema>): Promise<StewardshipCollectResult>;
};
