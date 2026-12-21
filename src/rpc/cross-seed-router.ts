import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { crossSeedCommandSchema, crossSeedOriginSchema } from "../media/cross-seed-state";
import { confirmedReleaseNukeSchema } from "../media/release-health";
import {
  backfillStartSchema, backfillSummarySchema, backfillStatusParamsSchema, backfillStatusSchema,
} from "../media/cross-seed-backfill";

const outcome = z.object({ kind: z.enum(["seeding", "skipped", "unsupported", "stalled", "incompatible"]), reason: z.string(), at: z.string(),
  planId: z.string().optional(), verification: z.enum(["assumed", "verified"]).optional(),
  torrentId: z.number().optional(), infoHash: z.string().optional(), reusedBytes: z.number().optional(), downloadedBytes: z.number().optional(), totalBytes: z.number().optional(),
  accountingVersion: z.literal(1).optional(), sidecarDownloadBytes: z.number().nonnegative().optional(),
  contentRepairBytes: z.number().nonnegative().optional(), contentFileCount: z.number().int().nonnegative().optional() });
const receipt = z.object({ command: crossSeedCommandSchema, commandHash: z.string(), jobId: z.number(), createdAt: z.string(),
  origin: crossSeedOriginSchema.optional(), outcome: outcome.optional() });

export const crossSeedRouter = defineRouter({
  startBackfill: defineMethod(adminMutation,
    "Explicitly snapshot and search the retained library for cross-seed candidates.",
    backfillStartSchema, backfillSummarySchema),
  backfillStatus: defineMethod(adminQuery,
    "Read paginated cross-seed backfill progress without polling providers or torrents.",
    backfillStatusParamsSchema, backfillStatusSchema),
  backfillLatest: defineMethod(adminQuery, "Read the latest or active explicit cross-seed backfill.",
    z.object({}).strict(), z.object({ backfill: backfillSummarySchema.nullable() })),
  cancelBackfill: defineMethod(adminMutation,
    "Cancel one explicit cross-seed backfill without cancelling its already queued child attempts.",
    z.object({ requestId: z.string().uuid() }).strict(), backfillSummarySchema),
  reportNuked: defineMethod(adminMutation,
    "Record a confirmed release defect and queue replacement without withdrawing the playable version.",
    confirmedReleaseNukeSchema,
    z.object({
      commandHash: z.string(),
      evidence: z.object({ source: z.object({ id: z.number() }).passthrough() }).passthrough(),
      replacements: z.array(z.object({
        targetId: z.number(), acquisitionId: z.number(), jobId: z.number(), shared: z.boolean(),
      })),
      idempotent: z.boolean(),
    })
  ),
  preview: defineMethod(adminQuery,
    "Estimate reuse of one retained release against registered target files. No layout, torrent or library writes.",
    crossSeedCommandSchema,
    z.object({ candidateHash: z.string().optional(), status: z.string(),
      likelyReuseBytes: z.number(), totalBytes: z.number(), reasons: z.array(z.string()), verification: z.string() })
  ),
  create: defineMethod(adminMutation,
    "Queue an optimistic seed-only reuse attempt without bulk hashing or changing Plex selection.",
    crossSeedCommandSchema, receipt),
  status: defineMethod(adminQuery, "Read bounded reuse intents and outcomes; never polls or controls the daemon.",
    z.object({ operationId: z.string().uuid().optional(), limit: z.number().int().min(1).max(100).default(25) }).strict(),
    z.object({ operations: z.array(receipt) })
  ),
});
