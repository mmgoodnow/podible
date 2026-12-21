import { z } from "zod";
import { defineMethod, defineRouter, adminMutation, adminQuery } from "./framework";
import { emptyParamsSchema } from "./schemas";
import { syncReceipt, syncStatus } from "./job-schemas";
import { feedGapDiagnosticsSchema } from "../media/feed-gap";
import { libraryFormats } from "@podible/application/formats";
import { releasePurposes } from "../media/release-feed-history";
import { decisionSummary } from "@podible/application/decision-summary";

const media = z.enum(libraryFormats);
const positiveInteger = z.number().int().positive();

export const indexerFeedsRouter = defineRouter({
  releases: defineMethod(adminQuery, "List retained releases and their recorded acquisition routing.",
    z.object({
      media: media.optional(),
      pickedOnly: z.boolean().optional(),
      cursor: positiveInteger.optional(),
      limit: positiveInteger.max(100).default(50),
    }).strict(),
    z.object({
      items: z.array(z.object({
        id: positiveInteger,
        title: z.string(),
        provider: z.string(),
        media,
        receivedAt: z.string(),
        actions: z.array(z.object({
          targetKind: media,
          targetId: positiveInteger,
          title: z.string().nullable(),
          href: z.string().nullable(),
          purpose: z.enum(releasePurposes),
          decision: decisionSummary.optional(),
          status: z.enum(["candidate", "picked", "cross-seeded", "not-seeded"]),
          seedOrdinal: z.object({ min: positiveInteger, max: positiveInteger }).nullable(),
        })),
      })),
      nextCursor: positiveInteger.nullable(),
    })
  ),
  status: defineMethod(adminQuery, "Inspect recent-release feed coverage and safe provider health.",
    emptyParamsSchema.strict(),
    z.object({
      configured: z.boolean(),
      intervalMinutes: z.number(),
      lastSync: syncStatus.nullable(),
      lastMatch: syncStatus.nullable(),
      lastBookMatch: syncStatus.nullable(),
      feeds: z.array(
        z.object({
          id: z.string(),
          provider: z.string(),
          mediaType: z.string(),
          lastPolledAt: z.string().nullable(),
          lastSuccessAt: z.string().nullable(),
          error: z.string().nullable(),
          retryAt: z.string().nullable(),
          gapSince: z.string().nullable(),
          gapNote: z.string().nullable(),
          gapDiagnostics: feedGapDiagnosticsSchema.nullable(),
        }),
      ),
    })
  ),
  sync: defineMethod(adminMutation, "Poll configured book and movie RSS feeds without any per-title searches.",
    emptyParamsSchema.strict(), syncReceipt),
});
