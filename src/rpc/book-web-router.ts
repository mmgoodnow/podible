import { z } from "zod";
import { performanceFields, audioEditionSchema, audioEditionStatusSchema } from "../library/audio-editions";
import { defineMethod, defineRouter, adminQuery, userMutation, userQuery } from "./framework";
import { positiveIntSchema } from "./schemas";

const bookParams = z.object({ bookId: z.number().int().positive() });
const analysisSchema = z.object({
  status: z.string(),
  source: z.string(),
  algorithmVersion: z.string(),
  resolvedBoundaries: z.number(),
  totalBoundaries: z.number(),
  hasChapters: z.boolean(),
  error: z.string().nullable(),
  curationStatus: z.string().nullable(),
  budget: z.string().nullable(),
  unresolvedCount: z.number(),
  unresolvedNodes: z.array(z.object({
    title: z.string(),
    failureKind: z.string(),
    expectedStartTime: z.number().nullable(),
    errors: z.array(z.string()),
  })),
  eventLogPath: z.string().nullable(),
  traceDir: z.string().nullable(),
});

export const bookWebRouter = defineRouter({
  audioEditionRequests: defineMethod(userQuery, "Read safe acquisition status for the supported audiobook performances.",
    bookParams.extend(performanceFields).strict(),
    z.object({ enabled: z.boolean(), requests: z.array(audioEditionStatusSchema) })
  ),
  requestAudioEdition: defineMethod(userMutation,
    "Request a specific audiobook performance without replacing current playback.",
    bookParams.extend({ edition: audioEditionSchema,...performanceFields }).strict(),
    audioEditionStatusSchema
  ),
  diagnostics: defineMethod(adminQuery, "Inspect a book's manifestation tree and bounded curation diagnostics.",
    bookParams,
    z.object({
      manifestations: z.array(z.object({
        id: positiveIntSchema,
        kind: z.enum(["audio", "ebook"]),
        label: z.string().nullable(),
        editionNote: z.string().nullable(),
        selectionNote: z.string().nullable(),
        language: z.string().nullable(),
        durationMs: z.number().nullable(),
        sizeBytes: z.number(),
        preferredScore: z.number(),
        analysis: analysisSchema.nullable(),
        containers: z.array(z.object({
          id: positiveIntSchema,
          kind: z.string(),
          mimeType: z.string(),
          sequence: z.number(),
          importNote: z.string().nullable(),
          release: z.object({
            id: positiveIntSchema,
            title: z.string(),
            provider: z.string(),
            status: z.string(),
          }).nullable(),
          files: z.array(z.object({
            id: positiveIntSchema,
            path: z.string(),
            sourcePath: z.string().nullable(),
            sizeBytes: z.number(),
            durationMs: z.number(),
          })),
        })),
      })),
    })
  ),
  activity: defineMethod(userQuery, "Show book acquisition progress without exposing provider credentials or logs.",
    bookParams,
    z.object({
      activeAcquisition: z.boolean(),
      watchDownload: z.boolean(),
      jobs: z.array(
        z.object({
          id: positiveIntSchema,
          type: z.string(),
          status: z.enum([
            "queued",
            "running",
            "succeeded",
            "failed",
            "cancelled",
          ]),
          state: z.enum([
            "waiting_provider",
            "scheduled",
            "needs_attention",
            "failed",
            "queued",
            "running",
            "succeeded",
            "cancelled",
          ]),
          message: z.string(),
          nextRunAt: z.string().nullable(),
          updatedAt: z.string(),
        }),
      ),
    })
  ),
  editions: defineMethod(userQuery, "List downloadable ebook editions with server-owned media URLs.",
    bookParams,
    z.object({
      audio: z.array(
        z.object({
          manifestationId: positiveIntSchema,
          releaseIds: z.array(positiveIntSchema),
        }),
      ),
      ebooks: z.array(
        z.object({
          assetId: positiveIntSchema,
          manifestationId: positiveIntSchema.nullable(),
          releaseId: positiveIntSchema.nullable(),
          label: z.string(),
          editionNote: z.string().nullable(),
          mimeType: z.string(),
          sizeBytes: z.number(),
          downloadUrl: z.string(),
        }),
      ),
    })
  ),
  chapters: defineMethod(userQuery, "Preview chapters for an audio edition belonging to this book.",
    bookParams.extend({
      manifestationId: z.number().int().positive(),
    }),
    z.object({
      chapters: z.array(z.object({ startTime: z.number(), title: z.string() })),
    })
  ),
});
