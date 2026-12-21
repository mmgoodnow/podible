import { z } from "zod";
import { queuedSelection } from "../media/book-selection";

import { defineMethod, defineRouter } from "./framework";
import {
  assetRowSchema,
  bookSeriesMembershipSchema,
  emptyParamsSchema,
  jobIdResultSchema,
  libraryBookWithPlaybackSchema,
  limitSchema,
  mediaSchema,
  mediaSelectionSchema,
  optionalBooleanSchema,
  optionalPositiveIntArraySchema,
  optionalPositiveIntSchema,
  optionalStringArraySchema,
  optionalStringSchema,
  openLibraryCandidateSchema,
  positiveIntSchema,
  profileSchema,
  nonEmptyStringSchema,
  releaseRowSchema,
} from "./schemas";

const libraryListParamsSchema = emptyParamsSchema.extend({
  limit: limitSchema.optional(), cursor: optionalPositiveIntSchema, q: optionalStringSchema,
});
const libraryPageSchema = z.object({
  items: z.array(libraryBookWithPlaybackSchema), nextCursor: positiveIntSchema.optional(),
});
const family = z.string().regex(/^[a-zA-Z0-9_.:-]{1,64}$/);
const identity = z.string().min(1).max(512);
export const catalogSelection = z.strictObject({ family, limit: limitSchema.optional(), cursor: optionalPositiveIntSchema });
const catalogItem = z.strictObject({
  workId: identity, itemId: identity, title: z.string(), itemTitle: z.string(), position: z.number().int().nonnegative(),
  requestedByMe: z.boolean(), requestIds: z.array(identity), ready: z.boolean(), files: z.array(z.number().int().positive()),
});
const catalogDetail = z.strictObject({ family, catalog: z.array(catalogItem) });
export const catalogPage = catalogDetail.extend({ nextCursor: positiveIntSchema.optional() });

const releaseSearchResultSchema = z.object({
  index: z.number().int().nonnegative(),
  title: z.string(),
  provider: z.string(),
  mediaType: mediaSchema,
  sizeBytes: z.number().int().nullable(),
  guid: z.string().nullable(),
  infoHash: z.string().nullable(),
  seeders: z.number().int().nullable(),
  leechers: z.number().int().nullable(),
});
const releaseSearchIndexSchema = z.coerce.number().int().nonnegative();

export const libraryRouter = defineRouter({
  bootstrap: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Read the authenticated actor and first Library page in one request.",
    paramsSchema: libraryListParamsSchema.omit({ cursor: true }).strict(),
    resultSchema: profileSchema.and(z.object({ q: z.string(), library: libraryPageSchema })),
  }),
  list: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List books or browse a registered family's published items.",
    paramsSchema: z.union([libraryListParamsSchema.strict(), catalogSelection]),
    resultSchema: z.union([libraryPageSchema.strict(), catalogPage.extend({ items: libraryPageSchema.shape.items.length(0) })]),
  }),

  get: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Get a book with releases and assets, or a registered work or item.",
    paramsSchema: z.union([
      z.strictObject({ bookId: positiveIntSchema }),
      z.strictObject({ family, workId: identity, itemId: identity.optional() }),
    ]),
    resultSchema: z.union([z.object({
      book: libraryBookWithPlaybackSchema,
      requestedByMe: z.boolean(),
      releases: z.array(releaseRowSchema),
      assets: z.array(assetRowSchema),
    }), catalogDetail]),
  }),

  series: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List local and Open Library books in a series.",
    paramsSchema: emptyParamsSchema
      .extend({
        seriesKey: optionalStringSchema,
        seriesName: optionalStringSchema,
        limit: limitSchema.optional(),
      })
      .refine((value) => Boolean(value.seriesKey?.trim() || value.seriesName?.trim()), {
        message: "seriesKey or seriesName is required",
      }),
    resultSchema: z.object({
      series: bookSeriesMembershipSchema,
      libraryBooks: z.array(libraryBookWithPlaybackSchema),
      openLibraryBooks: z.array(openLibraryCandidateSchema),
    }),
  }),

  author: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List local and Open Library books by an author.",
    paramsSchema: emptyParamsSchema.extend({
      authorName: nonEmptyStringSchema,
      limit: limitSchema.optional(),
    }),
    resultSchema: z.object({
      author: z.string(),
      libraryBooks: z.array(libraryBookWithPlaybackSchema),
      openLibraryBooks: z.array(openLibraryCandidateSchema),
    }),
  }),

  inProgress: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List non-terminal LibraryBook rows (optionally filtered by bookIds).",
    paramsSchema: emptyParamsSchema.extend({
      bookIds: optionalPositiveIntArraySchema,
    }),
    resultSchema: z.object({
      items: z.array(libraryBookWithPlaybackSchema),
    }),
  }),

  create: defineMethod({
    auth: "user",
    summary: "Create a book from an Open Library work key and queue auto-acquire.",
    paramsSchema: emptyParamsSchema.extend({
      openLibraryKey: nonEmptyStringSchema,
    }),
    resultSchema: z.object({
      book: libraryBookWithPlaybackSchema.nullable(),
      acquisition_job_id: positiveIntSchema,
      acquisition_job_ids: z.array(positiveIntSchema),
    }),
  }),

  acquire: defineMethod({
    auth: "user",
    summary: "Queue targeted acquire job for a book/media set.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      media: mediaSelectionSchema.optional(),
      forceAgent: optionalBooleanSchema,
      priorFailure: optionalBooleanSchema,
      rejectedUrls: optionalStringArraySchema,
      rejectedGuids: optionalStringArraySchema,
      rejectedInfoHashes: optionalStringArraySchema,
    }),
    resultSchema: z.object({
      jobId: positiveIntSchema,
      jobIds: z.array(positiveIntSchema),
      media: z.array(mediaSchema),
      forceAgent: z.boolean(),
      priorFailure: z.boolean(),
      rejectedUrls: z.array(z.string()),
      rejectedGuids: z.array(z.string()),
      rejectedInfoHashes: z.array(z.string()),
    }),
  }),

  searchReleases: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Search configured indexers for releases for a library book and persist a short-lived server-side result set.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: mediaSchema,
      query: optionalStringSchema,
      limit: limitSchema.optional(),
    }),
    resultSchema: z.object({
      searchId: z.string(),
      query: z.string(),
      mediaType: mediaSchema,
      expiresAt: z.string(),
      results: z.array(releaseSearchResultSchema),
    }),
  }),

  createManifestationFromSearch: defineMethod({
    auth: "user",
    summary: "Create a new manifestation from ordered releases selected from a persisted library.searchReleases result.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: mediaSchema,
      searchId: nonEmptyStringSchema,
      indexes: z.array(releaseSearchIndexSchema).min(1),
      manifestation: z.object({
        label: optionalStringSchema.nullable(),
        editionNote: optionalStringSchema.nullable(),
      }),
    }),
    resultSchema: queuedSelection,
  }),

  refresh: defineMethod({
    auth: "admin",
    summary: "Queue full library filesystem refresh scan.",
    paramsSchema: emptyParamsSchema,
    resultSchema: jobIdResultSchema,
  }),

  reportImportIssue: defineMethod({
    auth: "user",
    summary: "Report wrong imported file(s), preserve the current edition, and queue async review/reacquire.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: z.enum(["audio", "ebook"]),
      releaseId: optionalPositiveIntSchema,
      manifestationId: optionalPositiveIntSchema,
    }),
    resultSchema: z.object({
      action: z.literal("wrong_file_review_queued"),
      jobId: positiveIntSchema,
      releaseId: positiveIntSchema,
      mediaType: mediaSchema,
      rejectedSourcePathsCount: z.number().int().nonnegative(),
      deletedAssetCount: z.number().int().nonnegative(),
      deletedAssetFileCount: z.number().int().nonnegative(),
      deletedAssetPaths: z.array(z.string()),
    }),
  }),

  rehydrate: defineMethod({
    auth: "admin",
    summary: "Re-run Open Library metadata hydration for one/all books.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: optionalPositiveIntSchema,
    }),
    resultSchema: z.object({
      attempted: z.number().int().nonnegative(),
      updatedBookIds: z.array(positiveIntSchema),
    }),
  }),

  transcriptStatus: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Report transcript state for a book audio manifestation.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      manifestationId: optionalPositiveIntSchema,
    }),
    resultSchema: z.object({
      status: z.enum(["current", "stale", "pending", "running", "failed", "missing_audio", "missing_config"]),
      fingerprint: z.string().nullable(),
      currentFingerprint: z.string().nullable(),
      jobId: positiveIntSchema.nullable(),
      error: z.string().nullable(),
    }),
  }),

  requestTranscription: defineMethod({
    auth: "user",
    summary: "Pull-trigger transcription for a book audio manifestation. Idempotent unless force is true; returns current status.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      manifestationId: optionalPositiveIntSchema,
      force: optionalBooleanSchema,
    }),
    resultSchema: z.object({
      status: z.enum(["current", "stale", "pending", "running", "failed", "missing_audio", "missing_config"]),
      fingerprint: z.string().nullable(),
      currentFingerprint: z.string().nullable(),
      jobId: positiveIntSchema.nullable(),
      error: z.string().nullable(),
    }),
  }),

  withdraw: defineMethod({
    auth: "user",
    summary: "Withdraw only your own request. Keep library files and other requests.",
    paramsSchema: emptyParamsSchema.extend({ bookId: positiveIntSchema }),
    resultSchema: z.object({ withdrawn: z.boolean() }),
  }),

  delete: defineMethod({
    auth: "admin",
    summary: "Remove a book and queue view reconciliation without reclaiming its files.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
    }),
    resultSchema: z.object({
      deletedBookId: positiveIntSchema,
      deletedAssetFileCount: z.number().int().nonnegative(),
      deletedAssetPaths: z.array(z.string()),
      deletedTranscriptFileCount: z.number().int().nonnegative(),
      deletedTranscriptPaths: z.array(z.string()),
      deletedCoverPath: z.string().nullable(),
    }),
  }),
});

export const releasesRouter = defineRouter({
  list: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List releases for a book.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
    }),
    resultSchema: z.object({
      releases: z.array(releaseRowSchema),
    }),
  }),
});
