import { z } from "zod";
import { queuedSelection } from "../media/book-selection";

import { defineMethod, defineRouter, adminMutation, userMutation, userQuery } from "./framework";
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
const bookParams = emptyParamsSchema.extend({ bookId: positiveIntSchema });
const bookMedia = bookParams.extend({ mediaType: mediaSchema });
const transcriptParams = bookParams.extend({ manifestationId: optionalPositiveIntSchema });
const transcriptStatus = z.object({
  status: z.enum(["current", "stale", "pending", "running", "failed", "missing_audio", "missing_config"]),
  fingerprint: z.string().nullable(),
  currentFingerprint: z.string().nullable(),
  jobId: positiveIntSchema.nullable(),
  error: z.string().nullable(),
});

export const libraryRouter = defineRouter({
  bootstrap: defineMethod(userQuery, "Read the authenticated actor and first Library page in one request.",
    libraryListParamsSchema.omit({ cursor: true }).strict(),
    profileSchema.and(z.object({ q: z.string(), library: libraryPageSchema }))
  ),
  list: defineMethod(userQuery, "List books or browse a registered family's published items.",
    z.union([libraryListParamsSchema.strict(), catalogSelection]),
    z.union([libraryPageSchema.strict(), catalogPage.extend({ items: libraryPageSchema.shape.items.length(0) })])
  ),

  get: defineMethod(userQuery, "Get a book with releases and assets, or a registered work or item.",
    z.union([
      z.strictObject({ bookId: positiveIntSchema }),
      z.strictObject({ family, workId: identity, itemId: identity.optional() }),
    ]),
    z.union([z.object({
      book: libraryBookWithPlaybackSchema,
      requestedByMe: z.boolean(),
      releases: z.array(releaseRowSchema),
      assets: z.array(assetRowSchema),
    }), catalogDetail])
  ),

  series: defineMethod(userQuery, "List local and Open Library books in a series.",
    emptyParamsSchema
      .extend({
        seriesKey: optionalStringSchema,
        seriesName: optionalStringSchema,
        limit: limitSchema.optional(),
      })
      .refine((value) => Boolean(value.seriesKey?.trim() || value.seriesName?.trim()), {
        message: "seriesKey or seriesName is required",
      }),
    z.object({
      series: bookSeriesMembershipSchema,
      libraryBooks: z.array(libraryBookWithPlaybackSchema),
      openLibraryBooks: z.array(openLibraryCandidateSchema),
    })
  ),

  author: defineMethod(userQuery, "List local and Open Library books by an author.",
    emptyParamsSchema.extend({
      authorName: nonEmptyStringSchema,
      limit: limitSchema.optional(),
    }),
    z.object({
      author: z.string(),
      libraryBooks: z.array(libraryBookWithPlaybackSchema),
      openLibraryBooks: z.array(openLibraryCandidateSchema),
    })
  ),

  inProgress: defineMethod(userQuery, "List non-terminal LibraryBook rows (optionally filtered by bookIds).",
    emptyParamsSchema.extend({
      bookIds: optionalPositiveIntArraySchema,
    }),
    z.object({
      items: z.array(libraryBookWithPlaybackSchema),
    })
  ),

  create: defineMethod(userMutation, "Create a book from an Open Library work key and queue auto-acquire.",
    emptyParamsSchema.extend({
      openLibraryKey: nonEmptyStringSchema,
    }),
    z.object({
      book: libraryBookWithPlaybackSchema.nullable(),
      acquisition_id: z.string().min(1).nullable(),
      acquisition_ids: z.array(z.string().min(1)),
    })
  ),

  acquire: defineMethod(userMutation, "Queue targeted acquire job for a book/media set.",
    bookParams.extend({
      media: mediaSelectionSchema.optional(),
      forceAgent: optionalBooleanSchema,
      priorFailure: optionalBooleanSchema,
      rejectedUrls: optionalStringArraySchema,
      rejectedGuids: optionalStringArraySchema,
      rejectedInfoHashes: optionalStringArraySchema,
    }),
    z.object({
      acquisitionId: z.string().min(1).nullable(),
      acquisitionIds: z.array(z.string().min(1)),
      media: z.array(mediaSchema),
      forceAgent: z.boolean(),
      priorFailure: z.boolean(),
      rejectedUrls: z.array(z.string()),
      rejectedGuids: z.array(z.string()),
      rejectedInfoHashes: z.array(z.string()),
    })
  ),

  searchReleases: defineMethod(userQuery,
    "Search configured indexers for releases for a library book and persist a short-lived server-side result set.",
    bookMedia.extend({
      query: optionalStringSchema,
      limit: limitSchema.optional(),
    }),
    z.object({
      searchId: z.string(),
      query: z.string(),
      mediaType: mediaSchema,
      expiresAt: z.string(),
      results: z.array(releaseSearchResultSchema),
    })
  ),

  createManifestationFromSearch: defineMethod(userMutation,
    "Create a new manifestation from ordered releases selected from a persisted library.searchReleases result.",
    bookMedia.extend({
      searchId: nonEmptyStringSchema,
      indexes: z.array(releaseSearchIndexSchema).min(1),
      manifestation: z.object({
        label: optionalStringSchema.nullable(),
        editionNote: optionalStringSchema.nullable(),
      }),
    }),
    queuedSelection
  ),

  refresh: defineMethod(adminMutation, "Queue full library filesystem refresh scan.",
    emptyParamsSchema, jobIdResultSchema),

  reportImportIssue: defineMethod(userMutation,
    "Report the wrong file in your current edition and seek a replacement while keeping playback available.",
    bookMedia.extend({
      releaseId: optionalPositiveIntSchema,
      manifestationId: optionalPositiveIntSchema,
    }),
    z.object({
      action: z.literal("wrong_file_review_queued"),
      jobId: positiveIntSchema,
      releaseId: positiveIntSchema,
      mediaType: mediaSchema,
      rejectedSourcePathsCount: z.number().int().nonnegative(),
      deletedAssetCount: z.number().int().nonnegative(),
      deletedAssetFileCount: z.number().int().nonnegative(),
      deletedAssetPaths: z.array(z.string()),
    })
  ),

  rehydrate: defineMethod(adminMutation, "Re-run Open Library metadata hydration for one/all books.",
    emptyParamsSchema.extend({
      bookId: optionalPositiveIntSchema,
    }),
    z.object({
      attempted: z.number().int().nonnegative(),
      updatedBookIds: z.array(positiveIntSchema),
    })
  ),

  transcriptStatus: defineMethod(userQuery, "Report transcript state for a book audio manifestation.",
    transcriptParams, transcriptStatus),

  requestTranscription: defineMethod(userMutation,
    "Pull-trigger transcription for a book audio manifestation. Idempotent unless force is true; returns current status.",
    transcriptParams.extend({ force: optionalBooleanSchema }), transcriptStatus),

  withdraw: defineMethod(userMutation, "Withdraw only your own request. Keep library files and other requests.",
    bookParams, z.object({ withdrawn: z.boolean() })),

  delete: defineMethod(adminMutation, "Remove a book and queue view reconciliation without reclaiming its files.",
    bookParams,
    z.object({
      deletedBookId: positiveIntSchema,
      deletedAssetFileCount: z.number().int().nonnegative(),
      deletedAssetPaths: z.array(z.string()),
      deletedTranscriptFileCount: z.number().int().nonnegative(),
      deletedTranscriptPaths: z.array(z.string()),
      deletedCoverPath: z.string().nullable(),
    })
  ),
});

export const releasesRouter = defineRouter({
  list: defineMethod(userQuery, "List releases for a book.",
    bookParams,
    z.object({
      releases: z.array(releaseRowSchema),
    })
  ),
});
