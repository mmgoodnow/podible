import { randomUUID } from "node:crypto";

import { z } from "zod";

import { createOrReuseBookFromOpenLibrary } from "../library/create";
import { bindLibraryRefresh, refreshLibrary, type LibraryRefreshStore } from "../application/library-refresh";
import { getBookTranscriptStatus, requestBookTranscription } from "../library/chapter-analysis";
import { hydrateBookFromOpenLibrary } from "../library/hydration";
import { searchOpenLibraryAuthor, searchOpenLibrarySeries } from "../library/openlibrary";
import { bookDownloadClient } from "../media/book-torrents";
import { queueBookSelection, queuedSelection } from "../media/book-selection";
import { runSearch, admitBookFormats } from "../library/service";

import { defineMethod, defineRouter } from "./framework";
import { authRouter } from "./auth-router";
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
  nonEmptyStringSchema,
  releaseRowSchema,
  torznabResultSchema,
} from "./schemas";
import { enrichLibraryBookPlayback, enrichLibraryBookProgress, RpcError, type RpcContext } from "./shared";
import type { BookRow } from "../app-types";
import type { Access } from "../runtime/store-ports";

type Catalog = Access<"catalog">["catalog"];
type Playback = Parameters<typeof enrichLibraryBookPlayback>[0];
type LibraryPage = Playback & { readonly catalog: Pick<Catalog, "listBooks"> };
type CollectionReads = Playback & { readonly catalog: Pick<Catalog, "listBooksByAuthor" | "listBooksBySeries"> };
type ProgressReads = Playback & Parameters<typeof enrichLibraryBookProgress>[0] & Parameters<typeof bookDownloadClient>[0];
type InProgressReads = ProgressReads & { readonly catalog: Pick<Catalog, "listInProgressBooks"> };
type ReleaseReads = { readonly bookReleases: Pick<Access<"bookReleases">["bookReleases"], "forBook"> };
type BookDetail = ProgressReads & ReleaseReads & {
  readonly catalog: Pick<Catalog, "getBook" | "claims">;
  readonly assets: Pick<Access<"assets">["assets"], "listAssetsByBook">;
};
type TranscriptStatus = Access<"getSettings"> & Parameters<typeof getBookTranscriptStatus>[0] & {
  readonly catalog: Pick<Catalog, "getBookRow">;
};
type Withdrawal = { readonly catalog: Pick<Catalog, "withdrawRequest"> };
type BookDeletion = Access<"transaction" | "createJob"> & { readonly catalog: Pick<Catalog, "deleteBook"> };

export type LibraryStores = Access<"catalog" | "bookReleases" | "assets" | "getSettings" | "createJob" | "transaction">
  & Parameters<typeof enrichLibraryBookPlayback>[0]
  & Parameters<typeof bookDownloadClient>[0]
  & Parameters<typeof enrichLibraryBookProgress>[0]
  & Parameters<typeof createOrReuseBookFromOpenLibrary>[0]
  & Parameters<typeof admitBookFormats>[0]
  & Parameters<typeof queueBookSelection>[0]
  & Parameters<typeof hydrateBookFromOpenLibrary>[0]
  & Parameters<typeof getBookTranscriptStatus>[0]
  & Parameters<typeof requestBookTranscription>[0];

const RELEASE_SEARCH_TTL_MS = 30 * 60 * 1000;
const libraryListParamsSchema = emptyParamsSchema.extend({
  limit: limitSchema.optional(), cursor: optionalPositiveIntSchema, q: optionalStringSchema,
});
const libraryPageSchema = z.object({
  items: z.array(libraryBookWithPlaybackSchema), nextCursor: positiveIntSchema.optional(),
});
function readLibraryPage(ctx: RpcContext<LibraryPage>, params: z.output<typeof libraryListParamsSchema>): z.output<typeof libraryPageSchema> {
  const result = ctx.repo.catalog.listBooks(params.limit ?? 50, params.cursor, params.q);
  return { ...result, items: result.items.map((book) => enrichLibraryBookPlayback(ctx.repo, ctx.request, book)) };
}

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

function defaultSearchQuery(book: BookRow): string {
  return [book.title, book.author].map((part) => part.trim()).filter(Boolean).join(" ");
}

function publicSearchResult(result: z.infer<typeof torznabResultSchema>, index: number): z.infer<typeof releaseSearchResultSchema> {
  return {
    index,
    title: result.title,
    provider: result.provider,
    mediaType: result.mediaType,
    sizeBytes: result.sizeBytes,
    guid: result.guid,
    infoHash: result.infoHash,
    seeders: result.seeders,
    leechers: result.leechers,
  };
}

function seriesPositionSortValue(position: string | null | undefined): number {
  if (!position) return Number.POSITIVE_INFINITY;
  const numeric = Number(position);
  return Number.isFinite(numeric) ? numeric : Number.POSITIVE_INFINITY;
}

function normalizeSeriesKey(value: string | null): string | null {
  if (!value) return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  if (/^\/series\/OL\d+L$/i.test(trimmed)) return trimmed.slice("/series/".length).toUpperCase();
  if (/^OL\d+L$/i.test(trimmed)) return trimmed.toUpperCase();
  return trimmed;
}

export const libraryRouter = defineRouter({
  bootstrap: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Read the authenticated actor and first Library page in one request.",
    paramsSchema: libraryListParamsSchema.omit({ cursor: true }).strict(),
    resultSchema: authRouter.routes.me.resultSchema.and(z.object({ q: z.string(), library: libraryPageSchema })),
    async handler(ctx: RpcContext<LibraryPage>, params) {
      return { ...await authRouter.routes.me.handler(ctx, {}), q: params.q ?? "", library: readLibraryPage(ctx, params) };
    },
  }),
  list: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "List books in the library.",
    paramsSchema: libraryListParamsSchema,
    resultSchema: libraryPageSchema,
    handler: readLibraryPage,
  }),

  get: defineMethod({
    auth: "user",
    readOnly: true,
    summary: "Get one book with releases and assets.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
    }),
    resultSchema: z.object({
      book: libraryBookWithPlaybackSchema,
      requestedByMe: z.boolean(),
      releases: z.array(releaseRowSchema),
      assets: z.array(assetRowSchema),
    }),
    async handler(ctx: RpcContext<BookDetail>, params) {
      const book = ctx.repo.catalog.getBook(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }
      const bookClient =
        book.audioStatus === "downloading" || book.ebookStatus === "downloading"
          ? bookDownloadClient(ctx.repo, ctx.bookTorrentClient)
          : null;
      const enrichedBook = await enrichLibraryBookProgress(ctx.repo, book, bookClient);
      return {
        book: enrichLibraryBookPlayback(ctx.repo, ctx.request, enrichedBook),
        requestedByMe: ctx.repo.catalog.claims(book).some(claim => claim.userId === ctx.session!.user_id),
        releases: ctx.repo.bookReleases.forBook(params.bookId),
        assets: ctx.repo.assets.listAssetsByBook(params.bookId),
      };
    },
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
    async handler(ctx: RpcContext<CollectionReads>, params) {
      const seriesKey = normalizeSeriesKey(params.seriesKey ?? null);
      const seriesName = params.seriesName?.trim() || null;
      const localBooks = ctx.repo.catalog.listBooksBySeries({ seriesKey, seriesName });
      const openLibraryBooks = await searchOpenLibrarySeries({ seriesKey, seriesName }, params.limit ?? 50);
      const matchedSeries =
        localBooks.flatMap((book) => book.series).find((candidate) => {
          if (seriesKey && candidate.key === seriesKey) return true;
          return Boolean(!seriesKey && seriesName && candidate.name.toLowerCase() === seriesName.toLowerCase());
        }) ??
        openLibraryBooks.flatMap((book) => book.series).find((candidate) => {
          if (seriesKey && candidate.key === seriesKey) return true;
          return Boolean(!seriesKey && seriesName && candidate.name.toLowerCase() === seriesName.toLowerCase());
        }) ?? {
          key: seriesKey,
          name: seriesName ?? seriesKey ?? "Series",
          position: null,
        };

      return {
        series: { key: matchedSeries.key, name: matchedSeries.name, position: null },
        libraryBooks: localBooks.map((book) => enrichLibraryBookPlayback(ctx.repo, ctx.request, book)),
        openLibraryBooks: openLibraryBooks.sort((a, b) => {
          const aSeries = a.series.find((candidate) => (seriesKey ? candidate.key === seriesKey : candidate.name === matchedSeries.name));
          const bSeries = b.series.find((candidate) => (seriesKey ? candidate.key === seriesKey : candidate.name === matchedSeries.name));
          const positionDelta = seriesPositionSortValue(aSeries?.position) - seriesPositionSortValue(bSeries?.position);
          if (positionDelta !== 0) return positionDelta;
          return a.title.localeCompare(b.title);
        }),
      };
    },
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
    async handler(ctx: RpcContext<CollectionReads>, params) {
      const authorName = params.authorName.trim();
      const localBooks = ctx.repo.catalog.listBooksByAuthor(authorName);
      const openLibraryBooks = await searchOpenLibraryAuthor(authorName, params.limit ?? 50);
      return {
        author: localBooks[0]?.author ?? authorName,
        libraryBooks: localBooks.map((book) => enrichLibraryBookPlayback(ctx.repo, ctx.request, book)),
        openLibraryBooks: openLibraryBooks.sort((a, b) => a.title.localeCompare(b.title)),
      };
    },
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
    async handler(ctx: RpcContext<InProgressReads>, params) {
      const items = ctx.repo.catalog.listInProgressBooks(params.bookIds);
      const hasDownloading = items.some((book) => book.audioStatus === "downloading" || book.ebookStatus === "downloading");
      const client = hasDownloading ? bookDownloadClient(ctx.repo, ctx.bookTorrentClient) : null;
      return {
        items: (await Promise.all(items.map((book) => enrichLibraryBookProgress(ctx.repo, book, client)))).map((book) =>
          enrichLibraryBookPlayback(ctx.repo, ctx.request, book)
        ),
      };
    },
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
    async handler(ctx: RpcContext<LibraryStores>, params) {
      let result: Awaited<ReturnType<typeof createOrReuseBookFromOpenLibrary>>;
      try {
        result = await createOrReuseBookFromOpenLibrary(ctx.repo, params.openLibraryKey.trim(), {
          addedByUserId: ctx.session?.user_id ?? null,
        });
      } catch (error) {
        if (error instanceof Error && error.message === "Open Library match not found") {
          throw new RpcError(-32000, "Open Library match not found", { error: "not_found" });
        }
        throw error;
      }
      return {
        book: (() => {
          const book = ctx.repo.catalog.getBook(result.bookId);
          return book ? enrichLibraryBookPlayback(ctx.repo, ctx.request, book) : null;
        })(),
        acquisition_job_id: result.acquisitionJobId,
        acquisition_job_ids: result.acquisitionJobIds,
      };
    },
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
    async handler(ctx: RpcContext<LibraryStores>, params) {
      const book = ctx.repo.catalog.getBookRow(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }
      const media = params.media ?? ["audio", "ebook"];
      const forceAgent = params.forceAgent ?? false;
      const priorFailure = params.priorFailure ?? false;
      const rejectedUrls = params.rejectedUrls ?? [];
      const rejectedGuids = params.rejectedGuids ?? [];
      const rejectedInfoHashes = params.rejectedInfoHashes ?? [];
      const jobs = admitBookFormats(ctx.repo, params.bookId, media, {
        // An explicit search after withdrawal does not resubscribe the reader.
        oneShot: !ctx.repo.catalog.claims({id:book.id, addedAt:book.added_at}).length,
        forceAgent,
        priorFailure,
        rejectedUrls,
        rejectedGuids,
        rejectedInfoHashes,
      });
      return { ...jobs, media, forceAgent, priorFailure, rejectedUrls, rejectedGuids, rejectedInfoHashes };
    },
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
    async handler(ctx: RpcContext<LibraryStores>, params) {
      const book = ctx.repo.catalog.getBookRow(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }
      const query = params.query?.trim() || defaultSearchQuery(book);
      if (!query) {
        throw new RpcError(-32602, "Search query is empty", { error: "invalid_query", bookId: params.bookId });
      }

      const limit = params.limit ?? 50;
      const results = (await runSearch(ctx.repo.getSettings(), { query, media: params.mediaType })).slice(0, limit);
      const expiresAt = new Date(Date.now() + RELEASE_SEARCH_TTL_MS).toISOString();
      ctx.repo.catalog.deleteExpiredReleaseSearches(new Date().toISOString());
      const search = ctx.repo.catalog.createReleaseSearch({
        id: randomUUID(),
        userId: ctx.session?.user_id ?? null,
        bookId: book.id,
        mediaType: params.mediaType,
        query,
        resultsJson: JSON.stringify(results),
        expiresAt,
      });

      return {
        searchId: search.id,
        query,
        mediaType: params.mediaType,
        expiresAt,
        results: results.map(publicSearchResult),
      };
    },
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
    async handler(ctx: RpcContext<LibraryStores>, params) {
      const book = ctx.repo.catalog.getBookRow(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }
      ctx.repo.catalog.deleteExpiredReleaseSearches(new Date().toISOString());
      const search = ctx.repo.catalog.getReleaseSearch(params.searchId);
      if (!search || search.expires_at <= new Date().toISOString()) {
        throw new RpcError(-32000, "Release search expired or not found", {
          error: "not_found",
          searchId: params.searchId,
        });
      }
      if (search.book_id !== params.bookId || search.media_type !== params.mediaType) {
        throw new RpcError(-32000, "Release search does not match requested book/media", {
          error: "search_mismatch",
          searchId: params.searchId,
          bookId: params.bookId,
          mediaType: params.mediaType,
        });
      }
      if (search.user_id !== null && search.user_id !== ctx.session?.user_id) {
        throw new RpcError(-32003, "Forbidden");
      }

      const seen = new Set<number>();
      for (const index of params.indexes) {
        if (seen.has(index)) {
          throw new RpcError(-32602, "Duplicate release index", { error: "duplicate_index", index });
        }
        seen.add(index);
      }

      let storedResults: Array<z.infer<typeof torznabResultSchema>>;
      try {
        storedResults = z.array(torznabResultSchema).parse(JSON.parse(search.results_json));
      } catch {
        throw new RpcError(-32000, "Stored release search is invalid", { error: "invalid_search", searchId: params.searchId });
      }

      const selected = params.indexes.map((index) => {
        const release = storedResults[index];
        if (!release) {
          throw new RpcError(-32602, "Release index out of range", { error: "index_out_of_range", index });
        }
        return release;
      });

      return queueBookSelection(ctx.repo, {
        bookId: params.bookId,
        mediaType: params.mediaType,
        manifestation: {
          label: params.manifestation.label?.trim() || null,
          editionNote: params.manifestation.editionNote?.trim() || null,
          selectionNote: `Manual selection from library release search ${params.searchId}: ${params.indexes.length} ordered ${params.mediaType} release${params.indexes.length === 1 ? "" : "s"}.`,
        },
        parts: selected,
      });
    },
  }),

  refresh: defineMethod({
    auth: "admin",
    summary: "Queue full library filesystem refresh scan.",
    paramsSchema: emptyParamsSchema,
    resultSchema: jobIdResultSchema,
    async handler(ctx: RpcContext<LibraryRefreshStore>) {
      const { jobId } = refreshLibrary(bindLibraryRefresh(ctx.repo));
      return { jobId };
    },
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
    async handler(ctx: RpcContext<LibraryStores>, params) {
      const book = ctx.repo.catalog.getBookRow(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }
      if (params.manifestationId !== undefined) {
        const manifestation = ctx.repo.assets.getManifestation(params.manifestationId);
        const expectedKind = params.mediaType === "ebook" ? "ebook" : "audio";
        if (!manifestation || manifestation.book_id !== params.bookId || manifestation.kind !== expectedKind) {
          throw new RpcError(-32000, "Manifestation not found for media", {
            error: "not_found",
            bookId: params.bookId,
            mediaType: params.mediaType,
            manifestationId: params.manifestationId,
          });
        }
      }

      const releases = ctx.repo.bookReleases.forBook(params.bookId).filter((release) => release.media_type === params.mediaType);
      const assets = ctx.repo.assets.listAssetsByBook(params.bookId);
      const release = (() => {
        if (params.releaseId !== undefined) {
          return releases.find((candidate) => candidate.id === params.releaseId) ?? null;
        }

        const isEbookMime = (mime: string) => mime === "application/epub+zip" || mime === "application/pdf";
        const mediaAsset = assets.find((asset) => {
          if (params.mediaType === "ebook") return isEbookMime(asset.mime);
          return !isEbookMime(asset.mime);
        });
        if (mediaAsset?.source_release_id) {
          const fromAsset = releases.find((candidate) => candidate.id === mediaAsset.source_release_id);
          if (fromAsset) return fromAsset;
        }

        const imported = releases.find((candidate) => candidate.status === "imported");
        if (imported) return imported;

        return releases[0] ?? null;
      })();
      if (!release) {
        throw new RpcError(-32000, "Release not found for media", {
          error: "not_found",
          bookId: params.bookId,
          mediaType: params.mediaType,
          releaseId: params.releaseId,
        });
      }
      const isEbookMime = (mime: string) => mime === "application/epub+zip" || mime === "application/pdf";
      const wrongAssets = assets.filter((asset) => asset.source_release_id === release.id).filter((asset) =>
        params.mediaType === "ebook" ? isEbookMime(asset.mime) : !isEbookMime(asset.mime)
      ).filter((asset) => params.manifestationId === undefined || asset.manifestation_id === params.manifestationId);
      const wrongAssetFiles = wrongAssets.flatMap((asset) => ctx.repo.assets.getAssetFiles(asset.id));
      const rejectedSourcePaths = wrongAssetFiles.map((file) => file.source_path ?? file.path);

      const importJob = ctx.repo.createJob({
        type: "import",
        bookId: book.id,
        releaseId: release.id,
        reviewAssetIds: wrongAssets.map(asset => asset.id),
        payload: {
          reason: "user_reported_wrong_file",
          userReportedIssue: true,
          rejectedSourcePaths,
          rejectedManifestationId: params.manifestationId ?? null,
        },
      });
      return {
        action: "wrong_file_review_queued" as const,
        jobId: importJob.id,
        releaseId: release.id,
        mediaType: params.mediaType,
        rejectedSourcePathsCount: rejectedSourcePaths.length,
        deletedAssetCount: 0,
        deletedAssetFileCount: 0,
        deletedAssetPaths: [],
      };
    },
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
    async handler(ctx: RpcContext<LibraryStores>, params) {
      const books = params.bookId === undefined ? ctx.repo.catalog.listAllBooks() : [ctx.repo.catalog.getBook(params.bookId)];
      const resolved = books.filter((book): book is NonNullable<typeof book> => Boolean(book));
      if (params.bookId !== undefined && resolved.length === 0) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }

      const updatedBookIds: number[] = [];
      for (const book of resolved) {
        if (await hydrateBookFromOpenLibrary(ctx.repo, book)) {
          updatedBookIds.push(book.id);
        }
      }

      return {
        attempted: resolved.length,
        updatedBookIds,
      };
    },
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
    async handler(ctx: RpcContext<TranscriptStatus>, params) {
      const book = ctx.repo.catalog.getBookRow(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }
      if (params.manifestationId !== undefined) {
        const manifestation = ctx.repo.assets.getManifestation(params.manifestationId);
        if (!manifestation || manifestation.book_id !== params.bookId || manifestation.kind !== "audio") {
          throw new RpcError(-32000, "Audio manifestation not found", {
            error: "not_found",
            bookId: params.bookId,
            manifestationId: params.manifestationId,
          });
        }
      }
      const apiKeyConfigured = Boolean(ctx.repo.getSettings().agents.apiKey.trim());
      return await getBookTranscriptStatus(ctx.repo, params.bookId, { apiKeyConfigured, manifestationId: params.manifestationId });
    },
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
    async handler(ctx: RpcContext<LibraryStores>, params) {
      const book = ctx.repo.catalog.getBookRow(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }
      if (params.manifestationId !== undefined) {
        const manifestation = ctx.repo.assets.getManifestation(params.manifestationId);
        if (!manifestation || manifestation.book_id !== params.bookId || manifestation.kind !== "audio") {
          throw new RpcError(-32000, "Audio manifestation not found", {
            error: "not_found",
            bookId: params.bookId,
            manifestationId: params.manifestationId,
          });
        }
      }
      const apiKeyConfigured = Boolean(ctx.repo.getSettings().agents.apiKey.trim());
      return await requestBookTranscription(ctx.repo, params.bookId, {
        apiKeyConfigured,
        manifestationId: params.manifestationId,
        force: params.force ?? false,
      });
    },
  }),

  withdraw: defineMethod({
    auth: "user",
    summary: "Withdraw only your own request. Keep library files and other requests.",
    paramsSchema: emptyParamsSchema.extend({ bookId: positiveIntSchema }),
    resultSchema: z.object({ withdrawn: z.boolean() }),
    handler(ctx: RpcContext<Withdrawal>, { bookId }) {
      return { withdrawn: ctx.repo.catalog.withdrawRequest(bookId, ctx.session!.user_id) };
    },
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
    handler(ctx: RpcContext<BookDeletion>, params) {
      ctx.repo.transaction(() => {
        if (!ctx.repo.catalog.deleteBook(params.bookId)) {
          throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
        }
        ctx.repo.createJob({ type: "reconcile", payload: { bookViewOnly: true } });
      });
      return {
        deletedBookId: params.bookId,
        deletedAssetFileCount: 0,
        deletedAssetPaths: [],
        deletedTranscriptFileCount: 0,
        deletedTranscriptPaths: [],
        deletedCoverPath: null,
      };
    },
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
    async handler(ctx: RpcContext<ReleaseReads>, params) {
      return { releases: ctx.repo.bookReleases.forBook(params.bookId) };
    },
  }),
});
