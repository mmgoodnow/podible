import type { LibraryBook, ReleaseRow } from "../../app-types";
import type { JobStore } from "../../db/job-store";
import {
  acquireBook, authorBooks, bookDetail, bootstrapLibrary, chooseBookReleases, createBook, deleteBook,
  inProgressBooks, listReleases, queueRefresh, readLibraryPage, rehydrateBooks, reportImportIssue,
  requestTranscription, searchBookReleases, seriesBooks, transcriptStatus, withdrawBook,
} from "../../application/library";
import { bindLibraryRefresh, type LibraryRefreshStore } from "../../application/library-refresh";
import { buildLibraryPlayback, type PlaybackReads } from "../../application/playback";
import type { BookAssets } from "../../library/book-assets";
import type { BookCatalog } from "../../library/book-catalog";
import type { BookReleases } from "../../library/book-releases";
import { getBookTranscriptStatus, requestBookTranscription } from "../../library/chapter-analysis";
import { createOrReuseBookFromOpenLibrary } from "../../library/create";
import { hydrateBookFromOpenLibrary } from "../../library/hydration";
import { bindHydration } from "../../library/hydration-source";
import { searchOpenLibraryAuthor, searchOpenLibrarySeries } from "../../library/openlibrary";
import { admitBookFormats, runSearch } from "../../library/service";
import { queueBookSelection } from "../../media/book-selection";
import { bookDownloadClient } from "../../media/book-torrents";
import { libraryRouter, releasesRouter } from "../../rpc/library-router";
import { torznabResultSchema } from "../../rpc/schemas";
import { readBookTransfers } from "../acquisition-transfer";
import { bind, bindPrivate, type RpcServices } from "./binding";

type Sources = { getSettings(): Parameters<typeof runSearch>[0] } & Pick<JobStore, "createJob">
  & PlaybackReads & LibraryRefreshStore
  & Parameters<typeof bookDownloadClient>[0]
  & Parameters<typeof readBookTransfers>[0]
  & Parameters<typeof createOrReuseBookFromOpenLibrary>[0]
  & Parameters<typeof queueBookSelection>[0]
  & Parameters<typeof requestBookTranscription>[0]
  & {
    bookReleases: Pick<BookReleases, "forBook">;
    assets: Pick<BookAssets, "listAssetsByBook">;
    catalog: Pick<BookCatalog, "listBooks" | "claims" | "listBooksBySeries" | "listBooksByAuthor"
      | "listInProgressBooks" | "deleteExpiredReleaseSearches" | "createReleaseSearch"
      | "getReleaseSearch" | "listAllBooks" | "withdrawRequest" | "deleteBook">;
  };

function readProgress(store: Sources, services: RpcServices) {
  let client: ReturnType<typeof bookDownloadClient>;
  return async (bookId: number) => {
    client ??= bookDownloadClient(store, services.bookTorrentClient);
    const parts = await readBookTransfers(store, bookId, () => client);
    return parts && parts.map(({ row, snapshot }) => ({
      row: { registration_id: row.registration_id, media_type: row.media_type },
      snapshot: snapshot && {
        bytesDone: snapshot.bytesDone,
        sizeBytes: snapshot.sizeBytes,
        downloadBytesPerSecond: snapshot.downloadBytesPerSecond,
      },
    }));
  };
}

function releaseResponse(store: Sources, bookId: number) {
  const rows = new Map<number, ReleaseRow>();
  return {
    releaseIds() {
      return store.bookReleases.forBook(bookId).map(row => {
        rows.set(row.id, row);
        return row.id;
      });
    },
    present: (ids: number[]) => ids.map(id => rows.get(id)!),
  };
}

export function bindings(store: Sources, services: RpcServices) {
  const { routes } = libraryRouter;
  const { assets, catalog } = store;
  const playback = (origin: string) => (id: number) => buildLibraryPlayback({
    assets: {
      editions(bookId) {
        const { audio, options, ebookAsset } = assets.editions(bookId);
        return { audio, options, ebookAsset };
      },
    },
    chapters: {
      transcript(manifestationId) {
        const row = store.chapters.transcript(manifestationId);
        return row && { status: row.status, transcript_path: row.transcript_path };
      },
    },
  }, origin, id);
  const page = (origin: string) => ({
    playback: playback(origin),
    list: (limit: number, cursor?: number, q?: string) => catalog.listBooks(limit, cursor, q),
  });
  const lookup = (bookId: number, manifestationId?: number) => ({
    bookExists: () => Boolean(catalog.getBookRow(bookId)),
    manifestation() {
      const target = manifestationId === undefined ? null : assets.getManifestation(manifestationId);
      return target && { bookId: target.book_id, kind: target.kind };
    },
  });
  const transcription = (manifestationId?: number) => ({
    manifestationId, apiKeyConfigured: Boolean(store.getSettings().agents.apiKey.trim()),
  });

  return [
    bind(routes.bootstrap, bootstrapLibrary, ({ origin, profile }) => ({ ...page(origin), profile: () => profile() })),
    bindPrivate(routes.list, readLibraryPage, ({ origin }, { limit, cursor, q }) => ({
      input: { limit, cursor, q },
      dependencies: page(origin),
      present: result => result,
    })),
    bindPrivate(routes.get, bookDetail, ({ userId, origin }, input) => {
      const { bookId } = input;
      const releases = releaseResponse(store, bookId);
      return {
        input: { bookId },
        dependencies: {
          book: () => catalog.getBook(bookId),
          readTransfers: readProgress(store, services),
          playback: playback(origin),
          requestedByMe: addedAt => catalog.claims({ id: bookId, addedAt }).some(claim => claim.userId === userId),
          releaseIds: releases.releaseIds,
          assets: () => assets.listAssetsByBook(bookId).map(({
            id, book_id, kind, mime, total_size, duration_ms, source_release_id, created_at, updated_at,
          }) => ({ id, book_id, kind, mime, total_size, duration_ms, source_release_id, created_at, updated_at })),
        },
        present: ({ releaseIds, ...result }) => ({ ...result, releases: releases.present(releaseIds) }),
      };
    }),
    bindPrivate(routes.series, seriesBooks, ({ origin }, { seriesKey, seriesName, limit }) => ({
      input: { seriesKey, seriesName, limit },
      dependencies: {
        playback: playback(origin),
        local: target => catalog.listBooksBySeries(target),
        search: (target, limit) => searchOpenLibrarySeries(target, limit),
      },
      present: result => result,
    })),
    bindPrivate(routes.author, authorBooks, ({ origin }, { authorName, limit }) => ({
      input: { authorName, limit },
      dependencies: {
        playback: playback(origin),
        local: author => catalog.listBooksByAuthor(author),
        search: (author, limit) => searchOpenLibraryAuthor(author, limit),
      },
      present: result => result,
    })),
    bindPrivate(routes.inProgress, inProgressBooks, ({ origin }, { bookIds }) => ({
      input: { bookIds },
      dependencies: {
        playback: playback(origin),
        readTransfers: readProgress(store, services),
        inProgress: ids => catalog.listInProgressBooks(ids),
      },
      present: result => result,
    })),
    bindPrivate(routes.create, createBook, ({ userId, origin }, { openLibraryKey }) => ({
      input: { openLibraryKey },
      dependencies: {
        playback: playback(origin),
        createOrReuse: key => createOrReuseBookFromOpenLibrary(store, key, { addedByUserId: userId }),
        book: id => catalog.getBook(id),
      },
      present: result => result,
    })),
    bindPrivate(routes.acquire, acquireBook, (_, {
      rejectedUrls = [], bookId, media, forceAgent, priorFailure, rejectedGuids, rejectedInfoHashes,
    }) => ({
      input: { bookId, media, forceAgent, priorFailure, rejectedGuids, rejectedInfoHashes },
      dependencies: {
        hasClaims() {
          const book = catalog.getBookRow(bookId);
          return book && catalog.claims({ id: book.id, addedAt: book.added_at }).length > 0;
        },
        admit: (media, options) => admitBookFormats(store, bookId, media, {
          oneShot: options.oneShot, forceAgent: options.forceAgent, priorFailure: options.priorFailure,
          rejectedUrls, rejectedGuids: options.rejectedGuids, rejectedInfoHashes: options.rejectedInfoHashes,
        }),
      },
      present: result => ({ ...result, rejectedUrls }),
    })),
    bindPrivate(routes.searchReleases, searchBookReleases, ({ userId }, { bookId, mediaType, query, limit }) => {
      let pending: { query: string; resultsJson: string } | undefined;
      return {
        input: { bookId, mediaType, query, limit },
        dependencies: {
          book() {
            const book = catalog.getBookRow(bookId);
            return book && { title: book.title, author: book.author };
          },
          async search(query, limit) {
            const results = (await runSearch(store.getSettings(), { query, media: mediaType })).slice(0, limit);
            pending = { query, resultsJson: JSON.stringify(results) };
            return results.map(({ title, provider, mediaType, sizeBytes, guid, infoHash, seeders, leechers }) =>
              ({ title, provider, mediaType, sizeBytes, guid, infoHash, seeders, leechers }));
          },
          save(id, expiresAt) {
            if (!pending) throw new Error("Missing release search");
            catalog.deleteExpiredReleaseSearches(new Date().toISOString());
            return catalog.createReleaseSearch({ id, expiresAt, bookId, userId, mediaType, ...pending }).id;
          },
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.createManifestationFromSearch, chooseBookReleases, ({ userId }, { bookId, mediaType, searchId, indexes, manifestation }) => {
      // Never provide the operation with the stored indexer payload, even on a successful lookup.
      let resultsJson: string | undefined;
      const schema = torznabResultSchema.array();
      let results: ReturnType<typeof schema.parse> | undefined;
      return {
        input: { bookId, mediaType, searchId, indexes, manifestation },
        dependencies: {
          bookExists: () => Boolean(catalog.getBookRow(bookId)),
          lookup() {
            catalog.deleteExpiredReleaseSearches(new Date().toISOString());
            const search = catalog.getReleaseSearch(searchId);
            if (!search) return null;
            const accessible = search.user_id === null || search.user_id === userId;
            if (accessible && search.book_id === bookId && search.media_type === mediaType) resultsJson = search.results_json;
            return { bookId: search.book_id, mediaType: search.media_type, expiresAt: search.expires_at, accessible };
          },
          resultCount() {
            if (!resultsJson) return null;
            try {
              results = schema.parse(JSON.parse(resultsJson));
              return results.length;
            } catch {
              return null;
            }
          },
          enqueue(indexes, { label, editionNote, selectionNote }) {
            if (!results) throw new Error("Missing validated release search");
            const parts = indexes.map(index => results![index]);
            return queueBookSelection(store, { bookId, mediaType, manifestation: { label, editionNote, selectionNote }, parts });
          },
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.refresh, queueRefresh, () => ({
      input: {},
      dependencies: bindLibraryRefresh(store),
      present: result => result,
    })),
    bindPrivate(routes.reportImportIssue, reportImportIssue, (_, { bookId, mediaType, releaseId, manifestationId }) => ({
      input: { bookId, mediaType, releaseId, manifestationId },
      dependencies: {
        ...lookup(bookId, manifestationId),
        releases: () => store.bookReleases.forBook(bookId).map(({ id, media_type, status }) =>
          ({ id, mediaType: media_type, status })),
        assets: () => assets.listAssetsByBook(bookId).map(({ id, mime, source_release_id, manifestation_id }) =>
          ({ id, mime, source_release_id, manifestation_id })),
        enqueueReview(releaseId, reviewAssetIds) {
          const rejectedSourcePaths = reviewAssetIds.flatMap(id =>
            assets.getAssetFiles(id).map(file => file.source_path ?? file.path));
          const job = store.createJob({
            type: "import", bookId, releaseId, reviewAssetIds,
            payload: {
              reason: "user_reported_wrong_file", userReportedIssue: true,
              rejectedSourcePaths, rejectedManifestationId: manifestationId ?? null,
            },
          });
          return { jobId: job.id, rejectedSourcePathsCount: rejectedSourcePaths.length };
        },
      },
      present: result => result,
    })),
    bindPrivate(routes.rehydrate, rehydrateBooks, (_, { bookId }) => {
      // Preserve the original metadata snapshot across asynchronous hydration.
      const targets = new Map<number, LibraryBook>();
      return {
        input: { bookId },
        dependencies: {
          targets() {
            const books = bookId === undefined ? catalog.listAllBooks() : [catalog.getBook(bookId)];
            for (const book of books) if (book) targets.set(book.id, book);
            return [...targets.keys()];
          },
          hydrate(id) {
            const book = targets.get(id);
            if (!book) throw new Error("Missing hydration target");
            return hydrateBookFromOpenLibrary(bindHydration(store, book));
          },
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.transcriptStatus, transcriptStatus, (_, { bookId, manifestationId }) => ({
      input: { bookId, manifestationId },
      dependencies: {
        ...lookup(bookId, manifestationId),
        status: () => getBookTranscriptStatus(store, bookId, transcription(manifestationId)),
      },
      present: result => result,
    })),
    bindPrivate(routes.requestTranscription, requestTranscription, (_, { bookId, manifestationId, force }) => ({
      input: { bookId, manifestationId, force },
      dependencies: {
        ...lookup(bookId, manifestationId),
        requestTranscript: force => requestBookTranscription(store, bookId, { ...transcription(manifestationId), force }),
      },
      present: result => result,
    })),
    bindPrivate(routes.withdraw, withdrawBook, ({ userId }, { bookId }) => ({
      input: {},
      dependencies: {
        withdrawMine: () => catalog.withdrawRequest(bookId, userId),
      },
      present: result => result,
    })),
    bindPrivate(routes.delete, deleteBook, (_, { bookId }) => ({
      input: { bookId },
      dependencies: {
        transaction: work => store.transaction(() => work()),
        deleteBook: () => catalog.deleteBook(bookId),
        reconcileBookView() {
          store.createJob({ type: "reconcile", payload: { bookViewOnly: true } });
        },
      },
      present: result => result,
    })),
    bindPrivate(releasesRouter.routes.list, listReleases, (_, input) => {
      const releases = releaseResponse(store, input.bookId);
      return {
        input: {},
        dependencies: { releaseIds: releases.releaseIds },
        present: ({ releaseIds }) => ({ releases: releases.present(releaseIds) }),
      };
    }),
  ];
}
