import type { Database } from "bun:sqlite";
import { familyIdentity } from "@podible/application/formats";
import { defaultSettings } from "@podible/application/settings";
import { settings } from "../persistence/accounts";
import { assets as bookFiles, catalog as books, chapters, bookReleases, testRequests } from "../persistence/books";
import { selectionWrites, downloadBindings } from "./book-inputs";
import type { LibraryBook, ReleaseRow } from "../../app-types";
import type { JobStore } from "../../db/job-store";
import { librarySelections, playbackEditions } from "../../db/lifecycle/library";
import { bindFamily, familyById, linkedFamilies } from "../../media/formats";
import { familyFor } from "../../media/item-family";
import { requireCatalogHost } from "../family-host";
import {
  acquireBook, authorBooks, bookDetail, bootstrapLibrary, chooseBookReleases, createBook, deleteBook,
  type CatalogDetail, type CatalogSelection,
  inProgressBooks, listReleases, queueRefresh, readLibraryPage, rehydrateBooks, reportImportIssue,
  requestTranscription, searchBookReleases, seriesBooks, transcriptStatus, withdrawBook,
} from "../../application/library";
import { bindLibraryRefresh } from "../../application/library-refresh";
import { buildLibraryPlayback } from "../../application/playback";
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
import { viewerIdentity } from "./viewer";

function readProgress(reads: Parameters<typeof readBookTransfers>[0], inspection: Parameters<typeof bookDownloadClient>[0],
  bookTorrentClient?: RpcServices["bookTorrentClient"]) {
  let client: ReturnType<typeof bookDownloadClient>;
  return async (bookId: number) => {
    client ??= bookDownloadClient(inspection, bookTorrentClient);
    const parts = await readBookTransfers(reads, bookId, () => client);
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

function releaseResponse(forBook: BookReleases["forBook"], bookId: number) {
  const rows = new Map<number, ReleaseRow>();
  return {
    releaseIds() {
      return forBook(bookId).map(row => {
        rows.set(row.id, { ...row, url: "", provider_guid: null, error: null, info_hash: "" });
        return row.id;
      });
    },
    present: (ids: number[]) => ids.map(id => rows.get(id)!),
  };
}

type SelectionRow = ReturnType<typeof librarySelections>["entries"][number];
type Display = (row: SelectionRow) => SelectionRow["label"];
const storedLabel = (): Display => row => row.label;

export function registeredLibrary(db: Database, host?: RpcServices["itemServices"]) {
  requireCatalogHost(host);
  const registrations = host?.registrations ?? linkedFamilies.descriptors;
  return (userId: number, { family, ...scope }: CatalogDetail | CatalogSelection, mine = false) => {
    return {
      catalog() {
        let registration: ReturnType<typeof familyById>;
        try {
          registration = familyById(family, registrations);
        } catch {
          return null;
        }
        const display = bindFamily<Display>(registration, {
          book: storedLabel, movie: storedLabel, tv: storedLabel,
          ordered: binding => {
            const { sources } = familyFor(host?.families, binding.family);
            if (sources.family !== binding.family || typeof sources.display !== "function")
              throw Error("Missing or mismatched library display");
            const provider = familyFor(host?.displays, binding.family);
            return row => provider.display(row.workId, row.itemId);
          },
        });
        const page = librarySelections(db, familyIdentity(registration), userId, scope, mine);
        const entries = page.entries.flatMap(row => {
          const label = display(row);
          if (!label) return [];
          const { workId, itemId, requestIds, files } = row;
          const { title, itemTitle, position } = label;
          return [{ workId, itemId, requestIds, files, title, itemTitle, position }];
        });
        entries.sort((a, b) => a.workId.localeCompare(b.workId) || a.position - b.position);
        return { entries, nextCursor: page.nextCursor };
      },
    };
  };
}

export function bindings(db: Database, jobs: JobStore, bookTorrentClient?: RpcServices["bookTorrentClient"],
  itemServices?: RpcServices["itemServices"]) {
  const { routes } = libraryRouter;
  const registered = registeredLibrary(db, itemServices);
  const config = settings(db, jobs.writeFence(db));
  const catalog = books(db, jobs);
  const assets = bookFiles(db, jobs);
  const analysis = chapters(db);
  const releases = bookReleases(db);
  const forBook = releases.forBook.bind(releases);
  const transaction = jobs.transaction.bind(jobs);
  const admit = jobs.admit.bind(jobs);
  const createJob = jobs.createJob.bind(jobs);
  const listJobsByType = jobs.listJobsByType.bind(jobs);
  const selection = selectionWrites(db, jobs);
  const inspection = downloadBindings(db);
  const transfers = { activeBookDownloads: jobs.activeBookDownloads.bind(jobs),
    bookReleases: inspection.bookReleases, bookTorrents: { get: inspection.bookTorrents.get } };
  const transcript = {
    assets: { editions: assets.editions.bind(assets), getAssetFiles: assets.getAssetFiles.bind(assets) },
    chapters: { analysis: analysis.analysis.bind(analysis), transcript: analysis.transcript.bind(analysis) },
    findQueuedOrRunningJobByManifestation: jobs.findQueuedOrRunningJobByManifestation.bind(jobs),
  };
  const hydration = {
    transaction, createJob, listJobsByType, getSettings: config.ensureSettings.bind(config),
    catalog: {
      getBookRow: catalog.getBookRow.bind(catalog),
      getBookMetadata: catalog.getBookMetadata.bind(catalog),
      updateBookMetadata: catalog.updateBookMetadata.bind(catalog),
    },
  };
  const requests = testRequests(db, jobs);
  const creation = {
    ...hydration, admit,
    testRequests: { mark: requests.mark.bind(requests), adopt: requests.adopt.bind(requests) },
    catalog: {
      ...hydration.catalog,
      findBookByOpenLibraryKey: catalog.findBookByOpenLibraryKey.bind(catalog),
      findBookByTitleAuthor: catalog.findBookByTitleAuthor.bind(catalog),
      recordRequest: catalog.recordRequest.bind(catalog),
      createBook: catalog.createBook.bind(catalog),
      getBook: catalog.getBook.bind(catalog),
    },
  };
  const forViewer = (userId: number) => (book: LibraryBook) =>
    book.addedByUserId === userId ? book : { ...book, addedByUserId: null, addedByUser: null };
  const bookProjection = (origin: string, userId: number) => {
    const binding = viewerIdentity(itemServices, "book");
    let batch: ReturnType<typeof playbackEditions>;
    function load(ids: number[]) {
      batch = playbackEditions(db, binding, ids);
      return batch.assets;
    }
    return {
      load,
      playback: (id: number) => buildLibraryPlayback(batch, origin, id),
      visibleAssets: (id: number) => batch.assets.editions(id).options.flatMap(option => option.containers)
        .sort((a, b) => b.created_at.localeCompare(a.created_at) || b.id - a.id),
      book(id: number) {
        const book = catalog.getBook(id, load);
        return book && forViewer(userId)(book);
      },
    };
  };
  const page = (origin: string, userId: number) => {
    const { playback, load } = bookProjection(origin, userId);
    return {
      playback,
      list(limit: number, cursor?: number, q?: string) {
        const result = catalog.listBooks(limit, cursor, q, load);
        return { ...result, items: result.items.map(forViewer(userId)) };
      },
    };
  };
  const lookup = (bookId: number, manifestationId?: number) => ({
    bookExists: () => Boolean(catalog.getBookRow(bookId)),
    manifestation() {
      const target = manifestationId === undefined ? null : assets.getManifestation(manifestationId);
      return target && { bookId: target.book_id, kind: target.kind };
    },
  });
  const transcription = (manifestationId?: number) => ({
    manifestationId, apiKeyConfigured: Boolean(config.readSettings()?.agents.apiKey.trim()),
  });

  return [
    bind(routes.bootstrap, bootstrapLibrary, ({ origin, profile, userId }) => ({ ...page(origin, userId), profile: () => profile() })),
    bindPrivate(routes.list, readLibraryPage, ({ origin, userId }, input) => {
      if ("family" in input) return { input, dependencies: registered(userId, input), present: result => result };
      const { limit, cursor, q } = input;
      return { input: { limit, cursor, q }, dependencies: page(origin, userId), present: result => result };
    }),
    bindPrivate(routes.get, bookDetail, ({ userId, origin }, input) => {
      if ("family" in input) return {
        input, dependencies: registered(userId, input),
        present(result) {
          if (!("catalog" in result)) throw Error("Expected catalog detail");
          return result;
        },
      };
      const { bookId } = input;
      const { book, playback, visibleAssets } = bookProjection(origin, userId);
      const releases = releaseResponse(forBook, bookId);
      return {
        input: { bookId },
        dependencies: {
          book: () => book(bookId),
          readTransfers: readProgress(transfers, inspection, bookTorrentClient),
          playback,
          requestedByMe: addedAt => catalog.claims({ id: bookId, addedAt }).some(claim => claim.userId === userId),
          releaseIds: releases.releaseIds,
          assets: () => visibleAssets(bookId).map(({
            id, book_id, kind, mime, total_size, duration_ms, source_release_id, created_at, updated_at,
          }) => ({ id, book_id, kind, mime, total_size, duration_ms, source_release_id, created_at, updated_at })),
        },
        present(detail) {
          if ("catalog" in detail) return detail;
          const { releaseIds, ...result } = detail;
          return { ...result, releases: releases.present(releaseIds) };
        },
      };
    }),
    bindPrivate(routes.series, seriesBooks, ({ origin, userId }, { seriesKey, seriesName, limit }) => {
      const { playback, load } = bookProjection(origin, userId);
      return {
        input: { seriesKey, seriesName, limit },
        dependencies: {
          playback,
          local: target => catalog.listBooksBySeries(target, load).map(forViewer(userId)),
          search: (target, limit) => searchOpenLibrarySeries(target, limit),
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.author, authorBooks, ({ origin, userId }, { authorName, limit }) => {
      const { playback, load } = bookProjection(origin, userId);
      return {
        input: { authorName, limit },
        dependencies: {
          playback,
          local: author => catalog.listBooksByAuthor(author, load).map(forViewer(userId)),
          search: (author, limit) => searchOpenLibraryAuthor(author, limit),
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.inProgress, inProgressBooks, ({ origin, userId }, { bookIds }) => {
      const { playback, load } = bookProjection(origin, userId);
      return {
        input: { bookIds },
        dependencies: {
          playback,
          readTransfers: readProgress(transfers, inspection, bookTorrentClient),
          inProgress: ids => catalog.listInProgressBooks(ids, load).map(forViewer(userId)),
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.create, createBook, ({ userId, origin }, { openLibraryKey }) => {
      const { book, playback } = bookProjection(origin, userId);
      return {
        input: { openLibraryKey },
        dependencies: {
          playback, book,
          createOrReuse: key => createOrReuseBookFromOpenLibrary(creation, key, { addedByUserId: userId }),
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.acquire, acquireBook, (_, {
      rejectedUrls = [], bookId, media, forceAgent, priorFailure, rejectedGuids, rejectedInfoHashes,
    }) => ({
      input: { bookId, media, forceAgent, priorFailure, rejectedGuids, rejectedInfoHashes },
      dependencies: {
        hasClaims() {
          const book = catalog.getBookRow(bookId);
          return book && catalog.claims({ id: book.id, addedAt: book.added_at }).length > 0;
        },
        admit: (media, options) => admitBookFormats({ admit }, bookId, media, {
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
            const settings = config.readSettings() ?? defaultSettings();
            const results = (await runSearch(settings, { query, media: mediaType })).slice(0, limit);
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
            return queueBookSelection(selection, { bookId, mediaType, manifestation: { label, editionNote, selectionNote }, parts });
          },
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.refresh, queueRefresh, () => ({
      input: {},
      dependencies: bindLibraryRefresh({ transaction, listJobsByType, createJob }),
      present: result => result,
    })),
    bindPrivate(routes.reportImportIssue, reportImportIssue, (_, { bookId, mediaType, releaseId, manifestationId }) => ({
      input: { bookId, mediaType, releaseId, manifestationId },
      dependencies: {
        ...lookup(bookId, manifestationId),
        releases: () => forBook(bookId).map(({ id, media_type, status }) =>
          ({ id, mediaType: media_type, status })),
        assets: () => assets.listAssetsByBook(bookId).map(({ id, mime, source_release_id, manifestation_id }) =>
          ({ id, mime, source_release_id, manifestation_id })),
        enqueueReview(releaseId, reviewAssetIds) {
          const rejectedSourcePaths = reviewAssetIds.flatMap(id =>
            assets.getAssetFiles(id).map(file => file.source_path ?? file.path));
          const job = createJob({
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
            return hydrateBookFromOpenLibrary(bindHydration(hydration, book));
          },
        },
        present: result => result,
      };
    }),
    bindPrivate(routes.transcriptStatus, transcriptStatus, (_, { bookId, manifestationId }) => ({
      input: { bookId, manifestationId },
      dependencies: {
        ...lookup(bookId, manifestationId),
        status: () => getBookTranscriptStatus(transcript, bookId, transcription(manifestationId)),
      },
      present: result => result,
    })),
    bindPrivate(routes.requestTranscription, requestTranscription, (_, { bookId, manifestationId, force }) => ({
      input: { bookId, manifestationId, force },
      dependencies: {
        ...lookup(bookId, manifestationId),
        requestTranscript: force => requestBookTranscription({ ...transcript, createJob }, bookId, { ...transcription(manifestationId), force }),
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
        transaction: work => transaction(() => work()),
        deleteBook: () => catalog.deleteBook(bookId),
        reconcileBookView() {
          createJob({ type: "reconcile", payload: { bookViewOnly: true } });
        },
      },
      present: result => result,
    })),
    bindPrivate(releasesRouter.routes.list, listReleases, (_, input) => {
      const releases = releaseResponse(forBook, input.bookId);
      return {
        input: {},
        dependencies: { releaseIds: releases.releaseIds },
        present: ({ releaseIds }) => ({ releases: releases.present(releaseIds) }),
      };
    }),
  ];
}
