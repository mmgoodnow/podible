import { processLocalFiles } from "../../application/import";
import { localFileSource, reconcileDownloaded } from "../../runtime/persistence/engine-import";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { providers as transferProviders } from "../lifecycle/providers";
import { observeLibraryFiles } from "../../runtime/persistence/engine-recovery";
import { reconcileViews } from "../../runtime/persistence/engine-view";
import { assets as bookAssets, bookReleases, catalog as bookCatalog, chapters as chapterStore } from "../../runtime/persistence/books";
import path from "node:path";
import type { AppSettings } from "@podible/application/settings-schema";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import type { BookAssets } from "../../library/book-assets";
import type { BookCatalog } from "../../library/book-catalog";
import type { BookStorageRepo } from "../../library/book-storage";
import {
  chapterInputs, chapterPayload, extractChunkClip, loadEpubEntries, transcribeChunk,
  type ChapterAnalysisContext, type ChapterAnalysisDeps,
} from "../../library/chapter-analysis";
import { runAgenticChapterCurationDetailed } from "../../library/chapter-curation";
import {
  buildGeneratedCoverPrompt, coverArtifacts, generateImage, processCoverGenerationJob,
  queueMissingCoverGeneration, watermarkGeneratedCover, type CoverGenerationDeps,
} from "../../library/cover-generation";
import { CURRENT_OPENLIBRARY_METADATA_VERSION, hydrateBookFromOpenLibrary } from "../../library/hydration";
import { bindCoverQueue, bindHydration, type HydrationSource } from "../../library/hydration-source";
import { importScannedFiles, type LibraryScan } from "../../library/scanner";
import { bind, methods, provider, writes } from "../binding";
import type { Turn } from "../turn";
import { advanceChapters, chapterDecisions, readChapterCursor } from "../chapter-operation";
import { processFullLibraryRefreshJob, processReconcileJob } from "../maintenance";
import { processMetadataHydrationJob } from "../metadata-hydration";

function hydration(books: BookCatalog, repository: LibraryStore, providers: Providers): HydrationSource {
  return {
    catalog: methods(books, "getBookRow", "getBookMetadata", "updateBookMetadata"),
    getSettings: providers.getSettings,
    ...methods(repository, "transaction", "listJobsByType", "schedule"),
  };
}

type Providers = {
  getSettings(): AppSettings;
  onLog?: (message: string) => void;
  chapterDeps?: Partial<ChapterAnalysisDeps>;
  coverDeps?: Partial<CoverGenerationDeps>;
};

export function viewReads(books: Pick<BookCatalog, "listAllBooks">,
  files: Pick<BookAssets, "listAssetsByBook" | "getAssetFiles">): BookStorageRepo {
  return {
    catalog: {
      listAllBooks: () => books.listAllBooks().map(({ id, title, author }) => ({ id, title, author })),
    },
    assets: {
      listAssetsByBook: id => files.listAssetsByBook(id).map(({ id, manifestation_id }) => ({ id, manifestation_id })),
      getAssetFiles: id => files.getAssetFiles(id).map(({ id, path, size, source_path, identity_path, start }) =>
        ({ id, path, size, source_path, identity_path, start })),
    },
  };
}

function storage(books: BookCatalog, files: BookAssets, turn: Turn<"reconcile" | "full_library_refresh">) {
  const { catalog, assets } = viewReads(books, files);
  return { catalog, assets: { ...assets, ...writes(turn, files, "relocateAssetFile") } };
}

function libraryScan(catalog: BookCatalog, assets: BookAssets, source: HydrationSource, turn: Turn<"full_library_refresh">, libraryRoot: string): LibraryScan {
  const active = turn.active;
  const tracked = (path: string) => assets.hasAssetFilePath(path);
  return {
    libraryRoot, active, tracked, storage: storage(catalog, assets, turn),
    discover(title, author) {
      const directory = path.join(libraryRoot, author, title);
      const { id, created } = turn.transaction(() => {
        const existing = catalog.findBookByTitleAuthor(title, author);
        return { id: (existing ?? catalog.createBook({ title, author })).id, created: !existing };
      });
      return {
        id, created,
        async hydrate() {
          active();
          const book = catalog.getBook(id);
          if (!book) throw new Error(`Scanned book ${id} was removed during refresh`);
          await hydrateBookFromOpenLibrary(bindHydration(source, book, active));
        },
        setCover(coverPath) {
          if (path.dirname(coverPath) !== directory) throw Error("Cover outside scanned book");
          turn.transaction(() => { catalog.updateBookMetadata(id, { coverPath }); });
        },
        async importFiles(media, files, reason) {
          active();
          const book = catalog.getBookRow(id);
          if (!book) throw Error("Missing book during import");
          if (files.some(file => path.dirname(file.sourcePath) !== directory)) throw Error("File outside scanned book");
          await importScannedFiles({ id, title: book.title, author: book.author, word_count: book.word_count },
            media, files, reason, directory, libraryRoot, {
              active, tracked, transaction: commit => turn.transaction(commit),
              publish(kind, item, verified, wordCount) {
                const edition = assets.addManifestation({ bookId: id, kind, preferredScore: PENDING_EDITION_SCORE, language: null });
                assets.addAsset({ ...item, bookId: id, manifestationId: edition.id, sourceReleaseId: null });
                if (assets.promoteLocal(edition, verified) && wordCount !== null)
                  catalog.updateBookMetadata(id, { wordCount });
              },
            });
        },
      };
    },
  };
}

function coverTarget(books: BookCatalog, providers: Providers, turn: Turn<"cover_generation">) {
  const bookId = turn.book_id;
  const book = bookId ? books.getBookRow(bookId) : null;
  if (!bookId || !book || book.cover_path) return null;
  const { agents: { apiKey, timeoutMs }, feed: { title }, libraryRoot } = providers.getSettings();
  const artifacts = coverArtifacts(libraryRoot, book);
  const { coverPath } = artifacts;
  const overrides = providers.coverDeps;
  const currentCover = () => {
    const row = books.getBookRow(bookId);
    if (!row) throw new Error(`Book ${bookId} no longer exists`);
    return row.cover_path;
  };
  return {
    ...artifacts, currentCover,
    generateImage: provider(turn, () => overrides?.generateImage
      ? overrides.generateImage() : generateImage(buildGeneratedCoverPrompt(book, title), apiKey, timeoutMs)),
    watermark: provider(turn, (bytes: Uint8Array) => overrides?.watermark
      ? overrides.watermark(bytes) : watermarkGeneratedCover(bytes)),
    publishIfMissing: () => turn.transaction(() => currentCover() ||
      books.updateBookMetadata(bookId, { coverPath }).cover_path || coverPath),
  };
}

function chapters(db: Database, repository: LibraryStore, providers: Providers, turn: Turn<"chapter_analysis">): {
  dependencies: Parameters<typeof advanceChapters>[0]; input: Parameters<typeof advanceChapters>[1];
} {
  const { book_id, input_json: payload_json, receipt: id, attempt_count } = turn;
  const assets = methods(bookAssets(db, repository), "editions", "getManifestationWithContainers", "getAssetWithFiles");
  const inputs = () => chapterInputs({ assets }, { book_id, payload_json });
  const assertOperationActive = turn.active;
  if (turn.stage === "identify")
    return { dependencies: { stage: "identify", inputs, assertOperationActive }, input: undefined };
  if (turn.stage !== "transcribe" && turn.stage !== "curate") throw new Error("Invalid chapter operation");
  const { manifestationId } = chapterPayload.parse(JSON.parse(payload_json ?? "null"));
  const books = bookCatalog(db, repository), analysis = chapterStore(db, repository.writeFence(db));
  const saved = readChapterCursor(turn.stage, turn.state_json);
  const { fingerprint, ebook, transcript } = saved;
  const input = { id, attempt_count, fingerprint, ebook, transcript };
  const { apiKey, timeoutMs } = providers.getSettings().agents;
  const overrides = providers.chapterDeps;
  const loadEntries = provider(turn, (file: string) => overrides?.loadEpubEntries
    ? overrides.loadEpubEntries(file) : loadEpubEntries(file));
  const reads = {
    inputs, assertOperationActive, onLog: providers.onLog && ((message: string) => providers.onLog!(message)),
    book() {
      const book = book_id ? books.getBookRow(book_id) : null;
      return book && { id: book.id, title: book.title, author: book.author, language: book.language };
    },
    transcript() {
      const row = analysis.transcript(manifestationId);
      return row && { status: row.status, fingerprint: row.fingerprint, transcript_path: row.transcript_path };
    },
    analysisStatus: () => analysis.analysis(manifestationId)?.status ?? null,
    saveAnalysis(value: Parameters<ChapterAnalysisContext["saveAnalysis"]>[0]) {
      turn.transaction(() => { analysis.saveAnalysis({ ...value, manifestationId }); });
    },
  };
  if (turn.stage === "transcribe") return {
    input, dependencies: {
      ...reads, stage: "transcribe",
      saveTranscript(value) {
        turn.transaction(() => { analysis.saveTranscript({ ...value, manifestationId }); });
      },
      transcription: apiKey.trim() ? {
        loadEpubEntries: loadEntries,
        extractChunkClip: provider(turn, args => overrides?.extractChunkClip ? overrides.extractChunkClip(args) : extractChunkClip(args)),
        transcribeChunk: provider(turn, (language, clip, prompt) => overrides?.transcribeChunk
          ? overrides.transcribeChunk(language, clip, prompt) : transcribeChunk(apiKey, timeoutMs, language, clip, prompt)),
      } : null,
    },
  };
  return {
    input, dependencies: {
      ...reads, stage: "curate",
      decisions: chapterDecisions(saved, state => { turn.active(); turn.checkpoint(state); }),
      curation: apiKey.trim() ? {
        loadEpubEntries: loadEntries,
        runAgenticCuration: provider(turn, ctx => overrides?.runAgenticCuration
          ? overrides.runAgenticCuration(ctx) : runAgenticChapterCurationDetailed(ctx, { apiKey, timeoutMs })),
      } : null,
    },
  };
}

export function bindings(db: Database, providers: Providers) {
  function viewScan<K extends "movie_reconcile" | "tv_reconcile">(kind: K, family: "movie" | "tv") {
    return bind(kind, async ({ observe }: { observe(): Promise<void> }) => {
      await observe();
      return "done" as const;
    }, (turn,store) => ({
      dependencies: { observe: async () => {
        await observeLibraryFiles(db,store,family==="movie"?"movies":"tv",turn.active,
          ()=>transferProviders(providers.getSettings(),family));
        await reconcileViews(db, family, providers.getSettings(), turn.active);
      } },
      input: undefined,
    }));
  }
  return [
    viewScan("movie_reconcile", "movie"),
    viewScan("tv_reconcile", "tv"),
    bind("local_files", processLocalFiles, (turn, store) => ({
      dependencies: localFileSource(db, store, turn, providers.getSettings().libraryRoot, turn.active), input: undefined,
    })),
    bind("reconcile", processReconcileJob, (turn, repository) => {
      const books = bookCatalog(db, repository), files = bookAssets(db, repository);
      const libraryRoot = providers.getSettings().libraryRoot;
      const active = turn.active;
      if (JSON.parse(turn.input_json ?? "null")?.bookViewOnly === true)
        return { dependencies: { libraryRoot, active, view: viewReads(books, files) }, input: undefined };
      const releases = bookReleases(db, repository.writeFence(db));
      return {
        dependencies: {
          libraryRoot, active, storage: storage(books, files, turn),
          observeFiles:()=>observeLibraryFiles(db,repository,"books",active,()=>transferProviders(providers.getSettings(),"audiobook")),
          downloadedWithoutAssets: () => releases.downloadedWithoutAssets().map(({ id }) => ({
            enqueueIfEligible() {
              turn.transaction(() => reconcileDownloaded(db, repository, id));
            },
          })),
        }, input: undefined,
      };
    }),
    bind("full_library_refresh", processFullLibraryRefreshJob, (turn, repository) => {
      const books = bookCatalog(db, repository);
      const source = hydration(books, repository, providers);
      return {
        dependencies: {
          scan: libraryScan(books, bookAssets(db, repository), source, turn, providers.getSettings().libraryRoot),
          coverCandidates: () => books.listAllBooks().map(({ id }) => ({
            enqueueIfMissing() {
              turn.transaction(() => { queueMissingCoverGeneration(bindCoverQueue(source, id)); });
            },
          })),
        }, input: undefined,
      };
    }),
    bind("metadata_hydration", processMetadataHydrationJob, (turn, repository) => {
      const books = bookCatalog(db, repository);
      const source = hydration(books, repository, providers);
      return {
        dependencies: {
          active: turn.active, onLog: providers.onLog && (message => providers.onLog!(message)),
          stale: () => books.listBooksWithStaleOpenLibraryMetadata(CURRENT_OPENLIBRARY_METADATA_VERSION)
            .map(({ id }) => ({
              id, hydrate: provider(turn, async () => {
                const book = books.getBook(id);
                return book ? hydrateBookFromOpenLibrary(bindHydration(source, book, turn.active)) : null;
              }),
            })),
        }, input: turn.receipt,
      };
    }),
    bind("cover_generation", processCoverGenerationJob, (turn, repository) => ({
      dependencies: {
        active: turn.active, onLog: providers.onLog && (message => providers.onLog!(message)),
        target: coverTarget(bookCatalog(db, repository), providers, turn),
      }, input: turn.receipt,
    })),
    bind("chapter_analysis", advanceChapters, (turn, repository) => chapters(db, repository, providers, turn)),
  ] as const;
}
