import path from "node:path";
import type { AppSettings } from "@podible/application/settings-schema";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import type { JobRow } from "../../app-types";
import type { BookAssets } from "../../library/book-assets";
import type { BookCatalog } from "../../library/book-catalog";
import type { BookReleases } from "../../library/book-releases";
import type { BookStorageRepo } from "../../library/book-storage";
import type { ChapterStore } from "../../library/chapter-store";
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
import { bind, methods, provider, writes, type Turn } from "../binding";
import { advanceChapters, chapterDecisions, readChapterCursor } from "../chapter-operation";
import { processFullLibraryRefreshJob, processReconcileJob } from "../maintenance";
import { processMetadataHydrationJob } from "../metadata-hydration";

type Sources = HydrationSource & {
  catalog: Pick<BookCatalog, "getBook" | "listAllBooks" | "listBooksWithStaleOpenLibraryMetadata" |
    "findBookByTitleAuthor" | "createBook">;
  assets: Pick<BookAssets, "listAssetsByBook" | "getAssetFiles" | "relocateAssetFile" | "hasAssetFilePath" |
    "addManifestation" | "addAsset" | "promoteLocal" | "editions" | "getAssetWithFiles" | "getManifestationWithContainers">;
  bookReleases: Pick<BookReleases, "downloadedWithoutAssets" | "importCandidate">;
  chapters: Pick<ChapterStore, "transcript" | "analysis" | "saveTranscript" | "saveAnalysis">;
  createJob(input: { type: "import"; releaseId: number; bookId: number; payload: { reason: "reconcile" } }): JobRow;
};
type Providers = {
  getSettings(): AppSettings;
  onLog?: (message: string) => void;
  chapterDeps?: Partial<ChapterAnalysisDeps>;
  coverDeps?: Partial<CoverGenerationDeps>;
};

function viewReads(source: Sources): BookStorageRepo {
  return {
    catalog: {
      listAllBooks: () => source.catalog.listAllBooks().map(({ id, title, author }) => ({ id, title, author })),
    },
    assets: {
      listAssetsByBook: id => source.assets.listAssetsByBook(id).map(({ id, manifestation_id }) => ({ id, manifestation_id })),
      getAssetFiles: id => source.assets.getAssetFiles(id).map(({ id, path, size, source_path, identity_path, start }) =>
        ({ id, path, size, source_path, identity_path, start })),
    },
  };
}

function storage(source: Sources, turn: Turn<"reconcile" | "full_library_refresh">) {
  const { catalog, assets } = viewReads(source);
  return { catalog, assets: { ...assets, ...writes(turn, source.assets, "relocateAssetFile") } };
}

function libraryScan(source: Sources, turn: Turn<"full_library_refresh">, libraryRoot: string): LibraryScan {
  const { assets, catalog } = source;
  const active = turn.active;
  const tracked = (path: string) => assets.hasAssetFilePath(path);
  return {
    libraryRoot, active, tracked, storage: storage(source, turn),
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

function coverTarget(source: Sources, providers: Providers, turn: Turn<"cover_generation">) {
  const bookId = turn.job.book_id;
  const book = bookId ? source.catalog.getBookRow(bookId) : null;
  if (!bookId || !book || book.cover_path) return null;
  const { agents: { apiKey, timeoutMs }, feed: { title }, libraryRoot } = providers.getSettings();
  const artifacts = coverArtifacts(libraryRoot, book);
  const { coverPath } = artifacts;
  const overrides = providers.coverDeps;
  const currentCover = () => {
    const row = source.catalog.getBookRow(bookId);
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
      source.catalog.updateBookMetadata(bookId, { coverPath }).cover_path || coverPath),
  };
}

function chapters(source: Sources, providers: Providers, turn: Turn<"chapter_analysis">): {
  dependencies: Parameters<typeof advanceChapters>[0]; input: Parameters<typeof advanceChapters>[1];
} {
  const { book_id, payload_json, id, attempt_count } = turn.job;
  const assets = methods(source.assets, "editions", "getManifestationWithContainers", "getAssetWithFiles");
  const inputs = () => chapterInputs({ assets }, { book_id, payload_json });
  const assertOperationActive = turn.active;
  if (turn.stage === "identify")
    return { dependencies: { stage: "identify", inputs, assertOperationActive }, input: undefined };
  if (turn.stage !== "transcribe" && turn.stage !== "curate") throw new Error("Invalid chapter operation");
  const { manifestationId } = chapterPayload.parse(JSON.parse(payload_json ?? "null"));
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
      const book = book_id ? source.catalog.getBookRow(book_id) : null;
      return book && { id: book.id, title: book.title, author: book.author, language: book.language };
    },
    transcript() {
      const row = source.chapters.transcript(manifestationId);
      return row && { status: row.status, fingerprint: row.fingerprint, transcript_path: row.transcript_path };
    },
    analysisStatus: () => source.chapters.analysis(manifestationId)?.status ?? null,
    saveAnalysis(value: Parameters<ChapterAnalysisContext["saveAnalysis"]>[0]) {
      turn.transaction(() => { source.chapters.saveAnalysis({ ...value, manifestationId }); });
    },
  };
  if (turn.stage === "transcribe") return {
    input, dependencies: {
      ...reads, stage: "transcribe",
      saveTranscript(value) {
        turn.transaction(() => { source.chapters.saveTranscript({ ...value, manifestationId }); });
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

export function bindings(source: Sources, providers: Providers) {
  return [
    bind("reconcile", processReconcileJob, turn => {
      const libraryRoot = providers.getSettings().libraryRoot;
      const active = turn.active;
      if (JSON.parse(turn.job.payload_json ?? "null")?.bookViewOnly === true)
        return { dependencies: { libraryRoot, active, view: viewReads(source) }, input: undefined };
      return {
        dependencies: {
          libraryRoot, active, storage: storage(source, turn),
          downloadedWithoutAssets: () => source.bookReleases.downloadedWithoutAssets().map(({ id }) => ({
            enqueueIfEligible() {
              turn.transaction(() => {
                const current = source.bookReleases.importCandidate(id);
                if (current) source.createJob({
                  type: "import", releaseId: id, bookId: current.bookId, payload: { reason: "reconcile" },
                });
              });
            },
          })),
        }, input: undefined,
      };
    }),
    bind("full_library_refresh", processFullLibraryRefreshJob, turn => ({
      dependencies: {
        scan: libraryScan(source, turn, providers.getSettings().libraryRoot),
        coverCandidates: () => source.catalog.listAllBooks().map(({ id }) => ({
          enqueueIfMissing() {
            turn.transaction(() => { queueMissingCoverGeneration(bindCoverQueue(source, id)); });
          },
        })),
      }, input: undefined,
    })),
    bind("metadata_hydration", processMetadataHydrationJob, turn => ({
      dependencies: {
        active: turn.active, onLog: providers.onLog && (message => providers.onLog!(message)),
        stale: () => source.catalog.listBooksWithStaleOpenLibraryMetadata(CURRENT_OPENLIBRARY_METADATA_VERSION)
          .map(({ id }) => ({
            id, hydrate: provider(turn, async () => {
              const book = source.catalog.getBook(id);
              return book ? hydrateBookFromOpenLibrary(bindHydration(source, book, turn.active)) : null;
            }),
          })),
      }, input: turn.job.id,
    })),
    bind("cover_generation", processCoverGenerationJob, turn => ({
      dependencies: {
        active: turn.active, onLog: providers.onLog && (message => providers.onLog!(message)),
        target: coverTarget(source, providers, turn),
      }, input: turn.job.id,
    })),
    bind("chapter_analysis", advanceChapters, turn => chapters(source, providers, turn)),
  ] as const;
}
