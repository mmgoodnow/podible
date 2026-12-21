import type { LibraryBook, JobRow } from "../app-types";
import type { BookCatalog } from "./book-catalog";
import { queueMissingCoverGeneration } from "./cover-generation";
import { downloadCover } from "./covers";
import { hydrationPatch, type Hydration, type HydrationBook } from "./hydration";
import { fetchOpenLibraryMetadata } from "./openlibrary";

type Result = ReturnType<Hydration["publish"]>;
type CoverQueue = {
  catalog: Pick<BookCatalog, "getBookRow">;
  getSettings(): { agents: { apiKey: string } };
  listJobsByType(type: "cover_generation"): JobRow[];
  createJob(input: { type: "cover_generation"; bookId: number; maxAttempts: number; payload: { reason: "missing_cover" } }): JobRow;
};

export function bindCoverQueue(source: CoverQueue, bookId: number): Parameters<typeof queueMissingCoverGeneration>[0] {
  return {
    missing() {
      const book = source.catalog.getBookRow(bookId);
      return Boolean(book && !book.cover_path);
    },
    configured: () => Boolean(source.getSettings().agents.apiKey.trim()),
    pending: () => source.listJobsByType("cover_generation").find(job =>
      job.book_id === bookId && (job.status === "queued" || job.status === "running")),
    enqueue: () => source.createJob({ type: "cover_generation", bookId, maxAttempts: 2, payload: { reason: "missing_cover" } }),
  };
}

export type HydrationSource = Omit<CoverQueue, "getSettings"> & {
  catalog: Pick<BookCatalog, "getBookMetadata" | "updateBookMetadata">;
  getSettings(): { libraryRoot: string; agents: { apiKey: string } };
  transaction(commit: () => Result): Result;
};

// RPC creation, explicit rehydration, scanning and scheduled refresh all bind
// the same snapshot and compare it inside the same short write transaction.
export function bindHydration(source: HydrationSource, row: LibraryBook, active: () => void = () => {}): Hydration {
  const { id, title, author, publishedAt, description, descriptionHtml, language, identifiers, series } = row;
  const book: HydrationBook = { id, title, author, publishedAt, description, descriptionHtml, language, identifiers, series };
  return {
    active,
    lookup: () => fetchOpenLibraryMetadata({ title, author, openLibraryKey: identifiers.openlibrary ?? null }),
    cover: () => source.catalog.getBookRow(id)?.cover_path,
    download: url => downloadCover(source.getSettings().libraryRoot, book, url, `.cover-metadata-${crypto.randomUUID()}`, active),
    publish(metadata, path) {
      return source.transaction(() => {
        active();
        const latest = source.catalog.getBookMetadata(id);
        const patch = latest && hydrationPatch(book, latest, metadata, path);
        if (!patch) return null;
        const { cover_path } = source.catalog.updateBookMetadata(id, patch);
        if (!cover_path) queueMissingCoverGeneration(bindCoverQueue(source, id));
        return { cover_path };
      });
    },
  };
}
