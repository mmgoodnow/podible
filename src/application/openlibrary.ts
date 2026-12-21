import type { LibraryBook } from "../app-types";
import type { OpenLibraryCandidate, OpenLibraryCoverCandidate } from "../library/openlibrary";
import { ApplicationError } from "./error";

type SearchPorts = {
  search(query: string, limit: number): Promise<OpenLibraryCandidate[]>;
  localIds(keys: string[]): Map<string, number>;
};

export async function findWorks(d: SearchPorts, input: { q: string; limit?: number }) {
  const results = await d.search(input.q.trim(), Math.min(input.limit ?? 50, 50));
  const local = d.localIds(results.map(book => book.openLibraryKey));
  return { results: results.map(book => ({ ...book, libraryBookId: local.get(book.openLibraryKey) })) };
}

type CoverLookup = Pick<LibraryBook, "title" | "author" | "identifiers">;
type CoverPorts = {
  lookup(): CoverLookup | null;
  candidates(book: CoverLookup, limit: number): Promise<OpenLibraryCoverCandidate[]>;
};

function requireBook<T>(book: T | null, bookId: number): T {
  if (!book) throw new ApplicationError(-32000, "Book not found", { error: "not_found", bookId });
  return book;
}

export async function findCovers(d: CoverPorts, input: { bookId: number; limit?: number }) {
  const book = requireBook(d.lookup(), input.bookId);
  return { results: await d.candidates(book, Math.min(input.limit ?? 50, 200)) };
}

type ChangeCover = {
  readBook(): LibraryBook | null;
  download(): Promise<string | null>;
  applyDownloaded(): void;
};

export async function setCover(d: ChangeCover, { bookId, coverId }: { bookId: number; coverId: number }) {
  requireBook(d.readBook(), bookId);
  const coverUrl = await d.download();
  if (!coverUrl) {
    throw new ApplicationError(-32000, "Open Library cover not found", { error: "cover_not_found", coverId });
  }
  d.applyDownloaded();
  return { book: requireBook(d.readBook(), bookId), cover: { coverId, coverUrl } };
}
