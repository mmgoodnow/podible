import type { BookCatalog } from "./book-catalog";
import type { LibraryStore } from "../db/library-store";
import type { TestRequests } from "../media/test-requests";
import { bindHydration, type HydrationSource } from "./hydration-source";

import { hydrateBookFromOpenLibrary } from "./hydration";
import { resolveOpenLibraryCandidate } from "./openlibrary";
import { admitBookFormats } from "./service";

export async function createOrReuseBookFromOpenLibrary(
  repo: HydrationSource & Pick<LibraryStore, "transaction" | "admit"> & {
    testRequests: Pick<TestRequests, "mark" | "adopt">;
    catalog: Pick<BookCatalog, "findBookByOpenLibraryKey" | "findBookByTitleAuthor" | "recordRequest" | "createBook" | "getBook">;
  },
  openLibraryKey: string,
  options: { addedByUserId?: number | null; testOnly?: boolean } = {}
): Promise<{ bookId: number; acquisitionId: string | null; acquisitionIds: string[] }> {
  const resolved = await resolveOpenLibraryCandidate({ openLibraryKey });
  if (!resolved) {
    throw new Error("Open Library match not found");
  }

  const canonicalKey = resolved.identifiers.openlibrary ?? openLibraryKey.trim();
  const request = repo.transaction(() => {
    const existing =
      repo.catalog.findBookByOpenLibraryKey(canonicalKey) ??
      repo.catalog.findBookByTitleAuthor(resolved.title, resolved.author);

    if (existing && options.testOnly) throw new Error("Cannot test an existing book");
    if (existing) {
      if (options.addedByUserId != null) repo.catalog.recordRequest(existing.id, options.addedByUserId);
      else repo.testRequests.adopt("book", existing.id);
    }
    const book =
      existing ??
      repo.catalog.createBook({
        title: resolved.title,
        author: resolved.author,
        addedByUserId: options.addedByUserId ?? null,
      });

    repo.catalog.updateBookMetadata(book.id, {
      publishedAt: resolved.publishedAt ?? null,
      language: resolved.language ?? null,
      identifiers: resolved.identifiers,
      series: resolved.series,
    });

    if (options.testOnly) repo.testRequests.mark("book", book.id, book.id, options.addedByUserId ?? 0);
    return {bookId:book.id, ...admitBookFormats(repo,book.id)};
  });

  // Enrichment is optional. The stale metadata worker can retry it independently.
  const hydrated = repo.catalog.getBook(request.bookId);
  if (hydrated) {
    await hydrateBookFromOpenLibrary(bindHydration(repo, hydrated)).catch(() => false);
  }
  return request;
}
