import { BooksRepo } from "../repo";

import { hydrateBookFromOpenLibrary } from "./hydration";
import { resolveOpenLibraryCandidate } from "./openlibrary";
import { triggerAutoAcquire } from "./service";

export async function createOrReuseBookFromOpenLibrary(
  repo: BooksRepo,
  openLibraryKey: string,
  options: { addedByUserId?: number | null; testOnly?: boolean } = {}
): Promise<{ bookId: number; acquisitionJobId: number }> {
  const resolved = await resolveOpenLibraryCandidate({ openLibraryKey });
  if (!resolved) {
    throw new Error("Open Library match not found");
  }

  const canonicalKey = resolved.identifiers.openlibrary ?? openLibraryKey.trim();
  const bookId = repo.transaction(() => {
    const existing =
      repo.catalog.findBookByOpenLibraryKey(canonicalKey) ??
      repo.catalog.findBookByTitleAuthor(resolved.title, resolved.author);

    if (existing && options.testOnly) throw new Error("Cannot test an existing book");
    if (existing) repo.testRequests.adopt("book", existing.id);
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
    return book.id;
  });

  const hydrated = repo.catalog.getBook(bookId);
  if (hydrated) {
    await hydrateBookFromOpenLibrary(repo, hydrated);
  }

  const acquisitionJobId = await triggerAutoAcquire(repo, bookId);
  return { bookId, acquisitionJobId };
}
