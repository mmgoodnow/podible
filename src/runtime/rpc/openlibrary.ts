import type { LibraryBook } from "../../app-types";
import { findCovers, findWorks, setCover } from "../../application/openlibrary";
import type { BookCatalog } from "../../library/book-catalog";
import { downloadCover } from "../../library/covers";
import { coverUrlFromId, findOpenLibraryCoverCandidates, searchOpenLibrary } from "../../library/openlibrary";
import { openLibraryRouter } from "../../rpc/openlibrary-router";
import { bindPrivate, type RpcServices } from "./binding";

type Sources = {
  getSettings(): { libraryRoot: string };
  catalog: Pick<BookCatalog, "bookIdsByOpenLibraryKey" | "getBook" | "updateBookMetadata">;
};

export function bindings(store: Sources, _services: RpcServices) {
  const { routes } = openLibraryRouter;
  const { catalog } = store;
  return [
    bindPrivate(routes.search, findWorks, (_, { q, limit }) => ({
      input: { q, limit },
      dependencies: {
        search: (query, limit) => searchOpenLibrary(query, limit),
        localIds: keys => catalog.bookIdsByOpenLibraryKey(keys),
      },
      present: result => result,
    })),
    bindPrivate(routes.covers, findCovers, (_, { bookId, limit }) => ({
      input: { bookId, limit },
      dependencies: {
        lookup() {
          const book = catalog.getBook(bookId);
          return book && { title: book.title, author: book.author, identifiers: book.identifiers };
        },
        candidates: (book, limit) => findOpenLibraryCoverCandidates(book, limit),
      },
      present: result => result,
    })),
    bindPrivate(routes.setCover, setCover, (_, { bookId, coverId }) => {
      let book: LibraryBook | null = null;
      let coverPath: string | null = null;
      return {
        input: { bookId, coverId },
        dependencies: {
          readBook() {
            book = catalog.getBook(bookId);
            return book;
          },
          async download() {
            if (!book) throw new Error("Missing cover target");
            const url = coverUrlFromId(coverId);
            coverPath = await downloadCover(store.getSettings().libraryRoot, book, url);
            return coverPath ? url : null;
          },
          applyDownloaded() {
            if (!coverPath) throw new Error("Missing downloaded cover");
            catalog.updateBookMetadata(bookId, { coverPath });
          },
        },
        present: result => result,
      };
    }),
  ];
}
