import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { settings } from "../persistence/accounts";
import { catalog as books } from "../persistence/books";
import type { LibraryBook } from "../../app-types";
import { findCovers, findWorks, setCover } from "../../application/openlibrary";
import { downloadCover } from "../../library/covers";
import { coverUrlFromId, findOpenLibraryCoverCandidates, searchOpenLibrary } from "../../library/openlibrary";
import { openLibraryRouter } from "../../rpc/openlibrary-router";
import { bindFields } from "./binding";

export function bindings(db: Database, jobs: LibraryStore) {
  const catalog = books(db, jobs);
  const config = settings(db, jobs.writeFence(db));
  const { routes } = openLibraryRouter;
  return [
    bindFields(routes.search, findWorks, ["q", "limit"], () => ({
      search: (query, limit) => searchOpenLibrary(query, limit),
      localIds: keys => catalog.bookIdsByOpenLibraryKey(keys),
    })),
    bindFields(routes.covers, findCovers, ["bookId", "limit"], (_, { bookId }) => ({
      lookup() {
        const book = catalog.getBook(bookId);
        return book && { title: book.title, author: book.author, identifiers: book.identifiers };
      },
      candidates: (book, limit) => findOpenLibraryCoverCandidates(book, limit),
    })),
    bindFields(routes.setCover, setCover, ["bookId", "coverId"], (_, { bookId, coverId }) => {
      let book: LibraryBook | null = null;
      let coverPath: string | null = null;
      return {
        readBook() {
          book = catalog.getBook(bookId);
          return book;
        },
        async download() {
          if (!book) throw new Error("Missing cover target");
          const url = coverUrlFromId(coverId);
          coverPath = await downloadCover(config.ensureSettings().libraryRoot, book, url);
          return coverPath ? url : null;
        },
        applyDownloaded() {
          if (!coverPath) throw new Error("Missing downloaded cover");
          catalog.updateBookMetadata(bookId, { coverPath });
        },
      };
    }),
  ];
}
