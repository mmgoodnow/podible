import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { catalog as books } from "../persistence/books";
import type { LibraryBook } from "../../app-types";
import { findCovers, findWorks, setCover } from "../../application/openlibrary";
import { downloadCover } from "../../library/covers";
import { coverUrlFromId, findOpenLibraryCoverCandidates, searchOpenLibrary } from "../../library/openlibrary";
import { openLibraryRouter } from "../../rpc/openlibrary-router";
import { bindPrivate } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const catalog = books(db, jobs);
  const config = settings(db, jobs.writeFence(db));
  const { routes } = openLibraryRouter;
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
            coverPath = await downloadCover(config.ensureSettings().libraryRoot, book, url);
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
