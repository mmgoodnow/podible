import { admitItem } from "@podible/engine/rules";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import type { BooksRepo } from "../repo";
import type { MediaType, LibraryBook } from "../app-types";

export function requestedForJob(repo: BooksRepo, jobId: number, bookId: number, media: MediaType) {
  const wanted = repo.reservationWanted(jobId, media + ":" + bookId);
  if (wanted !== null) return wanted;
  const book = repo.catalog.getBookRow(bookId);
  return !!book && repo.catalog.claims({ id:book.id, addedAt:book.added_at }).length > 0;
}

export function bookDemand(repo: Pick<BooksRepo, "getJsonState"> & { catalog: Pick<BooksRepo["catalog"], "claims"> },
  book: Pick<LibraryBook, "id" | "audioStatus" | "ebookStatus" | "addedAt">, media: MediaType, canReview: boolean) {
  return admitItem({
    item: { media, id: book.id }, evicted: false,
    claims: repo.catalog.claims(book),
  }, {
    available: (media === "audio" ? book.audioStatus : book.ebookStatus) === "imported",
    allowReplacement: () => canReview && bookAutomaticUpgradeAllowed(repo, book.id, media),
  });
}
