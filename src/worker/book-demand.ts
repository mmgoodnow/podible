import { admitItem } from "@podible/engine/rules";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import type { BooksRepo } from "../repo";
import type { MediaType, LibraryBook } from "../app-types";

export function requestedForJob(repo: BooksRepo, jobId: number, bookId: number, media: MediaType) {
  return repo.reservationWanted(jobId, media + ":" + bookId) || repo.manuallyJoined(jobId,bookId,media);
}

export function bookDemand(repo: Pick<BooksRepo, "getJsonState"> & {
  catalog: Pick<BooksRepo["catalog"], "claims">; retention: Pick<BooksRepo["retention"],"suspended"> },
  book: Pick<LibraryBook, "id" | "audioStatus" | "ebookStatus" | "addedAt">, media: MediaType, canReview: boolean) {
  return admitItem({
    item: { media, id: book.id }, evicted: repo.retention.suspended(media+":"+book.id),
    claims: repo.catalog.claims(book),
  }, {
    available: (media === "audio" ? book.audioStatus : book.ebookStatus) === "imported",
    allowReplacement: () => canReview && bookAutomaticUpgradeAllowed(repo, book.id, media),
  });
}
