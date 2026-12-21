import type { Claim } from "@podible/engine/demand";
import { admitItem } from "@podible/engine/rules";
import { bookAutomaticUpgradeAllowed } from "../library/quality-intent";
import type { MediaType, LibraryBook } from "../app-types";

export function requestedForJob(repo: {
  reservationWanted(jobId: number, item: string): boolean;
  manuallyJoined(jobId: number, bookId: number, media: MediaType): boolean;
}, jobId: number, bookId: number, media: MediaType) {
  return repo.reservationWanted(jobId, media + ":" + bookId) || repo.manuallyJoined(jobId,bookId,media);
}

export function bookDemand(repo: {
  getJsonState(key: string): unknown;
  catalog: { claims(book: Pick<LibraryBook, "id" | "addedAt">): Claim[] };
  retention: { suspended(item: string): boolean };
},
  book: Pick<LibraryBook, "id" | "audioStatus" | "ebookStatus" | "addedAt">, media: MediaType, canReview: boolean) {
  return admitItem({
    item: { media, id: book.id }, evicted: repo.retention.suspended(media+":"+book.id),
    claims: repo.catalog.claims(book),
  }, {
    available: (media === "audio" ? book.audioStatus : book.ebookStatus) === "imported",
    allowReplacement: () => canReview && bookAutomaticUpgradeAllowed(repo, book.id, media),
  });
}
