import type { Access } from "../runtime/store-ports";
import { admitItem } from "@podible/engine/rules";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import type { MediaType, LibraryBook } from "../app-types";

export function requestedForJob(repo: Access<"reservationWanted" | "manuallyJoined">, jobId: number, bookId: number, media: MediaType) {
  return repo.reservationWanted(jobId, media + ":" + bookId) || repo.manuallyJoined(jobId,bookId,media);
}

export function bookDemand(repo: Access<"getJsonState"> & {
  catalog: Pick<Access<"catalog">["catalog"], "claims">; retention: Pick<Access<"retention">["retention"],"suspended"> },
  book: Pick<LibraryBook, "id" | "audioStatus" | "ebookStatus" | "addedAt">, media: MediaType, canReview: boolean) {
  return admitItem({
    item: { media, id: book.id }, evicted: repo.retention.suspended(media+":"+book.id),
    claims: repo.catalog.claims(book),
  }, {
    available: (media === "audio" ? book.audioStatus : book.ebookStatus) === "imported",
    allowReplacement: () => canReview && bookAutomaticUpgradeAllowed(repo, book.id, media),
  });
}
