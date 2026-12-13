import { admitItem } from "@podible/engine/rules";
import { bookAutomaticUpgradeAllowed } from "../library/quality-state";
import type { BooksRepo } from "../repo";
import type { MediaType, LibraryBook } from "../app-types";

export function bookDemand(repo: Pick<BooksRepo, "getJsonState">,
  book: Pick<LibraryBook, "id" | "audioStatus" | "ebookStatus">, media: MediaType, canReview: boolean) {
  return admitItem({ media, id: book.id }, {
    requested: true,
    available: (media === "audio" ? book.audioStatus : book.ebookStatus) === "imported",
    allowReplacement: () => canReview && bookAutomaticUpgradeAllowed(repo, book.id, media),
  });
}
