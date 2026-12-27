import type { MediaType } from "../app-types";

export const bookManualSelectionKey = (bookId: number, media: MediaType) => `book-quality-manual:${bookId}:${media}`;
export function hasManualBookSelection(repo: { getJsonState(key: string): unknown }, bookId: number, media: MediaType): boolean {
  return repo.getJsonState(bookManualSelectionKey(bookId, media)) !== null;
}
