import { assertActive, type Lease } from "@podible/application/capabilities";
import { downloadCover } from "./covers";
import { queueMissingCoverGeneration } from "./cover-generation";
import { fetchOpenLibraryMetadata } from "./openlibrary";
import type { BookRow, LibraryBook } from "../app-types";
import type { Access } from "../runtime/store-ports";
import { runEffectId } from "../runtime/execution-effects";

export const CURRENT_OPENLIBRARY_METADATA_VERSION = 4;

export type OpenLibraryMetadataStatus = "current" | "stale" | "never_hydrated";

export function openLibraryMetadataStatus(book: BookRow): OpenLibraryMetadataStatus {
  if (book.openlibrary_metadata_version >= CURRENT_OPENLIBRARY_METADATA_VERSION) return "current";
  return book.openlibrary_hydrated_at ? "stale" : "never_hydrated";
}

export async function hydrateBookFromOpenLibrary(
  repo: Parameters<typeof queueMissingCoverGeneration>[0] & Access<"transaction">,
  book: LibraryBook,
  ctx?: Lease
): Promise<boolean> {
  assertActive(ctx);
  const metadata = await fetchOpenLibraryMetadata({
    title: book.title,
    author: book.author,
    openLibraryKey: book.identifiers.openlibrary ?? null,
  }).catch(() => null);
  assertActive(ctx);
  if (!metadata) return false;

  const mergedIdentifiers = {
    ...book.identifiers,
    ...(metadata.identifiers ?? {}),
  };

  const currentRow = repo.catalog.getBookRow(book.id);
  let coverPath = currentRow?.cover_path ?? null;
  if (!coverPath && metadata.coverUrl) {
    const identity = runEffectId(["metadata", book.id]);
    const filename = identity ? `.cover-metadata-${identity}` : "cover";
    const downloaded = await downloadCover(repo, book, metadata.coverUrl, filename);
    if (downloaded) {
      coverPath = downloaded;
    }
  }

  repo.transaction(() => {
    assertActive(ctx);
    const latest = repo.catalog.getBookRow(book.id);
    if (!latest) return;
    repo.catalog.updateBookMetadata(book.id, {
      coverPath: latest.cover_path ?? coverPath ?? null,
      publishedAt: metadata.publishedAt ?? book.publishedAt ?? null,
      description: metadata.description ?? book.description ?? null,
      descriptionHtml: metadata.descriptionHtml ?? book.descriptionHtml ?? null,
      language: metadata.language ?? null,
      identifiers: mergedIdentifiers,
      series: metadata.series ?? book.series,
      openLibraryMetadataVersion: CURRENT_OPENLIBRARY_METADATA_VERSION,
      openLibraryHydratedAt: new Date().toISOString(),
    });
    if (!latest.cover_path && !coverPath) queueMissingCoverGeneration(repo, book.id);
  });

  return true;
}
