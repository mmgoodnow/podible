import { assertActive, type Lease } from "@podible/application/capabilities";
import { rm } from "node:fs/promises";
import { isDeepStrictEqual } from "node:util";
import { downloadCover } from "./covers";
import { queueMissingCoverGeneration } from "./cover-generation";
import { fetchOpenLibraryMetadata } from "./openlibrary";
import type { BookRow, LibraryBook } from "../app-types";
import type { Access } from "../runtime/store-ports";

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

  const currentRow = repo.catalog.getBookRow(book.id);
  if (!currentRow) return false;
  // Never write the manual cover or another in-flight lookup's file. Only
  // the transaction below decides which download becomes visible.
  const coverPath = !currentRow.cover_path && metadata.coverUrl
    ? await downloadCover(repo, book, metadata.coverUrl, `.cover-metadata-${crypto.randomUUID()}`)
    : null;

  const commit = () => {
    assertActive(ctx);
    const latest = repo.catalog.getBookMetadata(book.id);
    if (!latest || latest.identifiers.openlibrary !== book.identifiers.openlibrary) return null;

    // Refresh stale values (including clearing unconfirmed language/series)
    // only where another writer has not edited them during provider or file I/O.
    const descriptionUnchanged = latest.description === book.description && latest.description_html === book.descriptionHtml;
    const identifiers = Object.fromEntries(Object.entries(metadata.identifiers ?? {})
      .filter(([key]) => latest.identifiers[key] === book.identifiers[key]));
    const updated = repo.catalog.updateBookMetadata(book.id, {
      coverPath: latest.cover_path ? undefined : coverPath,
      publishedAt: latest.published_at === book.publishedAt ? metadata.publishedAt : undefined,
      description: descriptionUnchanged ? metadata.description : undefined,
      descriptionHtml: descriptionUnchanged ? metadata.descriptionHtml : undefined,
      language: latest.language === book.language ? metadata.language ?? null : undefined,
      identifiers,
      series: isDeepStrictEqual(latest.series, book.series) ? metadata.series : undefined,
      openLibraryMetadataVersion: CURRENT_OPENLIBRARY_METADATA_VERSION,
      openLibraryHydratedAt: new Date().toISOString(),
    });
    if (!updated.cover_path) queueMissingCoverGeneration(repo, book.id);
    return updated;
  };

  let saved: BookRow | null = null;
  try {
    saved = repo.transaction(commit);
    return saved !== null;
  } finally {
    if (coverPath && saved?.cover_path !== coverPath) await rm(coverPath, { force: true });
  }
}
