import { rm } from "node:fs/promises";
import { isDeepStrictEqual } from "node:util";
import type { OpenLibraryMetadata } from "./openlibrary";
import type { BookRow, BookSeriesMembership, LibraryBook } from "../app-types";

export const CURRENT_OPENLIBRARY_METADATA_VERSION = 4;

export type OpenLibraryMetadataStatus = "current" | "stale" | "never_hydrated";

export function openLibraryMetadataStatus(book: BookRow): OpenLibraryMetadataStatus {
  if (book.openlibrary_metadata_version >= CURRENT_OPENLIBRARY_METADATA_VERSION) return "current";
  return book.openlibrary_hydrated_at ? "stale" : "never_hydrated";
}

export type HydrationBook = Pick<LibraryBook, "id" | "title" | "author" | "publishedAt" | "description" |
  "descriptionHtml" | "language" | "identifiers" | "series">;
type Latest = Pick<BookRow, "cover_path" | "published_at" | "description" | "description_html" | "language"> &
  { identifiers: Record<string, string>; series: BookSeriesMembership[] };

// Compare the original snapshot with the row locked for publication. Edits
// made during provider or file I/O must take precedence, including removals.
export function hydrationPatch(book: HydrationBook, latest: Latest, metadata: OpenLibraryMetadata, coverPath: string | null) {
  if (latest.identifiers.openlibrary !== book.identifiers.openlibrary) return null;
  const descriptionUnchanged = latest.description === book.description && latest.description_html === book.descriptionHtml;
  const identifiers = Object.fromEntries(Object.entries(metadata.identifiers ?? {})
    .filter(([key]) => latest.identifiers[key] === book.identifiers[key]));
  return {
    coverPath: latest.cover_path ? undefined : coverPath,
    publishedAt: latest.published_at === book.publishedAt ? metadata.publishedAt : undefined,
    description: descriptionUnchanged ? metadata.description : undefined,
    descriptionHtml: descriptionUnchanged ? metadata.descriptionHtml : undefined,
    language: latest.language === book.language ? metadata.language ?? null : undefined,
    identifiers,
    series: isDeepStrictEqual(latest.series, book.series) ? metadata.series : undefined,
    openLibraryMetadataVersion: CURRENT_OPENLIBRARY_METADATA_VERSION,
    openLibraryHydratedAt: new Date().toISOString(),
  };
}

export type Hydration = {
  active(): void;
  lookup(): Promise<OpenLibraryMetadata | null>;
  cover(): string | null | undefined;
  download(url: string): Promise<string | null>;
  publish(metadata: OpenLibraryMetadata, path: string | null): { cover_path: string | null } | null;
};

export async function hydrateBookFromOpenLibrary(target: Hydration): Promise<boolean> {
  target.active();
  const metadata = await target.lookup().catch(() => null);
  target.active();
  if (!metadata) return false;
  const existing = target.cover();
  if (existing === undefined) return false;
  // Only this download is disposable, never the manual cover or a concurrent lookup's file.
  const coverPath = !existing && metadata.coverUrl ? await target.download(metadata.coverUrl) : null;
  let saved: { cover_path: string | null } | null = null;
  try {
    target.active();
    saved = target.publish(metadata, coverPath);
    return saved !== null;
  } finally {
    if (coverPath && saved?.cover_path !== coverPath) await rm(coverPath, { force: true });
  }
}
