import { randomUUID } from "node:crypto";

import type { AssetRow, LibraryBook, MediaType } from "../app-types";
import type { OpenLibraryCandidate } from "../library/openlibrary";
import { pseudoProgressForBook } from "../library/progress";
import { deriveBookStatus } from "../library/status";
import { ApplicationError } from "./error";
import { viewerState } from "./viewer";
import { refreshLibrary } from "./library-refresh";
import type { MovieRequestView } from "../movies/contracts";
import type { LibraryPlayback } from "./playback";
import type { CurrentProfile } from "./profile";
import { enrichLibraryBookProgress } from "./progress";
import type { Edition, QueuedSelection } from "./search";

type BookInput = { bookId: number };
type Lookup = { bookExists(): boolean };
type Destination = { bookId: number; kind: MediaType };

function requireBook(bookId: number, found: unknown): asserts found {
  if (!found) throw new ApplicationError(-32000, "Book not found", { error: "not_found", bookId });
}

type Playback = { playback(bookId: number): LibraryPlayback };
type Progress = { readTransfers: Parameters<typeof enrichLibraryBookProgress>[1] };
type List = { limit?: number; cursor?: number; q?: string };
type Page = Playback & {
  list(limit: number, cursor?: number, q?: string): { items: LibraryBook[]; nextCursor?: number };
};

function withPlayback(d: Playback, book: LibraryBook) {
  const playback = d.playback(book.id);
  const audioStatus = book.audioStatus === "imported" && !playback.audio ? "wanted" : book.audioStatus;
  const ebookStatus = book.ebookStatus === "imported" && !playback.ebook ? "wanted" : book.ebookStatus;
  if (audioStatus === book.audioStatus && ebookStatus === book.ebookStatus) return { ...book, playback };
  return { ...book, playback, audioStatus, ebookStatus, status: deriveBookStatus(audioStatus, ebookStatus),
    fullPseudoProgress: pseudoProgressForBook(audioStatus, ebookStatus) };
}

function bookPage(d: Page, input: List) {
  const page = d.list(input.limit ?? 50, input.cursor, input.q);
  return { ...page, items: page.items.map(book => withPlayback(d, book)) };
}

export type CatalogSelection = { family: string; limit?: number; cursor?: number };
export type CatalogDetail = { family: string; workId: string; itemId?: string };

type Entry = {
  workId: string; itemId: string; title: string; itemTitle: string; position: number;
  requestIds: string[]; files: number[];
};
type Catalog = { catalog(): { entries: Entry[]; nextCursor?: number } | null };

function readCatalog(d: Catalog, input: CatalogSelection | CatalogDetail) {
  const page = d.catalog();
  if (!page || ("workId" in input && !page.entries.length))
    throw new ApplicationError(-32000, "Library item not found", { error: "not_found" });
  const catalog = page.entries.map(entry => {
    const state = viewerState(entry.files.length > 0, entry.requestIds.length > 0);
    return { ...entry, ready: state.playable, requestedByMe: state.wantedByMe };
  });
  return { family: input.family, catalog, ...(page.nextCursor && { nextCursor: page.nextCursor }) };
}

export function readLibraryPage(d: Page | Catalog, input: List | CatalogSelection) {
  if ("catalog" in d && "family" in input) return { items: [], ...readCatalog(d, input) };
  if ("list" in d && !("family" in input)) return bookPage(d, input);
  throw new ApplicationError(-32602, "Invalid library selection");
}

export function listRequests(d: { myRequests(): MovieRequestView[] } | Catalog, input: {} | CatalogSelection) {
  if ("catalog" in d && "family" in input) return { requests: [], ...readCatalog(d, input) };
  if ("myRequests" in d && !("family" in input)) return { requests: d.myRequests() };
  throw new ApplicationError(-32602, "Invalid request selection");
}

export function bootstrapLibrary(d: Page & { profile(): CurrentProfile }, input: Omit<List, "cursor">) {
  return { ...d.profile(), q: input.q ?? "", library: bookPage(d, input) };
}

// Signed release locations remain in the response adapter.
type Releases = { releaseIds(): number[] };

export function listReleases(d: Releases) {
  return { releaseIds: d.releaseIds() };
}

type Detail = Playback & Progress & Releases & {
  book(): LibraryBook | null;
  requestedByMe(addedAt: string): boolean;
  assets(): Pick<AssetRow, "id" | "book_id" | "kind" | "mime" | "total_size" | "duration_ms" |
    "source_release_id" | "created_at" | "updated_at">[];
};

export async function bookDetail(d: Detail | Catalog, input: BookInput | CatalogDetail) {
  if ("catalog" in d && "family" in input) return readCatalog(d, input);
  if (!("book" in d) || !("bookId" in input)) throw new ApplicationError(-32602, "Invalid library selection");
  const { bookId } = input;
  const book = d.book();
  requireBook(bookId, book);
  const enriched = await enrichLibraryBookProgress(book, d.readTransfers);
  return {
    book: withPlayback(d, enriched),
    requestedByMe: d.requestedByMe(book.addedAt),
    ...listReleases({ releaseIds: d.releaseIds }),
    assets: d.assets(),
  };
}

function seriesPositionSortValue(position: string | null | undefined): number {
  if (!position) return Number.POSITIVE_INFINITY;
  const numeric = Number(position);
  return Number.isFinite(numeric) ? numeric : Number.POSITIVE_INFINITY;
}

function normalizeSeriesKey(value: string | null): string | null {
  if (!value) return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  if (/^\/series\/OL\d+L$/i.test(trimmed)) return trimmed.slice("/series/".length).toUpperCase();
  if (/^OL\d+L$/i.test(trimmed)) return trimmed.toUpperCase();
  return trimmed;
}

type Series = { seriesKey: string | null; seriesName: string | null };
type SeriesReads = Playback & {
  local(target: Series): LibraryBook[];
  search(target: Series, limit: number): Promise<OpenLibraryCandidate[]>;
};

export async function seriesBooks(d: SeriesReads, params: { seriesKey?: string; seriesName?: string; limit?: number }) {
  const seriesKey = normalizeSeriesKey(params.seriesKey ?? null);
  const seriesName = params.seriesName?.trim() || null;
  const localBooks = d.local({ seriesKey, seriesName });
  const openLibraryBooks = await d.search({ seriesKey, seriesName }, params.limit ?? 50);
  const matchedSeries =
    localBooks.flatMap((book) => book.series).find((candidate) => {
      if (seriesKey && candidate.key === seriesKey) return true;
      return Boolean(!seriesKey && seriesName && candidate.name.toLowerCase() === seriesName.toLowerCase());
    }) ??
    openLibraryBooks.flatMap((book) => book.series).find((candidate) => {
      if (seriesKey && candidate.key === seriesKey) return true;
      return Boolean(!seriesKey && seriesName && candidate.name.toLowerCase() === seriesName.toLowerCase());
    }) ?? {
      key: seriesKey,
      name: seriesName ?? seriesKey ?? "Series",
      position: null,
    };

  return {
    series: { key: matchedSeries.key, name: matchedSeries.name, position: null },
    libraryBooks: localBooks.map((book) => withPlayback(d, book)),
    openLibraryBooks: openLibraryBooks.sort((a, b) => {
      const aSeries = a.series.find((candidate) => (seriesKey ? candidate.key === seriesKey : candidate.name === matchedSeries.name));
      const bSeries = b.series.find((candidate) => (seriesKey ? candidate.key === seriesKey : candidate.name === matchedSeries.name));
      const positionDelta = seriesPositionSortValue(aSeries?.position) - seriesPositionSortValue(bSeries?.position);
      if (positionDelta !== 0) return positionDelta;
      return a.title.localeCompare(b.title);
    }),
  };
}

type AuthorReads = Playback & {
  local(author: string): LibraryBook[];
  search(author: string, limit: number): Promise<OpenLibraryCandidate[]>;
};

export async function authorBooks(d: AuthorReads, params: { authorName: string; limit?: number }) {
  const authorName = params.authorName.trim();
  const localBooks = d.local(authorName);
  const openLibraryBooks = await d.search(authorName, params.limit ?? 50);
  return {
    author: localBooks[0]?.author ?? authorName,
    libraryBooks: localBooks.map(book => withPlayback(d, book)),
    openLibraryBooks: openLibraryBooks.sort((a, b) => a.title.localeCompare(b.title)),
  };
}

type InProgress = Playback & Progress & { inProgress(bookIds?: number[]): LibraryBook[] };

export async function inProgressBooks(d: InProgress, { bookIds }: { bookIds?: number[] }) {
  const books = d.inProgress(bookIds);
  const items = await Promise.all(books.map(book => enrichLibraryBookProgress(book, d.readTransfers)));
  return { items: items.map(book => withPlayback(d, book)) };
}

type Create = Playback & {
  createOrReuse(key: string): Promise<{ bookId: number; acquisitionId: string | null; acquisitionIds: string[] }>;
  book(id: number): LibraryBook | null;
};

export async function createBook(d: Create, input: { openLibraryKey: string }) {
  let result;
  try {
    result = await d.createOrReuse(input.openLibraryKey.trim());
  } catch (error) {
    if (error instanceof Error && error.message === "Open Library match not found") {
      throw new ApplicationError(-32000, "Open Library match not found", { error: "not_found" });
    }
    throw error;
  }
  const book = d.book(result.bookId);
  return {
    book: book ? withPlayback(d, book) : null,
    acquisition_id: result.acquisitionId,
    acquisition_ids: result.acquisitionIds,
  };
}

type Preferences = {
  forceAgent: boolean;
  priorFailure: boolean;
  rejectedGuids: string[];
  rejectedInfoHashes: string[];
};
type Acquire = {
  hasClaims(): boolean | null;
  admit(media: MediaType[], options: Preferences & { oneShot: boolean }): { acquisitionId: string | null; acquisitionIds: string[] };
};

export function acquireBook(d: Acquire, input: BookInput & Partial<Preferences> & { media?: MediaType[] }) {
  const claimed = d.hasClaims();
  requireBook(input.bookId, claimed !== null);
  const media: MediaType[] = input.media ?? ["audio", "ebook"];
  const preferences = {
    forceAgent: input.forceAgent ?? false,
    priorFailure: input.priorFailure ?? false,
    rejectedGuids: input.rejectedGuids ?? [],
    rejectedInfoHashes: input.rejectedInfoHashes ?? [],
  };
  // An explicit search after withdrawal does not resubscribe the reader.
  const receipt = d.admit(media, { oneShot: !claimed, ...preferences });
  return { ...receipt, media, ...preferences };
}

const RELEASE_SEARCH_TTL_MS = 30 * 60 * 1000;
type SearchResult = {
  title: string;
  provider: string;
  mediaType: MediaType;
  sizeBytes: number | null;
  guid: string | null;
  infoHash: string | null;
  seeders: number | null;
  leechers: number | null;
};
type ReleaseSearch = {
  book(): { title: string; author: string } | null;
  search(query: string, limit: number): Promise<SearchResult[]>;
  save(id: string, expiresAt: string): string;
};
type MediaInput = BookInput & { mediaType: MediaType };

export async function searchBookReleases(d: ReleaseSearch, params: MediaInput & { query?: string; limit?: number }) {
  const book = d.book();
  requireBook(params.bookId, book);
  const query = params.query?.trim() || [book.title, book.author].map(part => part.trim()).filter(Boolean).join(" ");
  if (!query) throw new ApplicationError(-32602, "Search query is empty", { error: "invalid_query", bookId: params.bookId });

  const results = await d.search(query, params.limit ?? 50);
  const expiresAt = new Date(Date.now() + RELEASE_SEARCH_TTL_MS).toISOString();
  const searchId = d.save(randomUUID(), expiresAt);
  return { searchId, query, mediaType: params.mediaType, expiresAt, results: results.map((row, index) => ({ index, ...row })) };
}

type StoredSelection = Lookup & {
  lookup(): { bookId: number; mediaType: MediaType; expiresAt: string; accessible: boolean } | null;
  resultCount(): number | null;
  enqueue(indexes: number[], edition: Edition & { selectionNote: string }): QueuedSelection;
};

export function chooseBookReleases(d: StoredSelection, params: MediaInput & {
  searchId: string; indexes: number[]; manifestation: Edition;
}) {
  const { bookId, mediaType, searchId, indexes, manifestation } = params;
  requireBook(bookId, d.bookExists());
  const search = d.lookup();
  if (!search || search.expiresAt <= new Date().toISOString()) {
    throw new ApplicationError(-32000, "Release search expired or not found", { error: "not_found", searchId });
  }
  if (search.bookId !== bookId || search.mediaType !== mediaType) {
    throw new ApplicationError(-32000, "Release search does not match requested book/media", {
      error: "search_mismatch", searchId, bookId, mediaType,
    });
  }
  if (!search.accessible) throw new ApplicationError(-32003, "Forbidden");

  const seen = new Set<number>();
  for (const index of indexes) {
    if (seen.has(index)) throw new ApplicationError(-32602, "Duplicate release index", { error: "duplicate_index", index });
    seen.add(index);
  }

  const count = d.resultCount();
  if (count === null) {
    throw new ApplicationError(-32000, "Stored release search is invalid", { error: "invalid_search", searchId });
  }
  for (const index of indexes) {
    if (index >= count) throw new ApplicationError(-32602, "Release index out of range", { error: "index_out_of_range", index });
  }
  return d.enqueue(indexes, {
    label: manifestation.label?.trim() || null,
    editionNote: manifestation.editionNote?.trim() || null,
    selectionNote: `Manual selection from library release search ${searchId}: ${indexes.length} ordered ${mediaType} release${indexes.length === 1 ? "" : "s"}.`,
  });
}

export function queueRefresh(d: Parameters<typeof refreshLibrary>[0]) {
  return { jobId: refreshLibrary(d).jobId };
}

type IssueInput = MediaInput & { releaseId?: number; manifestationId?: number };
type IssuePorts = Lookup & {
  manifestation(): Destination | null;
  releases(): { id: number; mediaType: MediaType; status: string }[];
  assets(): Pick<AssetRow, "id" | "mime" | "source_release_id" | "manifestation_id">[];
  repair(releaseId: number, assetIds: number[]): { jobId: number; rejectedSourcePathsCount: number };
};

export function reportImportIssue(d: IssuePorts, input: IssueInput) {
  const { bookId, mediaType, releaseId, manifestationId } = input;
  requireBook(bookId, d.bookExists());
  if (manifestationId !== undefined) {
    const target = d.manifestation();
    if (!target || target.bookId !== bookId || target.kind !== mediaType) {
      throw new ApplicationError(-32000, "Manifestation not found for media", {
        error: "not_found", bookId, mediaType, manifestationId,
      });
    }
  }

  const releases = d.releases().filter(row => row.mediaType === mediaType);
  const assets = d.assets().filter(asset => {
    const ebook = asset.mime === "application/epub+zip" || asset.mime === "application/pdf";
    return mediaType === "ebook" ? ebook : !ebook;
  });
  const source = assets.find(a => manifestationId === undefined || a.manifestation_id === manifestationId)?.source_release_id;
  const release = releaseId !== undefined
    ? releases.find(row => row.id === releaseId)
    : releases.find(row => row.id === source);
  if (!release) {
    throw new ApplicationError(-32000, "Release not found for media", { error: "not_found", bookId, mediaType, releaseId });
  }
  const ids = assets.filter(asset => asset.source_release_id === release.id &&
    (manifestationId === undefined || asset.manifestation_id === manifestationId)).map(asset => asset.id);
  if (!ids.length || release.status !== "imported")
    throw new ApplicationError(-32000, "Release is not in the selected edition", { error: "not_found" });
  const review = d.repair(release.id, ids);
  return {
    action: "wrong_file_review_queued" as const,
    jobId: review.jobId,
    releaseId: release.id,
    mediaType,
    rejectedSourcePathsCount: review.rejectedSourcePathsCount,
    deletedAssetCount: 0,
    deletedAssetFileCount: 0,
    deletedAssetPaths: [],
  };
}

type Hydration = {
  targets(): number[];
  hydrate(id: number): Promise<boolean>;
};

export async function rehydrateBooks(d: Hydration, { bookId }: { bookId?: number }) {
  const ids = d.targets();
  if (bookId !== undefined) requireBook(bookId, ids.length);
  const updatedBookIds: number[] = [];
  for (const id of ids) {
    if (await d.hydrate(id)) updatedBookIds.push(id);
  }
  return { attempted: ids.length, updatedBookIds };
}

type TranscriptInput = BookInput & { manifestationId?: number };
type Transcript = {
  status: "current" | "stale" | "pending" | "running" | "failed" | "missing_audio" | "missing_config";
  fingerprint: string | null;
  currentFingerprint: string | null;
  jobId: number | null;
  error: string | null;
};
type TranscriptLookup = Lookup & { manifestation(): Destination | null };

function requireAudio(d: TranscriptLookup, { bookId, manifestationId }: TranscriptInput) {
  requireBook(bookId, d.bookExists());
  if (manifestationId !== undefined) {
    const target = d.manifestation();
    if (!target || target.bookId !== bookId || target.kind !== "audio") {
      throw new ApplicationError(-32000, "Audio manifestation not found", { error: "not_found", bookId, manifestationId });
    }
  }
}

export function transcriptStatus(d: TranscriptLookup & { status(): Promise<Transcript> }, input: TranscriptInput) {
  requireAudio(d, input);
  return d.status();
}

export function requestTranscription(
  d: TranscriptLookup & { requestTranscript(force: boolean): Promise<Transcript> },
  input: TranscriptInput & { force?: boolean },
) {
  requireAudio(d, input);
  return d.requestTranscript(input.force ?? false);
}

export function withdrawBook(d: { withdrawMine(): boolean }) {
  return { withdrawn: d.withdrawMine() };
}

type Deletion = {
  transaction(work: () => void): void;
  deleteBook(): boolean;
  reconcileBookView(): void;
};

export function deleteBook(d: Deletion, { bookId }: BookInput) {
  d.transaction(() => {
    requireBook(bookId, d.deleteBook());
    d.reconcileBookView();
  });
  return {
    deletedBookId: bookId,
    deletedAssetFileCount: 0,
    deletedAssetPaths: [],
    deletedTranscriptFileCount: 0,
    deletedTranscriptPaths: [],
    deletedCoverPath: null,
  };
}
