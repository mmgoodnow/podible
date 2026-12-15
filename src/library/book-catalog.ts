import { assertPositiveInt } from "../db/positive-id";
import { requests } from "../db/lifecycle/demand";
import { bookTransferObservers, bookWithdrawalOwners } from "../db/lifecycle/discovery";
import { usesLifecycle } from "../db/lifecycle/installation";
import type { JobStore } from "../db/job-store";
import { keepRequestedItem } from "../media/test-requests";
import { editionKeys } from "../db/lifecycle/book-editions";
import { bookPathClaims } from "../db/lifecycle/files";
import { bookClaims, requestReads } from "../db/lifecycle/request-reads";
import { immediateTransaction } from "../db-transaction";
import type { Claim, RequestClaim } from "@podible/engine/demand";
import { dbSql, typedGet, typedAll, typedRun } from "../db/typed";
import { sql } from "kysely";
import { z } from "zod";
import type { IdentityStore } from "../db/identity-store";
import type { BookAssets } from "./book-assets";
import { BookReleases, retainedRegistration } from "./book-releases";
import { Database } from "bun:sqlite";
import path from "node:path";
import { nowIso } from "../db";
import { pseudoProgressForBook } from "./progress";
import { deriveBookStatus, deriveMediaStatus, MediaStatus } from "./status";
import type { BookRow, BookSeriesMembership, LibraryBook, MediaType, ReleaseSearchRow } from "../app-types";

type CreateBookInput = {
  title: string;
  author: string;
  addedByUserId?: number | null;
};

type CreateReleaseSearchInput = {
  id: string;
  userId?: number | null;
  bookId: number;
  mediaType: MediaType;
  query: string;
  resultsJson: string;
  expiresAt: string;
};

function parseIdentifiers(value: string | null): Record<string, string> {
  if (!value) return {};
  try {
    return z.record(z.string(), z.string()).parse(JSON.parse(value));
  } catch {
    return {};
  }
}

function parseSeries(value: string | null): BookSeriesMembership[] {
  if (!value) return [];
  try {
    const parsed = JSON.parse(value) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed
      .map((item): BookSeriesMembership | null => {
        if (!item || typeof item !== "object") return null;
        const raw = item as Record<string, unknown>;
        const name = typeof raw.name === "string" ? raw.name.trim() : "";
        if (!name) return null;
        const key = typeof raw.key === "string" && raw.key.trim() ? raw.key.trim() : null;
        const position = typeof raw.position === "string" && raw.position.trim() ? raw.position.trim() : null;
        return { key, name, position };
      })
      .filter((item): item is BookSeriesMembership => item !== null);
  } catch {
    return [];
  }
}

function normalizeSeries(series: BookSeriesMembership[] | undefined): BookSeriesMembership[] {
  if (!series) return [];
  const seen = new Set<string>();
  const out: BookSeriesMembership[] = [];
  for (const item of series) {
    const name = item.name.trim();
    if (!name) continue;
    const key = item.key?.trim() || null;
    const position = item.position?.trim() || null;
    const dedupeKey = key ? `key:${key}` : `name:${name.toLowerCase()}`;
    if (seen.has(dedupeKey)) continue;
    seen.add(dedupeKey);
    out.push({ key, name, position });
  }
  return out;
}

function seriesMatches(
  bookSeries: BookSeriesMembership[],
  target: { seriesKey?: string | null; seriesName?: string | null }
): boolean {
  const key = target.seriesKey?.trim() || null;
  const name = target.seriesName?.trim().toLowerCase() || null;
  return bookSeries.some((series) => {
    if (key && series.key === key) return true;
    return Boolean(!key && name && series.name.toLowerCase() === name);
  });
}

function seriesPositionSortKey(
  book: LibraryBook,
  target: { seriesKey?: string | null; seriesName?: string | null }
): number {
  const key = target.seriesKey?.trim() || null;
  const name = target.seriesName?.trim().toLowerCase() || null;
  const series = book.series.find((candidate) => {
    if (key && candidate.key === key) return true;
    return Boolean(!key && name && candidate.name.toLowerCase() === name);
  });
  const numeric = series?.position ? Number(series.position) : NaN;
  return Number.isFinite(numeric) ? numeric : Number.POSITIVE_INFINITY;
}

export class BookCatalog {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void,
    private readonly bookReleases: Pick<BookReleases, "forBook">,
    private readonly assets: Pick<BookAssets, "editions">,
    private readonly identity: Pick<IdentityStore, "getUserById">,
    private readonly activeWork: (bookId: number) => boolean,
    private readonly retireJobs: (bookId: number) => void,
    private readonly wakeTransfers: (hash: string) => void,
    private readonly jobs: Pick<JobStore,"withdrawWork" | "resumeWriters">) {}

  createReleaseSearch(input: CreateReleaseSearchInput): ReleaseSearchRow {
    assertPositiveInt(input.bookId);
    const row = typedGet(this.db, dbSql.insertInto("release_searches").values({
      id: input.id, user_id: input.userId ?? null, book_id: input.bookId, media_type: input.mediaType,
      query: input.query, results_json: input.resultsJson, expires_at: input.expiresAt, created_at: nowIso(),
    }).returningAll());
    if (!row || row.id === null) throw new Error("Missing search identity");
    return { ...row, id: row.id, media_type: z.enum(["audio", "ebook"]).parse(row.media_type) };
  }

  getReleaseSearch(id: string): ReleaseSearchRow | null {
    const row = typedGet(this.db, dbSql.selectFrom("release_searches").selectAll().where("id", "=", id));
    return row && { ...row, id: z.string().parse(row.id), media_type: z.enum(["audio", "ebook"]).parse(row.media_type) };
  }

  deleteExpiredReleaseSearches(beforeIso: string): number {
    return this.db.query("DELETE FROM release_searches WHERE expires_at <= ?").run(beforeIso).changes;
  }

  createBook(input: CreateBookInput): BookRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const now = nowIso();
      const row = typedGet(this.db, dbSql.insertInto("books").values({
        title: input.title, author: input.author, added_by_user_id: input.addedByUserId ?? null, added_at: now, updated_at: now,
      }).returningAll());
      if (!row) throw new Error("Book insert returned no row");
      if (input.addedByUserId != null) this.writeRequest(row.id, input.addedByUserId, now);
      else requests(this.db).ensureBook(row.id);
      return row;
    });
  }

  recordRequest(bookId: number, userId: number, now = nowIso()) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      keepRequestedItem(this.db, "book", bookId);
      this.writeRequest(bookId, userId, now);
      if (usesLifecycle(this.db))
        this.jobs.resumeWriters(bookTransferObservers(this.db,bookId).map(id => ({id,action:"wake"})));
      else this.wakeLegacyTransfers(bookId);
    });
  }

  private writeRequest(bookId: number, userId: number, now: string) {
    requests(this.db).request({ family: "books", scopeId: bookId, userId, source: "direct", at: now });
  }

  private wakeLegacyTransfers(bookId: number) {
    const transfers = this.bookReleases.forBook(bookId)
      .filter(row => row.status === "snatched" || row.status === "downloading")
      .map(row => row.info_hash);
    for (const hash of new Set(transfers)) this.wakeTransfers(hash);
  }

  withdrawRequest(bookId: number, userId: number) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const shared = requests(this.db);
      const request = this.db.query<{id:number},[number,number]>(
        `SELECT id FROM ${requestReads(this.db).book} WHERE book_id=? AND user_id=?`).get(bookId,userId);
      if (!request) return false;
      const plan = shared.withdraw("books", request.id, nowIso());
      if (!plan) return false;
      if (plan === true) this.wakeLegacyTransfers(bookId);
      else this.jobs.withdrawWork(plan,{
        ownership: { cooperative: attempt => bookWithdrawalOwners(this.db,bookId,attempt) },
      });
      return true;
    });
  }

  // Adding a work currently asks for both formats. A library import may have
  // no known requester; never interpret that as permission to drop the work.
  claims(book: Pick<LibraryBook, "id" | "addedAt">): Claim[] {
    const current = bookClaims(this.db,book.id);
    if (current) return current;
    const requests = this.db.query<RequestClaim, [number]>(`SELECT id AS requestId,user_id AS userId,created_at AS createdAt,source
      FROM book_requests WHERE book_id=? AND withdrawn_at IS NULL ORDER BY id`).all(book.id);
    if (requests.length || this.db.query("SELECT 1 FROM book_requests WHERE book_id=?").get(book.id)) return requests;
    return [{ source: "library", userId: null, createdAt: book.addedAt }];
  }

  findBookByTitleAuthor(title: string, author: string): BookRow | null {
    return typedGet(this.db, dbSql.selectFrom("books").selectAll()
      .where("title", "=", title).where("author", "=", author).orderBy("id", "desc").limit(1));
  }

  findBookByOpenLibraryKey(openLibraryKey: string): BookRow | null {
    const key = openLibraryKey.trim();
    if (!key) return null;
    const rows = typedAll(this.db, dbSql.selectFrom("books").selectAll().where("identifiers_json", "is not", null).orderBy("id", "desc"));
    return rows.find((row) => parseIdentifiers(row.identifiers_json).openlibrary === key) ?? null;
  }

  bookIdsByOpenLibraryKey(keys: readonly string[]): Map<string, number> {
    if (!keys.length) return new Map();
    const rows = this.db.query<{ key: string; id: number }, [string]>(`
      SELECT json_extract(CASE WHEN json_valid(identifiers_json) THEN identifiers_json END, '$.openlibrary') AS key,
        MAX(id) AS id
      FROM books WHERE key IN (SELECT value FROM json_each(?)) GROUP BY key
    `).all(JSON.stringify(keys));
    return new Map(rows.map(({ key, id }) => [key, id]));
  }

  updateBookMetadata(
    bookId: number,
    patch: Partial<{
      coverPath: string | null;
      durationMs: number | null;
      wordCount: number | null;
      publishedAt: string | null;
      description: string | null;
      descriptionHtml: string | null;
      language: string | null;
      identifiers: Record<string, string>;
      series: BookSeriesMembership[];
      openLibraryMetadataVersion: number;
      openLibraryHydratedAt: string;
    }>
  ): BookRow {
    this.beforeWrite();
    assertPositiveInt(bookId);
    const now = nowIso();
    const current = this.getBookRow(bookId);
    if (!current) {
      throw new Error(`Book ${bookId} not found`);
    }

    const row = typedGet(this.db, dbSql.updateTable("books").set({
      cover_path: patch.coverPath ?? current.cover_path,
      duration_ms: patch.durationMs ?? current.duration_ms,
      word_count: patch.wordCount ?? current.word_count,
      published_at: patch.publishedAt ?? current.published_at,
      description: patch.description ?? current.description,
      description_html: patch.descriptionHtml ?? current.description_html,
      language: patch.language === undefined ? current.language : patch.language,
      identifiers_json: patch.identifiers ? JSON.stringify(patch.identifiers) : current.identifiers_json,
      series_json: patch.series ? JSON.stringify(normalizeSeries(patch.series)) : current.series_json,
      openlibrary_metadata_version: patch.openLibraryMetadataVersion ?? current.openlibrary_metadata_version,
      openlibrary_hydrated_at: patch.openLibraryHydratedAt ?? current.openlibrary_hydrated_at,
      updated_at: now,
    }).where("id", "=", bookId).returningAll());
    if (!row) throw new Error("Book update returned no row");
    return row;
  }

  getBookRow(bookId: number): BookRow | null {
    assertPositiveInt(bookId);
    return typedGet(this.db, dbSql.selectFrom("books").selectAll().where("id", "=", bookId));
  }

  getBook(bookId: number): LibraryBook | null {
    const row = this.getBookRow(bookId);
    if (!row) return null;
    return this.toLibraryBook(row);
  }

  listBooks(limit: number, cursor?: number, q?: string): { items: LibraryBook[]; nextCursor?: number } {
    const safeLimit = Math.max(1, Math.min(200, Math.trunc(limit || 50)));
    let query = dbSql.selectFrom("books").selectAll();
    if (typeof cursor === "number" && cursor > 0) query = query.where("id", "<", cursor);
    if (q?.trim()) {
      const like = `%${q.trim()}%`;
      query = query.where(eb => eb.or([eb("title", "like", like), eb("author", "like", like)]));
    }
    const rows = typedAll(this.db, query.orderBy("id", "desc").limit(safeLimit));
    const items = rows.map((row) => this.toLibraryBook(row));
    const nextCursor = rows.length === safeLimit ? rows[rows.length - 1]?.id : undefined;
    return { items, nextCursor };
  }

  hasBooks(): boolean {
    return Boolean(this.db.query("SELECT 1 FROM books LIMIT 1").get());
  }

  listAllBooks(): LibraryBook[] {
    const rows = typedAll(this.db, dbSql.selectFrom("books").selectAll().orderBy("added_at", "desc").orderBy("id", "desc"));
    return rows.map((row) => this.toLibraryBook(row));
  }

  listBooksWithStaleOpenLibraryMetadata(currentVersion: number): BookRow[] {
    return typedAll(this.db, dbSql.selectFrom("books").selectAll().where("openlibrary_metadata_version", "<", currentVersion).orderBy("id"));
  }

  listBooksBySeries(target: { seriesKey?: string | null; seriesName?: string | null }): LibraryBook[] {
    const rows = typedAll(this.db, dbSql.selectFrom("books").selectAll().where("series_json", "is not", null).orderBy("title").orderBy("id"));
    return rows
      .map((row) => this.toLibraryBook(row))
      .filter((book) => seriesMatches(book.series, target))
      .sort((a, b) => {
        const positionDelta = seriesPositionSortKey(a, target) - seriesPositionSortKey(b, target);
        if (positionDelta !== 0) return positionDelta;
        return a.title.localeCompare(b.title) || a.id - b.id;
      });
  }

  listBooksByAuthor(authorName: string): LibraryBook[] {
    const rows = typedAll(this.db, dbSql.selectFrom("books").selectAll()
      .where(sql<boolean>`author = ${authorName.trim()} COLLATE NOCASE`).orderBy("title").orderBy("id"));
    return rows.map((row) => this.toLibraryBook(row));
  }

  listInProgressBooks(bookIds?: number[]): LibraryBook[] {
    const candidates =
      Array.isArray(bookIds) && bookIds.length > 0
        ? Array.from(new Set(bookIds))
            .map((bookId) => this.getBook(bookId))
            .filter((book): book is LibraryBook => Boolean(book))
        : this.listAllBooks();
    return candidates.filter((book) => {
      if (book.status === "imported") return false;
      if (book.status !== "error") return true;
      return this.hasActiveBookWork(book.id);
    });
  }

  hasActiveBookWork(bookId: number): boolean {
    return this.activeWork(bookId);
  }

  /**
   * Returns filesystem artifacts owned exclusively by a single book so callers
   * can safely delete files after DB cascade delete.
   */
  getBookDeleteArtifacts(bookId: number): {
    assetPaths: string[];
    transcriptPaths: string[];
    coverPath: string | null;
  } {
    assertPositiveInt(bookId);
    const claims = bookPathClaims(this.db);
    const assetPaths = this.db
      .query(
        `SELECT DISTINCT af.path AS path
         FROM ${claims} af
         INNER JOIN assets a ON a.id = af.asset_id
         WHERE a.book_id = ?
           AND NOT EXISTS (
             SELECT 1
             FROM ${claims} af2
             INNER JOIN assets a2 ON a2.id = af2.asset_id
             WHERE (af2.path = af.path OR af2.identity_path = af.path OR af2.source_path = af.path)
               AND a2.book_id <> ?
           )`
      )
      .all(bookId, bookId) as Array<{ path: string }>;
    const transcriptPaths = this.db
      .query(
        `SELECT DISTINCT mt.transcript_path AS path
         FROM manifestation_transcripts mt
         INNER JOIN ${editionKeys(this.db)} m ON m.id = mt.manifestation_id
         WHERE m.book_id = ?
           AND mt.transcript_path IS NOT NULL
           AND mt.transcript_path <> ''`
      )
      .all(bookId) as Array<{ path: string }>;

    const book = this.getBookRow(bookId);
    let coverPath: string | null = null;
    if (book?.cover_path) {
      const shared = this.db
        .query("SELECT id FROM books WHERE id <> ? AND cover_path = ? LIMIT 1")
        .get(bookId, book.cover_path) as { id: number } | null;
      if (!shared) {
        coverPath = book.cover_path;
      }
    }

    return {
      assetPaths: assetPaths.map((row) => row.path),
      transcriptPaths: transcriptPaths.map((row) => row.path),
      coverPath
    };
  }

  deleteBook(bookId: number): boolean {
    assertPositiveInt(bookId);
    return immediateTransaction(this.db, this.beforeWrite, () => {
      this.retireJobs(bookId);
      requests(this.db).removeBook(bookId);
      return typedRun(this.db, dbSql.deleteFrom("books").where("id", "=", bookId)).changes === 1;
    });
  }

  private toLibraryBook(row: BookRow): LibraryBook {
    const releases = this.bookReleases.forBook(row.id).filter(release => !retainedRegistration(release));
    const addedByUser = row.added_by_user_id ? this.identity.getUserById(row.added_by_user_id) : null;

    const audioStatuses = releases.filter((release) => release.media_type === "audio").map((release) => release.status);
    const ebookStatuses = releases.filter((release) => release.media_type === "ebook").map((release) => release.status);

    const { audio, ebookAsset } = this.assets.editions(row.id);

    const audioStatus = deriveMediaStatus({
      mediaType: "audio",
      releases: audioStatuses,
      hasAsset: audio !== null
    });
    const ebookStatus = deriveMediaStatus({
      mediaType: "ebook",
      releases: ebookStatuses,
      hasAsset: ebookAsset !== null
    });

    return {
      id: row.id,
      title: row.title,
      author: row.author,
      coverUrl: row.cover_path ? `/covers/${row.id}.jpg` : null,
      durationMs: row.duration_ms,
      wordCount: row.word_count,
      addedByUserId: row.added_by_user_id,
      addedByUser: addedByUser
        ? {
            id: addedByUser.id,
            username: addedByUser.username,
            displayName: addedByUser.display_name,
            thumbUrl: addedByUser.thumb_url
          }
        : null,
      addedAt: row.added_at,
      updatedAt: row.updated_at,
      publishedAt: row.published_at,
      description: row.description,
      descriptionHtml: row.description_html,
      language: row.language,
      identifiers: parseIdentifiers(row.identifiers_json),
      series: parseSeries(row.series_json),
      audioStatus,
      ebookStatus,
      status: deriveBookStatus(audioStatus as MediaStatus, ebookStatus as MediaStatus),
      fullPseudoProgress: pseudoProgressForBook(audioStatus as MediaStatus, ebookStatus as MediaStatus)
    };
  }
}
