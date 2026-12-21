import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import { assertPositiveInt } from "../db/positive-id";
import { requests } from "../db/lifecycle/demand";
import type { JobStore } from "../db/job-store";
import { keepRequestedItem } from "@podible/lifecycle/test-demands";
import { bookFormats } from "@podible/application/formats";
import type { RequestRestoration } from "../db/retention-relations";
import { bookPathClaims } from "../db/lifecycle/files";
import { bookClaims, requestReads } from "../db/lifecycle/request-reads";
import { immediateTransaction } from "../db-transaction";
import type { Claim } from "@podible/engine/demand";
import { z } from "zod";
import type { IdentityStore } from "../db/identity-store";
import type { BookAssets } from "./book-assets";
import { BookReleases } from "./book-releases";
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

type LoadEditions = (ids: number[]) => Pick<BookAssets, "editions">;

export class BookCatalog {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void,
    private readonly bookReleases: Pick<BookReleases, "forBook">,
    private readonly assets: Pick<BookAssets, "editions">,
    private readonly identity: Pick<IdentityStore, "getUserById">,
    private readonly activeWork: (bookId: number) => boolean,
    private readonly retireJobs: (bookId: number) => void,
    private readonly jobs: Pick<JobStore,"withdrawWork">,
    private readonly retention: RequestRestoration) {}

  createReleaseSearch(input: CreateReleaseSearchInput): ReleaseSearchRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      assertPositiveInt(input.bookId);
      const row = typedGet(this.db, dbSql.insertInto("release_searches").values({
        id: input.id, user_id: input.userId ?? null, book_id: input.bookId, media_type: input.mediaType,
        query: input.query, results_json: input.resultsJson, expires_at: input.expiresAt, created_at: nowIso(),
      }).returningAll());
      if (!row || row.id === null) throw new Error("Missing search identity");
      return { ...row, id: row.id, media_type: z.enum(["audio", "ebook"]).parse(row.media_type) };
    });
  }

  getReleaseSearch(id: string): ReleaseSearchRow | null {
    const row = typedGet(this.db, dbSql.selectFrom("release_searches").selectAll().where("id", "=", id));
    return row && { ...row, id: z.string().parse(row.id), media_type: z.enum(["audio", "ebook"]).parse(row.media_type) };
  }

  deleteExpiredReleaseSearches(beforeIso: string): number {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      return typedRun(this.db, dbSql.deleteFrom("release_searches").where("expires_at", "<=", beforeIso)).changes;
    });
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

  recordRequest(bookId: number, userId: number, now = nowIso(), performance?: string) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      keepRequestedItem(this.db, "book", bookId);
      this.writeRequest(bookId, userId, now, performance);
      this.retention.restoreRequestedItems(bookFormats.map(media => media+":"+bookId));
    });
  }

  private writeRequest(bookId: number, userId: number, now: string, performance?: string) {
    requests(this.db).request({ family: "books", scopeId: bookId, userId, source: "direct", at: now, performance });
  }

  withdrawRequest(bookId: number, userId: number) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const shared = requests(this.db);
      const request = typedGet(this.db, sql<{id:number}>`SELECT id FROM ${sql.raw(requestReads.book)} WHERE book_id=${bookId} AND user_id=${userId}`);
      if (!request) return false;
      const plan = shared.withdraw("books", request.id, nowIso());
      if (!plan) return false;
      this.jobs.withdrawWork(plan,{
        ownership: {
          job: "acquire",
          matches: (attempt,command,_reason,_key,writer) => attempt === "discovery:"+writer &&
            z.object({bookId:z.number()}).parse(command).bookId === bookId,
        },
      });
      return true;
    });
  }

  // Adding a work currently asks for both formats. A library import may have
  // no known requester; never interpret that as permission to drop the work.
  claims(book: Pick<LibraryBook, "id" | "addedAt">): Claim[] {
    return bookClaims(this.db,book.id);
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
    const rows = typedAll(this.db, sql<{ key: string; id: number }>`
      SELECT json_extract(CASE WHEN json_valid(identifiers_json) THEN identifiers_json END, '$.openlibrary') AS key,
        MAX(id) AS id
      FROM books WHERE key IN (SELECT value FROM json_each(${JSON.stringify(keys)})) GROUP BY key
    `);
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
    return immediateTransaction(this.db, this.beforeWrite, () => {
      assertPositiveInt(bookId);
      // Undefined columns are omitted from SET. Merge individual identifier
      // keys against the stored value in the same statement, not a prior read.
      const row = typedGet(this.db, dbSql.updateTable("books").set({
        cover_path: patch.coverPath ?? undefined,
        duration_ms: patch.durationMs ?? undefined,
        word_count: patch.wordCount ?? undefined,
        published_at: patch.publishedAt ?? undefined,
        description: patch.description ?? undefined,
        description_html: patch.descriptionHtml ?? undefined,
        language: patch.language,
        identifiers_json: patch.identifiers && sql<string>`json_patch(
          CASE WHEN json_valid(identifiers_json) THEN identifiers_json ELSE '{}' END, ${JSON.stringify(patch.identifiers)})`,
        series_json: patch.series && JSON.stringify(normalizeSeries(patch.series)),
        openlibrary_metadata_version: patch.openLibraryMetadataVersion,
        openlibrary_hydrated_at: patch.openLibraryHydratedAt,
        updated_at: nowIso(),
      }).where("id", "=", bookId).returningAll());
      if (!row) throw new Error(`Book ${bookId} not found`);
      return row;
    });
  }

  getBookMetadata(bookId: number) {
    const row = this.getBookRow(bookId);
    return row && { ...row, identifiers: parseIdentifiers(row.identifiers_json), series: parseSeries(row.series_json) };
  }

  getBookRow(bookId: number): BookRow | null {
    assertPositiveInt(bookId);
    return typedGet(this.db, dbSql.selectFrom("books").selectAll().where("id", "=", bookId));
  }

  getBook(bookId: number, load?: LoadEditions): LibraryBook | null {
    const row = this.getBookRow(bookId);
    if (!row) return null;
    return this.toLibraryBook(row, load ? load([bookId]) : this.assets);
  }

  listBooks(limit: number, cursor?: number, q?: string, load?: LoadEditions): { items: LibraryBook[]; nextCursor?: number } {
    const safeLimit = Math.max(1, Math.min(200, Math.trunc(limit || 50)));
    let query = dbSql.selectFrom("books").selectAll();
    if (typeof cursor === "number" && cursor > 0) query = query.where("id", "<", cursor);
    if (q?.trim()) {
      const like = `%${q.trim()}%`;
      query = query.where(eb => eb.or([eb("title", "like", like), eb("author", "like", like)]));
    }
    const rows = typedAll(this.db, query.orderBy("id", "desc").limit(safeLimit));
    const items = this.project(rows, load);
    const nextCursor = rows.length === safeLimit ? rows[rows.length - 1]?.id : undefined;
    return { items, nextCursor };
  }

  hasBooks(): boolean {
    return Boolean(typedGet(this.db, dbSql.selectFrom("books").select("id").limit(1)));
  }

  listAllBooks(load?: LoadEditions): LibraryBook[] {
    const rows = typedAll(this.db, dbSql.selectFrom("books").selectAll().orderBy("added_at", "desc").orderBy("id", "desc"));
    return this.project(rows, load);
  }

  listBooksWithStaleOpenLibraryMetadata(currentVersion: number): BookRow[] {
    return typedAll(this.db, dbSql.selectFrom("books").selectAll().where("openlibrary_metadata_version", "<", currentVersion).orderBy("id"));
  }

  listBooksBySeries(target: { seriesKey?: string | null; seriesName?: string | null }, load?: LoadEditions): LibraryBook[] {
    const rows = typedAll(this.db, dbSql.selectFrom("books").selectAll().where("series_json", "is not", null).orderBy("title").orderBy("id"));
    return this.project(rows, load)
      .filter((book) => seriesMatches(book.series, target))
      .sort((a, b) => {
        const positionDelta = seriesPositionSortKey(a, target) - seriesPositionSortKey(b, target);
        if (positionDelta !== 0) return positionDelta;
        return a.title.localeCompare(b.title) || a.id - b.id;
      });
  }

  listBooksByAuthor(authorName: string, load?: LoadEditions): LibraryBook[] {
    const rows = typedAll(this.db, dbSql.selectFrom("books").selectAll()
      .where(sql<boolean>`author = ${authorName.trim()} COLLATE NOCASE`).orderBy("title").orderBy("id"));
    return this.project(rows, load);
  }

  listInProgressBooks(bookIds?: number[], load?: LoadEditions): LibraryBook[] {
    const ids = [...new Set(bookIds)];
    for (const id of ids) assertPositiveInt(id);
    const candidates = ids.length
      ? this.project(typedAll(this.db, sql<BookRow>`SELECT b.* FROM json_each(${JSON.stringify(ids)}) i
          JOIN books b ON b.id=i.value ORDER BY i.key`), load)
      : this.listAllBooks(load);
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
    const assetPaths = typedAll(this.db, sql<{ path: string }>`SELECT DISTINCT af.path AS path
         FROM ${sql.raw(claims)} af
         INNER JOIN assets a ON a.id = af.asset_id
         WHERE a.book_id = ${bookId}
           AND NOT EXISTS (
             SELECT 1
             FROM ${sql.raw(claims)} af2
             INNER JOIN assets a2 ON a2.id = af2.asset_id
             WHERE (af2.path = af.path OR af2.identity_path = af.path OR af2.source_path = af.path)
               AND a2.book_id <> ${bookId}
           )`);
    const transcriptPaths = typedAll(this.db, dbSql.selectFrom("manifestation_transcripts as mt")
      .innerJoin("manifestation_keys as m", "m.id", "mt.manifestation_id")
      .distinct().select("mt.transcript_path as path").where("m.book_id", "=", bookId)
      .where("mt.transcript_path", "is not", null).where("mt.transcript_path", "!=", "")
      .$narrowType<{ path: string }>());

    const book = this.getBookRow(bookId);
    let coverPath: string | null = null;
    if (book?.cover_path) {
      const shared = typedGet(this.db, dbSql.selectFrom("books").select("id").where("id", "!=", bookId).where("cover_path", "=", book.cover_path).limit(1));
      if (!shared) coverPath = book.cover_path;
    }

    return {
      assetPaths: assetPaths.map((row) => row.path),
      transcriptPaths: transcriptPaths.map((row) => row.path),
      coverPath
    };
  }

  deleteBook(bookId: number): boolean {
    if (typedGet(this.db, dbSql.selectFrom("lifecycle_evictions").select("namespace").where("namespace", "=", "item")
      .where("finished_at", "is", null).where(sql<boolean>`plan_json ->> '$.book'=${bookId}`)))
      throw new Error("Book cleanup is in progress");
    assertPositiveInt(bookId);
    return immediateTransaction(this.db, this.beforeWrite, () => {
      this.retireJobs(bookId);
      requests(this.db).removeBook(bookId);
      return typedRun(this.db, dbSql.deleteFrom("books").where("id", "=", bookId)).changes === 1;
    });
  }

  private project(rows: BookRow[], load?: LoadEditions) {
    const assets = load ? load(rows.map(row => row.id)) : this.assets;
    return rows.map(row => this.toLibraryBook(row, assets));
  }

  private toLibraryBook(row: BookRow, assets: Pick<BookAssets, "editions">): LibraryBook {
    const releases = this.bookReleases.forBook(row.id).filter(release => release.status !== "cancelled");
    const addedByUser = row.added_by_user_id ? this.identity.getUserById(row.added_by_user_id) : null;

    const audioStatuses = releases.filter((release) => release.media_type === "audio").map((release) => release.status);
    const ebookStatuses = releases.filter((release) => release.media_type === "ebook").map((release) => release.status);

    const { audio, ebookAsset } = assets.editions(row.id);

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
