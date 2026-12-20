import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import { SourceStore } from "@podible/lifecycle/contributions";
import { BookVersions } from "../db/lifecycle/book-versions";
import { bookPublicationGuard } from "../db/lifecycle/book-editions";
import type { Database } from "bun:sqlite";
import type { InferResult } from "@podible/database";
import { z } from "zod";
import type { MediaType, ReleaseRow, ReleaseStatus } from "../app-types";
import { nowIso } from "../db";
import { bookDownloads, bookReleaseRows, importReopened, writeBookRelease } from "../db/lifecycle/book-attempts";

type CreateReleaseInput = {
  writer?:number;
  reason?: "initial" | "upgrade" | "recovery" | "manual";
  bookId: number;
  provider: string;
  providerGuid?: string | null;
  title: string;
  mediaType: MediaType;
  infoHash: string;
  sizeBytes?: number | null;
  url: string;
  status?: ReleaseStatus;
};

const format = z.enum(["audio", "ebook"]);
const state = z.enum(["snatched", "downloading", "downloaded", "imported", "failed", "cancelled"]);
const id = (value: number) => {
  if (!Number.isSafeInteger(value) || value <= 0) throw new Error("Expected positive integer id");
  return value;
};
const hash = (value: string) => value.trim().toLowerCase();

function releases(db: Database) {
  return dbSql.selectFrom(bookReleaseRows(db)).selectAll();
}

function release(row: InferResult<ReturnType<typeof releases>>[number]): ReleaseRow {
  if (row.updated_at === null) throw new Error("Missing book release timestamp");
  return { ...row, updated_at: row.updated_at, media_type: format.parse(row.media_type), status: state.parse(row.status) };
}

export class BookReleases {
  constructor(private readonly db: Database, private readonly guard: () => void) {}

  create(input: CreateReleaseInput): ReleaseRow {
    return writeBookRelease(this.db, this.guard, attempts => {
      const now = nowIso();
      const offer = {
        book_id: id(input.bookId), provider: input.provider, provider_guid: input.providerGuid ?? null,
        title: input.title, media_type: format.parse(input.mediaType), info_hash: hash(input.infoHash),
        size_bytes: input.sizeBytes ?? null, url: input.url,
      };
      const status = state.parse(input.status ?? "snatched");
      const release = this.requireRelease(attempts.create(offer, status, now, input.reason, input.writer));
      if (input.reason === "manual") new SourceStore(this.db).authorize("book:"+release.id,"independent");
      return release;
    });
  }

  forHash(infoHash: string) {
    return typedAll(this.db, releases(this.db)
      .where("info_hash", "=", hash(infoHash)).orderBy("id")).map(release);
  }

  byInfoHash(infoHash: string, media?: MediaType) {
    const rows = this.forHash(infoHash).filter(row => !media || row.media_type === media);
    if (rows.length > 1) throw new Error("A shared book transfer requires a format");
    return rows[0] ?? null;
  }

  byProviderGuid(provider: string, guid: string) {
    const row = typedGet(this.db, releases(this.db)
      .where("provider", "=", provider).where("provider_guid", "=", guid).orderBy("id", "desc").limit(1));
    return row && release(row);
  }

  get(releaseId: number) {
    const row = typedGet(this.db, releases(this.db).where("id", "=", id(releaseId)));
    return row && release(row);
  }

  importReopened(releaseId: number, jobId: number) {
    if (importReopened(this.db, id(releaseId), id(jobId))) return true;
    return bookDownloads(this.db,jobId).some(row => row.current &&
      row.release_id === releaseId && row.release_status === "failed") &&
      !!typedGet(this.db, dbSql.selectFrom("jobs as j").innerJoin("lifecycle_acquisitions as a", "a.id", "j.acquisition_id")
        .select("j.id").where("j.id", "=", jobId).where("a.status", "=", "open"));
  }

  private requireRelease(releaseId: number) {
    const row = this.get(releaseId);
    if (!row) throw new Error("Unknown book release");
    return row;
  }

  forBook(bookId: number) {
    return typedAll(this.db, releases(this.db)
      .where("book_id", "=", id(bookId)).orderBy("id", "desc")).map(release);
  }

  setStatus(releaseId: number, status: ReleaseStatus, error?: string | null) {
    return writeBookRelease(this.db, this.guard, attempts => {
      const phase = state.parse(status);
      const now = nowIso();
      const previous = this.requireRelease(releaseId);
      const publication = (previous.status === "failed") !== (phase === "failed")
        ? bookPublicationGuard(this.db, previous.book_id, previous.media_type) : null;
      attempts.progress(id(releaseId), phase, error ?? null, now);
      if (publication) {
        new BookVersions(this.db).sourceChanged({ book_id: previous.book_id, kind: previous.media_type },
          releaseId, phase === "failed");
        publication.verify();
      }
      return this.requireRelease(releaseId);
    });
  }

  private missingImports() {
    // Never allocate a fresh import over a recorded writer, including historical downloads.
    return dbSql.selectFrom(bookReleaseRows(this.db)).leftJoin("assets as a", "a.source_release_id", "r.id")
      .leftJoin("jobs as j", join => join.onRef("j.release_id", "=", "r.id").on("j.type", "in", ["import", "download"]))
      .where("r.status", "=", "downloaded").where("r.provider", "!=", "manual")
      .where(sql<boolean>`NOT EXISTS (SELECT 1 FROM lifecycle_contributions d JOIN jobs w ON w.id=d.job_id
        WHERE w.type='acquire' AND d.release_id='book:'||r.id)`)
      .where("a.id", "is", null).where("j.id", "is", null);
  }

  downloadedWithoutAssets() {
    return typedAll(this.db, this.missingImports().select("r.id").orderBy("r.id"));
  }

  importCandidate(releaseId: number) {
    return typedGet(this.db, this.missingImports().select("r.book_id as bookId").where("r.id", "=", id(releaseId)));
  }
}
