import { BookVersions } from "../db/lifecycle/book-versions";
import type { Database } from "bun:sqlite";
import type { Selectable } from "kysely";
import { z } from "zod";
import type { MediaType, ReleaseRow, ReleaseStatus } from "../app-types";
import { nowIso } from "../db";
import { writeBookRelease } from "../db/lifecycle/book-attempts";
import type { DB } from "../db/schema";
import { dbSql, typedAll, typedGet } from "../db/typed";

type CreateReleaseInput = {
  reason?: "initial" | "upgrade" | "recovery";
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
const state = z.enum(["snatched", "downloading", "downloaded", "imported", "failed"]);
const id = (value: number) => {
  if (!Number.isSafeInteger(value) || value <= 0) throw new Error("Expected positive integer id");
  return value;
};
const hash = (value: string) => value.trim().toLowerCase();

function release(row: Selectable<DB["releases"]>): ReleaseRow {
  return { ...row, media_type: format.parse(row.media_type), status: state.parse(row.status) };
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
      if (attempts) return this.requireRelease(attempts.create(offer, status, now, input.reason));
      const row = typedGet(this.db, dbSql.insertInto("releases").values({
        ...offer, snatched_at: now, status, updated_at: now,
      }).returningAll());
      if (!row) throw new Error("Failed to record book release");
      return release(row);
    });
  }

  byInfoHash(infoHash: string) {
    const row = typedGet(this.db, dbSql.selectFrom("releases").selectAll().where("info_hash", "=", hash(infoHash)));
    return row && release(row);
  }

  byProviderGuid(provider: string, guid: string) {
    const row = typedGet(this.db, dbSql.selectFrom("releases").selectAll()
      .where("provider", "=", provider).where("provider_guid", "=", guid).orderBy("id", "desc").limit(1));
    return row && release(row);
  }

  get(releaseId: number) {
    const row = typedGet(this.db, dbSql.selectFrom("releases").selectAll().where("id", "=", id(releaseId)));
    return row && release(row);
  }

  private requireRelease(releaseId: number) {
    const row = this.get(releaseId);
    if (!row) throw new Error("Unknown book release");
    return row;
  }

  forBook(bookId: number) {
    return typedAll(this.db, dbSql.selectFrom("releases").selectAll()
      .where("book_id", "=", id(bookId)).orderBy("id", "desc")).map(release);
  }

  setStatus(releaseId: number, status: ReleaseStatus, error?: string | null) {
    return writeBookRelease(this.db, this.guard, attempts => {
      const phase = state.parse(status);
      const now = nowIso();
      if (attempts) {
        const previous = this.requireRelease(releaseId);
        attempts.progress(id(releaseId), phase, error ?? null, now);
        if ((previous.status === "failed") !== (phase === "failed")) {
          new BookVersions(this.db).sourceChanged({ book_id: previous.book_id, kind: previous.media_type },
            releaseId, phase === "failed");
        }
        return this.requireRelease(releaseId);
      }
      const row = typedGet(this.db, dbSql.updateTable("releases")
        .set({ status: phase, error: error ?? null, updated_at: now })
        .where("id", "=", id(releaseId)).returningAll());
      if (!row) throw new Error("Unknown book release");
      return release(row);
    });
  }

  private missingImports() {
    return dbSql.selectFrom("releases as r").leftJoin("assets as a", "a.source_release_id", "r.id")
      .where("r.status", "=", "downloaded").where("a.id", "is", null);
  }

  downloadedWithoutAssets() {
    return typedAll(this.db, this.missingImports().select("r.id").orderBy("r.id"));
  }

  importCandidate(releaseId: number) {
    const current = typedGet(this.db, this.missingImports().select("r.book_id").where("r.id", "=", id(releaseId)));
    if (!current) return null;
    const jobs = typedAll(this.db, dbSql.selectFrom("jobs").select("id")
      .where("release_id", "=", releaseId).where("type", "=", "import"));
    return { bookId: current.book_id, jobIds: jobs.map(job => job.id) };
  }
}
