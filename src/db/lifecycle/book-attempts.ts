import type { Database } from "bun:sqlite";
import { AttemptStore } from "@podible/lifecycle/store";
import { usesLifecycle } from "./installation";
import type { ReleaseStatus } from "../../app-types";
import type { DB } from "../schema";
import { dbSql, typedGet } from "../typed";

/** Called inside the offline conversion, after attempts and their items exist. */
export function migrateBookAttempts(db: Database) {
  if (!db.inTransaction) throw new Error("Book attempt migration requires a transaction");
  // Rename in place so jobs, assets and torrent bindings keep referencing the numeric key.
  db.exec(`
    DROP INDEX IF EXISTS idx_releases_book_status;
    ALTER TABLE releases RENAME TO book_offers;
    ALTER TABLE book_offers DROP COLUMN snatched_at;
    ALTER TABLE book_offers DROP COLUMN status;
    ALTER TABLE book_offers DROP COLUMN error;
    ALTER TABLE book_offers DROP COLUMN updated_at;
    CREATE VIEW releases AS
      SELECT o.id,o.book_id,o.provider,o.provider_guid,o.title,o.media_type,o.info_hash,o.size_bytes,o.url,
        a.created_at AS snatched_at,a.phase AS status,a.error,a.updated_at
      FROM book_offers o JOIN lifecycle_acquisitions a ON a.id='book:' || o.id;
  `);
}

type BookOffer = Omit<DB["releases"], "snatched_at" | "status" | "error" | "updated_at">;
const sql = dbSql.withTables<{ book_offers: BookOffer }>();

class BookAttempts {
  private readonly store: AttemptStore;
  constructor(private readonly db: Database) { this.store = new AttemptStore(db); }

  create(offer: Omit<BookOffer, "id">, phase: ReleaseStatus, createdAt: string, reason = "snatch") {
    const row = typedGet(this.db, sql.insertInto("book_offers").values(offer).returning("id"));
    if (!row) throw new Error("Failed to record book offer");
    this.store.start({ id: "book:" + row.id, reason, createdAt,
      itemIds: [offer.media_type + ":" + offer.book_id] });
    this.progress(row.id, phase, null, createdAt);
    return row.id;
  }

  progress(id: number, phase: ReleaseStatus, error: string | null, updatedAt: string) {
    this.store.progress("book:" + id, { phase, error, updatedAt, finished: phase === "imported" || phase === "failed" });
  }
}

export function writeBookRelease<T>(db: Database, guard: () => void, write: (attempts: BookAttempts | null) => T): T {
  if (!usesLifecycle(db)) {
    guard();
    return write(null);
  }
  return db.transaction(() => {
    guard();
    return write(new BookAttempts(db));
  }).immediate();
}
