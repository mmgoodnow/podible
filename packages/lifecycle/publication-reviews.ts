import type { Database } from "bun:sqlite";
import { dbSql, typedGet, typedRun } from "@podible/database";

export const publicationReviewSchema = `
  CREATE TABLE IF NOT EXISTS lifecycle_publication_reviews (
    version_id TEXT UNIQUE,
    item_id TEXT NOT NULL,
    purpose TEXT NOT NULL CHECK(purpose IN ('upgrade','repair')),
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    status TEXT GENERATED ALWAYS AS (value_json ->> '$.status') NOT NULL
      CHECK(status IN ('staged','active','retained')),
    FOREIGN KEY(version_id,item_id) REFERENCES lifecycle_version_items ON DELETE CASCADE
  ) STRICT;`;

type Purpose = "upgrade" | "repair";
type Review = { status: "staged" | "active" | "retained" };

export class PublicationReviews {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void) {}

  get(version: string, purpose: Purpose): unknown {
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_publication_reviews").select("value_json")
      .where("version_id", "=", version).where("purpose", "=", purpose));
    return row ? JSON.parse(row.value_json) : null;
  }

  stage(version: string, item: string, purpose: Purpose, intent: Review) {
    this.beforeWrite();
    if (!this.db.inTransaction || intent.status !== "staged") throw Error("Invalid publication review staging");
    typedRun(this.db, dbSql.insertInto("lifecycle_publication_reviews").values({
      version_id: version, item_id: item, purpose, value_json: JSON.stringify(intent), updated_at: new Date().toISOString(),
    }));
  }

  finish<T extends Review>(version: string, purpose: Purpose, result: T) {
    this.beforeWrite();
    if (!this.db.inTransaction || result.status === "staged" || typedRun(this.db,
      dbSql.updateTable("lifecycle_publication_reviews")
        .set({ value_json: JSON.stringify(result), updated_at: new Date().toISOString() })
        .where("version_id", "=", version).where("purpose", "=", purpose).where("status", "=", "staged")).changes !== 1)
      throw Error("Publication review changed");
  }
}
