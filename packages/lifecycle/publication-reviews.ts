import type { Database } from "bun:sqlite";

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
    const row = this.db.query<{value_json:string},[string,string]>(
      "SELECT value_json FROM lifecycle_publication_reviews WHERE version_id=? AND purpose=?").get(version,purpose);
    return row ? JSON.parse(row.value_json) : null;
  }

  stage(version: string, item: string, purpose: Purpose, intent: Review) {
    this.beforeWrite();
    if (!this.db.inTransaction || intent.status !== "staged") throw Error("Invalid publication review staging");
    this.insert(version,item,purpose,JSON.stringify(intent),new Date().toISOString());
  }

  private insert(version:string|null,item:string,purpose:Purpose,json:string,updated:string) {
    this.db.run(`INSERT INTO lifecycle_publication_reviews(version_id,item_id,purpose,value_json,updated_at)
      VALUES(?,?,?,?,?)`,[version,item,purpose,json,updated]);
  }

  restore(version:string,item:string,purpose:Purpose,json:string,updated:string) {
    this.beforeWrite();
    if (!this.db.inTransaction) throw Error("Expected review migration transaction");
    // Historical evidence for a deleted version cannot authorize publication.
    const exists = this.db.query("SELECT 1 FROM lifecycle_versions WHERE id=?").get(version);
    this.insert(exists ? version : null,item,purpose,json,updated);
  }

  finish<T extends Review>(version: string, purpose: Purpose, result: T) {
    this.beforeWrite();
    if (!this.db.inTransaction || result.status === "staged" || this.db.run(
      `UPDATE lifecycle_publication_reviews SET value_json=?,updated_at=?
       WHERE version_id=? AND purpose=? AND status='staged'`,
      [JSON.stringify(result),new Date().toISOString(),version,purpose]).changes !== 1)
      throw Error("Publication review changed");
  }
}
