import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { VersionStore } from "@podible/lifecycle/store";
import { hasOpenBookAcquisition } from "./demand";
import { executionJoin, liveExecution } from "../execution-link";

// Retaining version history must not make an evicted file readable again.
// A superseding request can restore the edition only if every part survived.
export const hiddenVersions = `SELECT plan_json ->> '$.version' FROM lifecycle_evictions
  WHERE namespace='item' AND plan_json ->> '$.version' IS NOT NULL
    AND (finished_at IS NULL OR result_json ->> '$.restored' IS NOT 1)`;

export class BookRemovalInventory {
  constructor(private db:Database, private readonly beforeWrite: () => void = () => {}) {}

  editions(after=0) {
    return typedAll(this.db, dbSql.selectFrom("manifestation_keys as m").innerJoin("lifecycle_publications as p", "p.version_id", "m.version_id")
      .select(["m.id", "m.book_id as book", "p.item_id as item", "p.version_id as version", "p.publisher_id as publisher"])
      .where(sql<boolean>`p.item_id=m.kind||':'||m.book_id`).where("p.status", "=", "active")
      .where("m.id", ">", after).orderBy("m.id").limit(20));
  }

  selection(item:string) {
    return typedGet(this.db, dbSql.selectFrom("lifecycle_publications").select(["version_id as version", "publisher_id as publisher"])
      .where("item_id", "=", item).where("status", "=", "active"));
  }

  bookBusy(book:number) {
    return hasOpenBookAcquisition(this.db,book) || !!typedGet(this.db, sql`SELECT 1 FROM lifecycle_transfer_custody WHERE work_id='book:'||${book}
      UNION ALL SELECT 1 FROM jobs j ${sql.raw(executionJoin)}
      WHERE j.book_id=${book} AND (${sql.raw(liveExecution(this.db))}) IS NOT 0 LIMIT 1`);
  }

  restore(item:string,version:string,publisher:string|null,paths:string[]) {
    if (!this.db.inTransaction) throw new Error("Restoration requires a cleanup transaction");
    this.beforeWrite();
    const present = typedAll(this.db, dbSql.selectFrom("lifecycle_version_files as f").innerJoin("lifecycle_files as l", "l.id", "f.file_id")
      .select("l.id").where("f.item_id", "=", item).where("f.version_id", "=", version)
      .where(sql<boolean>`l.path IN (SELECT value FROM json_each(${JSON.stringify(paths)}))`)).map(row=>row.id);
    if (present.length!==paths.length) return false;
    return new VersionStore(this.db).restore([{item,version,publisher}],present).has(item);
  }
}
