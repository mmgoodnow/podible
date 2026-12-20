import type { Database } from "bun:sqlite";
import { VersionStore } from "@podible/lifecycle/store";
import { executionJoin, liveExecution } from "../execution-link";

// Retaining version history must not make an evicted file readable again.
// A superseding request can restore the edition only if every part survived.
export const hiddenVersions = `SELECT plan_json ->> '$.version' FROM lifecycle_evictions
  WHERE namespace='item' AND plan_json ->> '$.version' IS NOT NULL
    AND (finished_at IS NULL OR result_json ->> '$.restored' IS NOT 1)`;

export class BookRemovalInventory {
  constructor(private db:Database) {}

  editions(after=0) {
    return this.db.query<{id:number;book:number;item:string;version:string;publisher:string|null},[number]>(`
      SELECT m.id,m.book_id book,p.item_id item,p.version_id version,p.publisher_id publisher
      FROM manifestation_keys m JOIN lifecycle_publications p ON p.version_id=m.version_id AND p.item_id=m.kind||':'||m.book_id
      WHERE p.status='active' AND m.id>? ORDER BY m.id LIMIT 20`).all(after);
  }

  selection(item:string) {
    return this.db.query<{version:string;publisher:string|null},[string]>(
      "SELECT version_id version,publisher_id publisher FROM lifecycle_publications WHERE item_id=? AND status='active'").get(item);
  }

  bookBusy(book:number) {
    return !!this.db.query(`SELECT 1 FROM lifecycle_transfer_custody WHERE work_id='book:'||?1
      UNION ALL SELECT 1 FROM jobs j ${executionJoin}
      WHERE j.book_id=?1 AND (${liveExecution(this.db)}) IS NOT 0 LIMIT 1`).get(book);
  }

  restore(item:string,version:string,publisher:string|null,paths:string[]) {
    const present = this.db.query<{id:string},[string,string,string]>(`
      SELECT l.id FROM lifecycle_version_files f JOIN lifecycle_files l ON l.id=f.file_id
      WHERE f.item_id=? AND f.version_id=? AND l.path IN (SELECT value FROM json_each(?))
    `).all(item,version,JSON.stringify(paths)).map(row=>row.id);
    if (present.length!==paths.length) return false;
    return new VersionStore(this.db).restore([{item,version,publisher}],present).has(item);
  }
}
