import type { Database } from "bun:sqlite";
import { randomUUID } from "node:crypto";
import { assignDestination } from "../../src/db/lifecycle/writer-destinations";

// A migrated import is evidence, never new import work. Reuse the stored
// release's acquisition and the same contribution grant its writer left.
export function archivedImport(db: Database, book: number, release: number, input: { userReportedIssue?: boolean } = {}) {
  return db.transaction(() => {
    const now = Date.now();
    const report = db.query<{id:number}, [string,string,string,number,number,number,number,number]>(`
      INSERT INTO operations(id,kind,stage,status,input_json,created_at,book_id,release_id,acquisition_id,due_ms,updated_ms)
      SELECT ?,'import','archived','done',?,?,?,?,acquisition_id,?,?
      FROM lifecycle_release_sources WHERE release_id='book:'||? RETURNING receipt AS id`)
      .get("historical:"+randomUUID(),JSON.stringify(input),new Date(now).toISOString(),book,release,now,now,release);
    if (!report || !assignDestination(db,report.id,input))
      throw Error("Missing archived import contribution");
    return report.id;
  })();
}
