import type { Database } from "bun:sqlite";
import type { Selectable } from "kysely";
import type { DB } from "../schema";

// The old worker dispatched an import child; newer downloads publish directly.
// Neither a release nor its acquisition uniquely identifies the publishing job.
const producer = `
  FROM jobs j JOIN assets a ON a.book_id=j.book_id AND a.source_release_id=j.release_id
  JOIN book_offers b ON b.id=j.release_id AND b.book_id=j.book_id
  JOIN manifestation_keys m ON m.id=a.manifestation_id AND m.book_id=b.book_id AND m.kind=b.media_type
  JOIN lifecycle_acquisition_items i ON i.acquisition_id=j.acquisition_id AND i.item_id=m.kind || ':' || m.book_id
  WHERE j.type IN ('import','download') AND j.acquisition_id='book:' || b.id`;

export function installBookOutputs(db: Database) {
  const installed = () => db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='book_import_outputs'").get();
  if (installed()) return;
  db.transaction(() => {
    if (installed()) return;
    db.exec(`CREATE TABLE book_import_outputs(
      job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
      asset_id INTEGER NOT NULL UNIQUE REFERENCES assets(id) ON DELETE CASCADE
    ) STRICT;
    INSERT INTO book_import_outputs(job_id,asset_id)
      SELECT j.id,a.id ${producer} AND a.import_key='import:' || j.id;`);
  }).immediate();
}

export function recordBookOutput(db: Database, jobId: number, assetId: number) {
  if (!db.inTransaction) throw new Error("Book output requires an asset transaction");
  const result = db.run(`INSERT INTO book_import_outputs(job_id,asset_id)
    SELECT j.id,a.id ${producer} AND j.id=? AND a.id=?`, [jobId,assetId]);
  if (!result.changes) throw new Error("Book output does not match its producer");
}

export function bookOutput(db: Database, jobId: number) {
  return db.query<Selectable<DB["assets"]>,[number]>(`
    SELECT a.* ${producer} AND j.id=?1 AND a.id=(SELECT asset_id FROM book_import_outputs WHERE job_id=?1)`).get(jobId);
}

export function bookProducer(db: Database, assetId: number) {
  return db.query<{id:number},[number]>(`
    SELECT j.id ${producer} AND a.id=?1 AND j.id=(SELECT job_id FROM book_import_outputs WHERE asset_id=?1)`).get(assetId)?.id ?? null;
}
