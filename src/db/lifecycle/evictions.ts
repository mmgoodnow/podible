import { readFileSync } from "node:fs";
import { EvictionStore, installEvictions, type EvictionRow } from "@podible/lifecycle/evictions";
import type { Database } from "bun:sqlite";
import { fileManifest, VersionStore } from "@podible/lifecycle/store";
import { executionJoin, liveExecution } from "../execution-link";

export function migrateEvictions(db:Database) {
  if (!db.inTransaction) throw new Error("Cleanup conversion requires a transaction");
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='retention_evictions'").get()) {
    if (db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_evictions'").get()) return;
    throw new Error("Missing cleanup journal");
  }
  installEvictions(db);
  const catalog = readFileSync(new URL("../catalog.sql",import.meta.url),"utf8");
  const bindings = catalog.match(/-- Eviction bindings([\s\S]+?)-- End eviction bindings/)?.[1];
  const table = catalog.match(/CREATE TABLE tv_episode_absences [^;]+;/)?.[0];
  const index = catalog.match(/CREATE INDEX tv_absences_by_eviction [^;]+;/)?.[0];
  if (!bindings || !table || !index) throw new Error("Missing cleanup schema");
  db.exec(`DROP INDEX IF EXISTS retention_tv_job; ${bindings}`);
  const store = new EvictionStore(db);
  for (const row of db.query<EvictionRow,[]>("SELECT * FROM retention_evictions ORDER BY rowid").iterate())
    store.insert(row);

  db.exec(`CREATE TEMP TABLE eviction_links AS SELECT target_id,episode_id,eviction_id FROM tv_episode_absences;
    DROP TABLE tv_episode_absences;
    ${table}
    ${index}
    INSERT INTO tv_episode_absences SELECT * FROM eviction_links;
    DROP TABLE eviction_links;
    DROP TABLE retention_evictions;`);
  if (db.query("PRAGMA foreign_key_check(tv_episode_absences)").get())
    throw new Error("Invalid cleanup references");
}

// Retaining version history must not make an evicted file readable again.
// A superseding request can restore the edition only if every part survived.
export const hiddenVersions = `SELECT plan_json ->> '$.version' FROM lifecycle_evictions
  WHERE namespace='item' AND plan_json ->> '$.version' IS NOT NULL
    AND (finished_at IS NULL OR result_json ->> '$.restored' IS NOT 1)`;

export class BookRemovalInventory {
  constructor(private db:Database) {}

  editions(after=0) {
    return this.db.query<{id:number;book:number;item:string;version:string;publisher:string|null;created:string},[number]>(`
      SELECT m.id,m.book_id book,p.item_id item,p.version_id version,p.publisher_id publisher,v.created_at created
      FROM manifestation_keys m JOIN lifecycle_versions v ON v.id=m.version_id
      JOIN lifecycle_publications p ON p.version_id=v.id AND p.item_id=m.kind||':'||m.book_id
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

  // This path has no independent copy at the client. Any transfer or
  // competing inventory claim protects the whole edition.
  exclusiveFiles(item:string, version:string) {
    const live = liveExecution(this.db);
    const safe = this.db.query(`SELECT 1 FROM lifecycle_versions v
      JOIN lifecycle_version_items m ON m.version_id=v.id
      JOIN lifecycle_items i ON i.id=m.item_id
      WHERE v.id=?1 AND i.id=?2 AND v.file_manifest=${fileManifest}
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=v.id AND item_id<>i.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_transfers WHERE version_id=v.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE item_id=i.id AND status='staged')
      AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items m
        JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
        LEFT JOIN jobs j ON j.acquisition_id=a.id ${executionJoin}
        WHERE m.item_id=i.id AND m.reserved=1 AND
          CASE WHEN j.id IS NULL THEN a.finished_at IS NULL ELSE (${live}) IS NOT 0 END)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_files f JOIN lifecycle_files l ON l.id=f.file_id
        WHERE f.version_id=v.id AND (
          EXISTS (SELECT 1 FROM lifecycle_version_files other WHERE other.file_id=l.id AND other.version_id<>v.id)
          OR EXISTS (SELECT 1 FROM lifecycle_files other WHERE other.path=l.path AND other.id<>l.id)
          OR EXISTS (SELECT 1 FROM asset_file_keys k WHERE k.inventory_id<>l.id
            AND (k.identity_path=l.path OR k.source_path=l.path))
          OR EXISTS (SELECT 1 FROM lifecycle_seed_files s WHERE s.file_id=l.id OR s.pending_file=l.id)))
      `).get(version,item);
    if (!safe) return [];
    return this.db.query<{id:string;path:string;size:number},[string]>(`
      SELECT l.id,l.path,l.size_bytes AS size FROM lifecycle_version_files f
      JOIN lifecycle_files l ON l.id=f.file_id WHERE f.version_id=? ORDER BY f.sequence,f.file_id LIMIT 21`).all(version);
  }

  restore(item:string,version:string,publisher:string|null,paths:string[]) {
    const present = this.db.query<{id:string},[string,string,string]>(`
      SELECT l.id FROM lifecycle_version_files f JOIN lifecycle_files l ON l.id=f.file_id
      WHERE f.item_id=? AND f.version_id=? AND l.path IN (SELECT value FROM json_each(?))
    `).all(item,version,JSON.stringify(paths)).map(row=>row.id);
    if (present.length!==paths.length) return false;
    return new VersionStore(this.db).restore([{item,version,publisher}],present).has(item);
  }

  withdraw(item:string,version:string) {
    if (!new VersionStore(this.db).unpublish(item,version).changes) throw new Error("Book selection changed");
  }
}
