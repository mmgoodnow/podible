import { typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";

// Books have one exact transfer per contributing release. Manual files have
// no contributor; editing an edition can remove a contribution, not reassign it.
export function bindBookSources(db: Database, scope: {version:string;added:readonly string[]} | {acquisition:string}) {
  const inventory = new InventoryStore(db);
  // Untouched files keep the exact origins already sealed by spliceFiles.
  // Only new files require a writable registration, even when they refer
  // to a source that already contributed another file.
  if ("version" in scope) {
    inventory.pruneSources(scope.version);
    if (!scope.added.length) return;
  }
  const sources = typedAll(db, sql<{version_id:string;acquisition_id:string;transfer_id:string;release_id:string;part:number}>`
    SELECT DISTINCT s.version_id,s.acquisition_id,d.transfer_id,r.release_id,s.part
    FROM lifecycle_file_sources s JOIN manifestation_keys v ON v.version_id=s.version_id
    JOIN lifecycle_release_sources r ON r.acquisition_id=s.acquisition_id AND r.part=s.part
    JOIN book_offers b ON 'book:' || b.id=r.release_id AND b.book_id=v.book_id AND b.media_type=v.kind
    JOIN lifecycle_source_pairs d ON d.acquisition_id=r.acquisition_id AND d.release_id=r.release_id
    JOIN lifecycle_transfer_custody owner ON owner.transfer_id=d.transfer_id AND owner.work_id='book:' || b.book_id
    JOIN lifecycle_transfers t ON t.id=d.transfer_id AND t.registration_id IS NOT NULL AND t.native_id=lower(b.info_hash)
    WHERE ${"version" in scope
      ? sql`s.version_id=${scope.version} AND s.file_id IN (SELECT value FROM json_each(${JSON.stringify(scope.added)}))`
      : sql`s.acquisition_id=${scope.acquisition}`}`);
  for (const row of sources)
    inventory.source(row.version_id,row.acquisition_id,row.transfer_id,row.release_id,row.part);
}
