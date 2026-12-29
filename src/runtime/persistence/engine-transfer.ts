import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet } from "@podible/database";
import type { Transfer } from "@podible/engine/values/engine";
import { consumerManifest, InventoryStore } from "@podible/lifecycle/store";

// A registration may be shared. An extra consumer, even one that cannot
// be cross-referenced to a catalog item, vetoes changes to its layout.
export function transferAccess(db:Database, acquisition:string, check:()=>void) {
  function exclusive(t:Transfer,root:string) {
    check();
    if (t.authority!=="managed" || !t.identity || t.id!=="torrent:"+t.placement.client+":"+t.identity) return false;
    return !!typedGet(db,sql`SELECT 1 FROM lifecycle_transfers t
      JOIN lifecycle_transfer_custody c ON c.transfer_id=t.id
      JOIN lifecycle_source_pairs p ON p.transfer_id=t.id
      JOIN lifecycle_acquisition_items x ON x.acquisition_id=p.acquisition_id
      JOIN lifecycle_items a ON a.id=x.item_id
      WHERE t.id=${t.id} AND t.client_id=${t.placement.client} AND t.native_id=${t.identity}
        AND t.offer_key=${t.release} AND t.registration_id IS NOT NULL
        AND json_extract(t.location_json,'$.relativePath')=${t.placement.target}
        AND json_extract(t.location_json,'$.rootId')=${root}
        AND p.acquisition_id=${acquisition} AND a.work_id=c.work_id
        AND t.consumer_manifest=${sql.raw(consumerManifest)}
        AND ((t.consumer_manifest=json_array(${acquisition})
          AND NOT EXISTS (SELECT 1 FROM lifecycle_version_origins o WHERE o.transfer_id=t.id))
          OR (${t.protection==="read-only" ? 1 : 0}=1 AND NOT EXISTS (
            SELECT 1 FROM lifecycle_acquisition_transfers b LEFT JOIN lifecycle_acquisitions o ON o.id=b.acquisition_id
            WHERE b.transfer_id=t.id AND b.acquisition_id<>${acquisition} AND (o.id IS NULL OR o.status='open')
          ) AND NOT EXISTS (SELECT 1 FROM lifecycle_version_origins o JOIN lifecycle_publications v USING(version_id)
            WHERE o.transfer_id=t.id)))
        AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h WHERE h.expected_transfer=t.id
          OR (h.client_id=t.client_id AND h.native_id=t.native_id))`);
  }
  // Persist each immutable file edge before the first link. A crash can
  // leave an extra retention root, never an unrecorded reader.
  function retain(t:Transfer,root:string,source:string,paths:readonly {path:string;size:number}[]) {
    db.transaction(()=>{
      if (!exclusive(t,root)) throw Error("Transfer is no longer exclusive");
      const inventory=new InventoryStore(db);
      const ids=paths.map(file=>{
        const rows=typedAll(db,sql<{id:string}>`SELECT DISTINCT f.id FROM lifecycle_files f
          JOIN lifecycle_transfer_files s ON s.file_id=f.id
          JOIN lifecycle_version_files m ON m.file_id=f.id
          JOIN lifecycle_publications p USING(version_id,item_id)
          WHERE s.transfer_id=${source} AND f.path=${file.path} AND f.size_bytes=${file.size}
            AND p.status='active' AND p.publisher_id=${acquisition}`);
        if (rows.length!==1) throw Error("Missing or changed transfer source");
        return rows[0]!.id;
      });
      const prior=typedAll(db,sql<{file:string}>`SELECT file_id AS file FROM lifecycle_seed_files WHERE transfer_id=${t.id}`);
      if (prior.some(r=>!ids.includes(r.file))) throw Error("Seed file allocation changed");
      for (const id of ids) inventory.importSeed(t.id,id);
    })();
  }
  return {exclusive,retain};
}
