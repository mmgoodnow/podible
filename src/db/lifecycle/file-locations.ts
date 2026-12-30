import type { Database } from "bun:sqlite";
import { observedTransfer } from "@podible/lifecycle/publication-facts";
import { sql, typedAll, typedGet } from "@podible/database";
import { torrentLocation } from "@podible/lifecycle/registration";

export type Binding = {
  file:string; path:string; size:number; transfer:string; clientId:string; infoHash:string; location:string;
  consumer:string|null; registration:number; offer:string;
};

// Both the original registration and later consumers are references to
// files. A registration can be retired while its object remains selected.
export function fileBindings(db:Database, files:readonly string[], transfers:readonly string[],publisher?:string) {
  return typedAll(db,sql<Binding>`
    SELECT x.file_id AS file,f.path,f.size_bytes AS size,x.transfer_id AS transfer,
      t.client_id AS clientId,t.native_id AS infoHash,t.location_json AS location,
      t.registration_id AS registration,t.offer_key AS offer,
      (SELECT json_group_array(json_array(s.registration_no,s.operation_id) ORDER BY s.registration_no,s.operation_id)
        FROM lifecycle_seed_files s WHERE s.file_id=x.file_id AND s.transfer_id=x.transfer_id HAVING count(*)>0) AS consumer
    FROM lifecycle_transfer_files x JOIN lifecycle_files f ON f.id=x.file_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.registration_id IS NOT NULL
    WHERE (x.file_id IN (SELECT value FROM json_each(${JSON.stringify(files)}))
      OR x.transfer_id IN (SELECT value FROM json_each(${JSON.stringify(transfers)})))
      AND (${publisher ?? null} IS NULL OR EXISTS(
        SELECT 1 FROM lifecycle_version_files m JOIN lifecycle_publications p USING(version_id,item_id)
        WHERE m.file_id=x.file_id AND p.status='active' AND p.publisher_id=${publisher ?? null}))
    ORDER BY x.file_id,x.transfer_id LIMIT 5001`);
}

// The sealed observation supplies the client identity and original member
// names. A graph edge alone never grants permission to create a path.
export function boundTransfer(db:Database,row:Binding) {
  const owner=typedGet(db,sql<{id:string}>`SELECT acquisition_id AS id FROM lifecycle_source_observations
    WHERE kind='transfer' AND ref=${row.transfer} ORDER BY sequence DESC,position DESC,acquisition_id LIMIT 1`);
  const t=owner && observedTransfer(db,owner.id,row.transfer);
  const location=torrentLocation(JSON.parse(row.location));
  if (t?.id===row.transfer && t.identity===row.infoHash && t.release===row.offer && t.registration &&
      t.authority==="managed" && t.protection==="read-only" && t.placement.client===row.clientId &&
      t.placement.target===location.relativePath) return t;
}
