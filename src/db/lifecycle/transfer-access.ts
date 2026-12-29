import type { Database } from "bun:sqlite";
import { sql, typedGet } from "@podible/database";
import { consumerManifest } from "@podible/lifecycle/store";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import type { Transfer } from "@podible/engine/values/engine";

// Both a returning claim and a change of file layout require current
// custody of the exact registration, with no competing writer.
export function exclusiveTransfer(db:Database, acquisition:string, t:Transfer, root:string) {
  if (t.authority!=="managed" || !t.identity || t.id!=="torrent:"+t.placement.client+":"+t.identity) return false;
  if (t.returning && new RegistrationJournal(db).review({clientId:t.placement.client,infoHash:t.identity}).status!=="idle")
    return false;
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
