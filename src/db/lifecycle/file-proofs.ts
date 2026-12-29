import { typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";

import { torrentRecords } from "./transfers";

export const tvIdentity = `json_type(v.facts_json,'$.source.ref.clientId')='text' AND v.facts_json ->> '$.source.ref.clientId'=t.client_id
      AND json_type(v.facts_json,'$.source.ref.nativeId')='text' AND v.facts_json ->> '$.source.ref.nativeId'=t.native_id
      AND (json_type(v.facts_json,'$.source.offerKey') IS NULL OR
        (json_type(v.facts_json,'$.source.offerKey')='text' AND v.facts_json ->> '$.source.offerKey'<>''))
      AND (json_type(v.facts_json,'$.selectedOfferKey') IS NULL OR
        (json_type(v.facts_json,'$.selectedOfferKey')='text' AND v.facts_json ->> '$.selectedOfferKey'=
          coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key)))
      AND (json_type(v.facts_json,'$.source.manifest') IS NULL OR (
        json_type(v.facts_json,'$.source.manifest.infoHash')='text' AND v.facts_json ->> '$.source.manifest.infoHash'=t.native_id))
      AND (json_type(v.facts_json,'$.source.location') IS NULL OR (
        v.facts_json ->> '$.source.location.rootId'='tv'
        AND json_type(v.facts_json,'$.source.location.relativePath')='text'
        AND CASE WHEN json_valid(t.location_json) THEN t.location_json ->> '$.rootId'='tv'
          AND nullif(t.location_json ->> '$.relativePath','')=v.facts_json ->> '$.source.location.relativePath' END
      ))
      -- Only the original offer can rely on a historical ref alone.
      AND (coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key)=nullif(t.offer_key,'') OR (
        json_type(v.facts_json,'$.source.offerKey')='text' AND json_type(v.facts_json,'$.selectedOfferKey')='text'
        AND json_type(v.facts_json,'$.source.manifest')='object' AND json_type(v.facts_json,'$.source.location')='object'))`;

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

// Validate the incoming proof once. A different offer for the same pack
// requires its manifest and path; ref-only imports can use the original key.
export function bindTvSource(db: Database, id: number, attempt: number, facts: string) {
  const inventory = new InventoryStore(db);
  const version = "tv:" + id, acquisition = "tv:" + attempt;
  const row = typedGet(db, sql<{client:string|null;native:string|null;transfer:string|null;release:string|null;bound:number}>`
    WITH v(facts_json) AS (VALUES(${facts}))
    SELECT v.facts_json ->> '$.source.ref.clientId' AS client,v.facts_json ->> '$.source.ref.nativeId' AS native,
      t.transfer_id AS transfer,'offer:' || coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key) AS release,
      EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers d
        WHERE d.acquisition_id=${acquisition} AND d.transfer_id=t.transfer_id) AS bound
    FROM v LEFT JOIN ${sql.raw(torrentRecords)} t ON ${sql.raw(tvIdentity)}`)!;
  if (row.bound && row.transfer && row.release) {
    inventory.pair(acquisition,row.transfer,row.release);
    inventory.source(version,acquisition,row.transfer,row.release);
    return;
  }
  inventory.holdSource(version,row);
}
