import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";

import { torrentSql } from "./transfers";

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
export function bindBookSources(db: Database, scope: {version:string} | {acquisition:string}) {
  const inventory = new InventoryStore(db);
  if ("version" in scope) db.run(`DELETE FROM lifecycle_version_transfers AS o WHERE version_id=?
    AND NOT EXISTS (SELECT 1 FROM lifecycle_file_sources s
      WHERE s.version_id=o.version_id AND s.acquisition_id=o.acquisition_id AND s.part=o.part)`,[scope.version]);
  const sources = db.query<{version_id:string;acquisition_id:string;transfer_id:string},[string]>(`
    SELECT DISTINCT s.version_id,s.acquisition_id,d.transfer_id
    FROM lifecycle_file_sources s JOIN manifestation_keys v ON v.version_id=s.version_id
    JOIN book_offers b ON 'book:' || b.id=+s.acquisition_id AND b.book_id=v.book_id AND b.media_type=v.kind
    JOIN lifecycle_acquisition_transfers d ON d.acquisition_id=s.acquisition_id
    JOIN torrent_keys k ON k.transfer_id=d.transfer_id
    JOIN book_torrent_owners owner ON owner.torrent_id=k.id AND owner.book_id=b.book_id
    JOIN lifecycle_transfers t ON t.id=d.transfer_id AND t.native_id=lower(b.info_hash)
    WHERE ${"version" in scope ? "s.version_id" : "s.acquisition_id"}=?`).all("version" in scope ? scope.version : scope.acquisition);
  for (const row of sources)
    inventory.source(row.version_id,row.acquisition_id,row.transfer_id,row.acquisition_id);
}

// Validate the incoming proof once. A different offer for the same pack
// requires its manifest and path; ref-only imports can use the original key.
export function bindTvSource(db: Database, id: number, attempt: number, facts: string) {
  const inventory = new InventoryStore(db);
  const version = "tv:" + id, acquisition = "tv:" + attempt;
  const row = db.query<{client:string|null;native:string|null;transfer:string|null;release:string|null;bound:number},[string,string]>(`
    WITH v(facts_json) AS (VALUES(?1))
    SELECT v.facts_json ->> '$.source.ref.clientId' AS client,v.facts_json ->> '$.source.ref.nativeId' AS native,
      'torrent:' || t.id AS transfer,'offer:' || coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key) AS release,
      EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers d
        WHERE d.acquisition_id=?2 AND d.transfer_id='torrent:' || t.id) AS bound
    FROM v LEFT JOIN ${torrentSql().records} t ON ${tvIdentity}`).get(facts,acquisition)!;
  if (row.client===null && row.native===null) return;
  if (row.bound && row.transfer && row.release) {
    inventory.pair(acquisition,row.transfer,row.release);
    inventory.source(version,acquisition,row.transfer,row.release);
    return;
  }
  db.run(`INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id,expected_transfer,expected_release)
    VALUES(?,?,?,?,?)`,[version,row.client,row.native,row.transfer,row.transfer ? row.release : null]);
}
