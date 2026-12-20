import { typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { provenFiles, provenOrigins } from "@podible/lifecycle/store";
import type { TorrentRecord } from "@podible/lifecycle/registration";

// Only read through a proved origin. The registration's original offer is
// not necessarily the one that supplied this version.
function videoSources(origins:string) {
  return `(
  SELECT o.*,t.registration_id AS id,t.location_json,
    substr(o.release_id,length('offer:')+1) AS offer_key,t.observation_json,
    t.backend,t.root_path,t.root_token,t.ownership_tag,t.stewardship_binding_json
  FROM (${origins}) o
  JOIN lifecycle_transfers t ON t.id=o.transfer_id
  WHERE t.registration_id IS NOT NULL AND o.release_id GLOB 'offer:?*'
)`;
}

export const videoOrigins = videoSources(provenOrigins);
const videoFiles = videoSources(provenFiles);

export const originColumns = `o.id,o.client_id,o.native_id,o.location_json,o.offer_key,o.observation_json,
  o.backend,o.root_path,o.root_token,o.ownership_tag,o.stewardship_binding_json`;

// Denial evidence only. Without a proved origin, any attempt for this
// contribution could have supplied the bytes. Never use these rows to
// authorize replacement, retirement, or control of a registration.
export function defectCandidates(db: Database, scope: { fileId: string } | { versionId: string }) {
  return typedAll(db, sql<{ key: string; infoHash: string; heldHash: string | null }>`
    SELECT DISTINCT coalesce(CASE WHEN o.release_id GLOB 'offer:?*' THEN substr(o.release_id,7) END,t.offer_key,'') AS key,
      coalesce(t.native_id,'') AS infoHash,h.native_id AS heldHash
    FROM lifecycle_versions v
    LEFT JOIN lifecycle_version_files f ON f.version_id=v.id
    LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    LEFT JOIN lifecycle_origin_holds h ON h.version_id=v.id
    LEFT JOIN lifecycle_version_origins o ON o.version_id=v.id
      AND o.acquisition_id=coalesce(s.acquisition_id,v.acquisition_id) AND (s.part IS NULL OR s.part=o.part) AND h.version_id IS NULL
    LEFT JOIN lifecycle_acquisition_transfers a ON a.acquisition_id=coalesce(s.acquisition_id,v.acquisition_id)
      AND (o.transfer_id IS NULL OR a.transfer_id=o.transfer_id)
    LEFT JOIN lifecycle_transfers t ON t.id=a.transfer_id
    WHERE ${sql.ref("fileId" in scope ? "f.file_id" : "v.id")}=${"fileId" in scope ? scope.fileId : scope.versionId}`);
}

// An empty result means no verified download, even for a single candidate.
export function versionDownloads(db: Database, versionId: string) {
  return typedAll(db, sql<TorrentRecord>`
    SELECT DISTINCT ${sql.raw(originColumns)} FROM ${sql.raw(videoOrigins)} o WHERE o.version_id=${versionId} ORDER BY o.id`);
}

export function lostFileDownloads(db: Database, namespace: "movie-target" | "tv-target", targetId: number) {
  return typedAll(db, sql<{ offer_key: string; native_id: string }>`
    SELECT DISTINCT o.offer_key,o.native_id FROM media_content_losses l
    JOIN ${sql.raw(videoFiles)} o ON o.file_id='managed:' || l.file_id
      AND o.item_id GLOB CASE WHEN l.namespace='movie-target' THEN 'movie:' || l.target_id
        ELSE 'tv:' || l.target_id || ':*' END
    JOIN lifecycle_acquisitions a ON a.id=o.acquisition_id AND a.status='finished'
    WHERE l.namespace=${namespace} AND l.target_id=${targetId}
    ORDER BY offer_key,o.native_id LIMIT 100`);
}

type Binding = Pick<TorrentRecord,"id"|"client_id"|"native_id"|"location_json"> & { file_id: string };

// Preview and execution must agree on every file, including when the active
// selection has already been retired. A partial answer is not a safe plan.
export function fileOrigins(db: Database, fileIds: string[], itemId?: string) {
  const rows = typedAll(db, sql<(TorrentRecord & { file_id: string }) | { id: null }>`
    WITH requested AS MATERIALIZED (
      SELECT ids.value AS file_id,f.version_id,f.item_id FROM json_each(${JSON.stringify(fileIds)}) ids
      LEFT JOIN lifecycle_version_files f ON f.file_id='managed:' || ids.value
        AND (${itemId ?? null} IS NULL OR f.item_id=${itemId ?? null})
    )
    SELECT DISTINCT ${sql.raw(originColumns)},files.file_id FROM requested files
    LEFT JOIN (
      SELECT * FROM ${sql.raw(videoFiles)} WHERE version_id IN (SELECT version_id FROM requested)
    ) o ON o.version_id=files.version_id AND o.item_id=files.item_id AND o.file_id='managed:' || files.file_id
    ORDER BY o.id,files.file_id LIMIT 401`);
  const known: (TorrentRecord & { file_id: string })[] = [];
  for (const row of rows) {
    if (row.id === null) return [];
    known.push(row);
  }
  return known.length > 400 ? [] : known;
}

export function tvSeedBindings(db: Database, fileIds: string[]): Binding[] {
  const origins = fileOrigins(db,fileIds);
  return origins.map(({ id,client_id,native_id,location_json,file_id }) =>
    ({ id,client_id,native_id,location_json,file_id }));
}
