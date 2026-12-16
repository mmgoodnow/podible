import type { Database } from "bun:sqlite";
import { versionsWithOrigins } from "@podible/lifecycle/store";
import type { TorrentRecord } from "../../media/torrent-records-schema";

// Only read through a proved origin. The registration's original offer is
// not necessarily the one that supplied this version.
export const videoOrigins = `(
  SELECT o.version_id,o.acquisition_id,k.id,t.client_id,t.native_id,k.location_json,
    substr(r.release_id,length('offer:')+1) AS offer_key,k.observation_json,
    k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json
  FROM lifecycle_version_transfers o
  JOIN (${versionsWithOrigins}) proof ON proof.version_id=o.version_id
  JOIN lifecycle_version_releases r ON r.version_id=o.version_id AND r.acquisition_id=o.acquisition_id
  JOIN torrent_keys k ON k.transfer_id=o.transfer_id
  JOIN lifecycle_transfers t ON t.id=o.transfer_id
  WHERE r.release_id GLOB 'offer:?*'
)`;

export const originColumns = `o.id,o.client_id,o.native_id,o.location_json,o.offer_key,o.observation_json,
  o.backend,o.root_path,o.root_token,o.ownership_tag,o.stewardship_binding_json`;

// Denial evidence only. Without a proved origin, any attempt for this
// contribution could have supplied the bytes. Never use these rows to
// authorize replacement, retirement, or control of a registration.
export function defectCandidates(db: Database, scope: { fileId: string } | { versionId: string }) {
  return db.query<{ key: string; infoHash: string; heldHash: string | null }, [string]>(`
    SELECT DISTINCT coalesce(substr(r.release_id,length('offer:')+1),k.offer_key,'') AS key,
      coalesce(t.native_id,'') AS infoHash,h.native_id AS heldHash
    FROM lifecycle_versions v
    LEFT JOIN lifecycle_version_files f ON f.version_id=v.id
    LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    LEFT JOIN lifecycle_origin_holds h ON h.version_id=v.id
    LEFT JOIN lifecycle_version_transfers o ON o.version_id=v.id
      AND o.acquisition_id=coalesce(s.acquisition_id,v.acquisition_id) AND h.version_id IS NULL
    LEFT JOIN lifecycle_version_releases r ON r.version_id=o.version_id
      AND r.acquisition_id=o.acquisition_id AND r.release_id GLOB 'offer:?*'
    LEFT JOIN lifecycle_acquisition_transfers a ON a.acquisition_id=coalesce(s.acquisition_id,v.acquisition_id)
      AND (o.transfer_id IS NULL OR a.transfer_id=o.transfer_id)
    LEFT JOIN lifecycle_transfers t ON t.id=a.transfer_id
    LEFT JOIN torrent_keys k ON k.transfer_id=a.transfer_id
    WHERE ${"fileId" in scope ? "f.file_id" : "v.id"}=?`).all("fileId" in scope ? scope.fileId : scope.versionId);
}

// An empty result means no verified download, even for a single candidate.
export function versionDownloads(db: Database, versionId: string) {
  return db.query<TorrentRecord,[string]>(`
    SELECT DISTINCT ${originColumns} FROM ${videoOrigins} o WHERE o.version_id=? ORDER BY o.id`).all(versionId);
}

export function lostFileDownloads(db: Database, namespace: "movie-target" | "tv-target", targetId: number) {
  return db.query<{ offer_key: string; native_id: string },[string,number]>(`
    SELECT DISTINCT o.offer_key,o.native_id FROM media_content_losses l
    JOIN lifecycle_file_sources s ON s.file_id='managed:' || l.file_id
      AND s.item_id GLOB CASE WHEN l.namespace='movie-target' THEN 'movie:' || l.target_id
        ELSE 'tv:' || l.target_id || ':*' END
    JOIN lifecycle_acquisitions a ON a.id=s.acquisition_id AND a.status='finished'
    JOIN ${videoOrigins} o ON o.version_id=s.version_id AND o.acquisition_id=s.acquisition_id
    WHERE l.namespace=? AND l.target_id=?
    ORDER BY offer_key,o.native_id LIMIT 100`).all(namespace,targetId);
}

type Binding = Pick<TorrentRecord,"id"|"client_id"|"native_id"|"location_json"> & { file_id: string };

// Preview and execution must agree on every file, including when the active
// selection has already been retired. A partial answer is not a safe plan.
export function fileOrigins(db: Database, fileIds: string[], itemId?: string) {
  const rows = db.query<(TorrentRecord & { file_id: string }) | { id: null },[string,string|null]>(`
    WITH requested AS MATERIALIZED (
      SELECT ids.value AS file_id,f.version_id,s.acquisition_id FROM json_each(?) ids
      LEFT JOIN lifecycle_version_files f ON f.file_id='managed:' || ids.value
        AND (?2 IS NULL OR f.item_id=?2)
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    )
    SELECT DISTINCT ${originColumns},files.file_id FROM requested files
    LEFT JOIN (
      SELECT * FROM ${videoOrigins} WHERE version_id IN (SELECT version_id FROM requested)
    ) o USING(version_id,acquisition_id)
    ORDER BY o.id,files.file_id LIMIT 401`).all(JSON.stringify(fileIds),itemId ?? null);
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
