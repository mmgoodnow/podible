import type { Database } from "bun:sqlite";
import type { TorrentRecord } from "../../media/torrent-records-schema";
import { usesLifecycle } from "./installation";

// Only read through a proved origin. The registration's original offer is
// not necessarily the one that supplied this TV version.
const versionOffer = `JOIN lifecycle_version_releases r
  ON r.version_id=o.version_id AND r.acquisition_id=o.acquisition_id AND r.release_id GLOB 'offer:?*'`;

// Denial evidence only. Without a proved origin, any attempt for this
// contribution could have supplied the bytes. Never use these rows to
// authorize replacement, retirement, or control of a registration.
export function fileDefectCandidates(db: Database, fileId: string) {
  if (!usesLifecycle(db)) return null;
  return db.query<{ key: string; infoHash: string; heldHash: string | null }, [string]>(`
    SELECT DISTINCT coalesce(substr(r.release_id,length('offer:')+1),k.offer_key,'') AS key,
      coalesce(t.native_id,'') AS infoHash,h.native_id AS heldHash
    FROM lifecycle_version_files f
    JOIN lifecycle_versions v ON v.id=f.version_id
    LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    LEFT JOIN lifecycle_origin_holds h USING(version_id)
    LEFT JOIN lifecycle_version_transfers o ON o.version_id=f.version_id
      AND o.acquisition_id=coalesce(s.acquisition_id,v.acquisition_id) AND h.version_id IS NULL
    LEFT JOIN lifecycle_version_releases r ON r.version_id=o.version_id
      AND r.acquisition_id=o.acquisition_id AND r.release_id GLOB 'offer:?*'
    LEFT JOIN lifecycle_acquisition_transfers a ON a.acquisition_id=coalesce(s.acquisition_id,v.acquisition_id)
      AND (o.transfer_id IS NULL OR a.transfer_id=o.transfer_id)
    LEFT JOIN lifecycle_transfers t ON t.id=a.transfer_id
    LEFT JOIN torrent_keys k ON k.transfer_id=a.transfer_id
    WHERE f.file_id=?`).all(fileId);
}

// null means an unconverted installation; an empty result is deliberately
// different: no verified download, even if an attempt has one candidate.
export function versionDownloads(db: Database, versionId: string) {
  if (!usesLifecycle(db)) return null;
  return db.query<TorrentRecord,[string]>(`
    SELECT DISTINCT k.id,t.client_id,t.native_id,k.location_json,substr(r.release_id,length('offer:')+1) AS offer_key,
      k.observation_json,k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json
    FROM lifecycle_version_transfers o
    ${versionOffer}
    JOIN torrent_keys k ON k.transfer_id=o.transfer_id
    JOIN lifecycle_transfers t ON t.id=o.transfer_id
    WHERE o.version_id=? AND NOT EXISTS (
      SELECT 1 FROM lifecycle_origin_holds h WHERE h.version_id=o.version_id
    ) AND EXISTS (
      SELECT 1 FROM lifecycle_file_sources s WHERE s.version_id=o.version_id AND s.acquisition_id=o.acquisition_id
    ) AND NOT EXISTS (
      SELECT 1 FROM lifecycle_version_items i LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      LEFT JOIN lifecycle_version_transfers x ON x.version_id=s.version_id AND x.acquisition_id=s.acquisition_id
      WHERE i.version_id=o.version_id AND x.transfer_id IS NULL
    ) ORDER BY k.id`).all(versionId);
}

export function lostFileDownloads(db: Database, namespace: "movie-target" | "tv-target", targetId: number) {
  if (!usesLifecycle(db)) return null;
  return db.query<{ offer_key: string; native_id: string },[string,number]>(`
    SELECT DISTINCT substr(r.release_id,length('offer:')+1) AS offer_key,t.native_id FROM media_content_losses l
    JOIN lifecycle_file_sources s ON s.file_id='managed:' || l.file_id
      AND s.item_id GLOB CASE WHEN l.namespace='movie-target' THEN 'movie:' || l.target_id
        ELSE 'tv:' || l.target_id || ':*' END
    JOIN lifecycle_acquisitions a ON a.id=s.acquisition_id AND a.status='finished'
    JOIN lifecycle_version_transfers o ON o.version_id=s.version_id AND o.acquisition_id=s.acquisition_id
    ${versionOffer}
    JOIN lifecycle_transfers t ON t.id=o.transfer_id
    WHERE l.namespace=? AND l.target_id=?
      AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h WHERE h.version_id=s.version_id)
    ORDER BY offer_key,t.native_id LIMIT 100`).all(namespace,targetId);
}

type Binding = Pick<TorrentRecord,"id"|"client_id"|"native_id"|"location_json"> & { file_id: string };

// Preview and execution must agree on every file, including when the active
// selection has already been retired. A partial answer is not a safe plan.
export function fileOrigins(db: Database, fileIds: string[], itemId?: string) {
  if (!usesLifecycle(db)) return null;
  const rows = db.query<(TorrentRecord & { file_id: string }) | { id: null },[string,string|null]>(`
    SELECT DISTINCT k.id,t.client_id,t.native_id,k.location_json,k.offer_key,k.observation_json,
      k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json,ids.value AS file_id
    FROM json_each(?) ids
    LEFT JOIN lifecycle_version_files f ON f.file_id='managed:' || ids.value
      AND (?2 IS NULL OR f.item_id=?2)
    LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    LEFT JOIN lifecycle_version_transfers o ON o.version_id=s.version_id AND o.acquisition_id=s.acquisition_id
      AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds h WHERE h.version_id=f.version_id)
    LEFT JOIN (torrent_keys k JOIN lifecycle_transfers t ON t.id=k.transfer_id) ON k.transfer_id=o.transfer_id
    ORDER BY k.id,ids.value LIMIT 401`).all(JSON.stringify(fileIds),itemId ?? null);
  const known: (TorrentRecord & { file_id: string })[] = [];
  for (const row of rows) {
    if (row.id === null) return [];
    known.push(row);
  }
  return known.length > 400 ? [] : known;
}

export function tvSeedBindings(db: Database, fileIds: string[]): Binding[] {
  const origins = fileOrigins(db,fileIds);
  if (origins) return origins.map(({ id,client_id,native_id,location_json,file_id }) =>
    ({ id,client_id,native_id,location_json,file_id }));
  return db.query<Binding,[string]>(`SELECT DISTINCT t.id,t.client_id,t.native_id,t.location_json,f.file_id
    FROM media_torrents t JOIN tv_acquisition_downloads d ON d.torrent_id=t.id JOIN tv_versions v ON v.acquisition_id=d.acquisition_id
    JOIN tv_version_files f ON f.version_id=v.id WHERE f.file_id IN (SELECT value FROM json_each(?))
    ORDER BY t.id,f.file_id LIMIT 401`).all(JSON.stringify(fileIds));
}
