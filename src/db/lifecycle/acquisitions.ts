import type { Database } from "bun:sqlite";

export function importAttempts(db: Database): void {
  const archived = db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'").get();
  db.exec(`
    WITH video(id,reason,created_at,finished_at,job_id) AS (
      SELECT 'movie:' || id,reason,created_at,finished_at,job_id FROM movie_acquisitions
      UNION ALL
      SELECT 'tv:' || id,reason,created_at,finished_at,job_id FROM tv_acquisitions
    ), attempts AS (
      SELECT v.id,v.reason,v.created_at,
        coalesce(o.status,${archived ? "h.status" : "NULL"}) AS job_status,
        coalesce(v.finished_at,CASE WHEN o.status IN ('done','failed','cancelled')
          THEN strftime('%Y-%m-%dT%H:%M:%fZ',o.updated_ms/1000.0,'unixepoch') END
          ${archived ? ",h.updated_at" : ""}) AS finished_at
      FROM video v LEFT JOIN job_executions e ON e.job_id=v.job_id
      LEFT JOIN operations o ON o.id=e.run_id
      ${archived ? `LEFT JOIN jobs j ON j.id=v.job_id
        LEFT JOIN terminal_history h ON o.id IS NULL AND h.job_id=j.id AND h.run_id=e.run_id
          AND h.type=j.type AND h.generation=j.execution_generation` : ""}
    )
    INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,finished_at,phase,error,updated_at)
    SELECT id,reason,
      CASE WHEN job_status='cancelled' THEN 'cancelled'
           WHEN finished_at IS NOT NULL THEN 'finished' ELSE 'open' END,
      created_at,finished_at,NULL,NULL,NULL FROM attempts
    UNION ALL
    SELECT 'book:' || id,'snatch',
      CASE WHEN status IN ('imported','failed') THEN 'finished' ELSE 'open' END,
      snatched_at,CASE WHEN status IN ('imported','failed') THEN updated_at END,status,error,updated_at
    FROM releases;

    INSERT INTO lifecycle_acquisition_items(acquisition_id,item_id)
    SELECT 'book:' || id,media_type || ':' || book_id FROM releases
    UNION ALL
    SELECT 'movie:' || id,'movie:' || target_id FROM movie_acquisitions;

  `);
  importEpisodeScope(db);
}

// The caller defers foreign keys until importVersions has installed the files.
export function importAcquisitions(db: Database): void {
  importAttempts(db);
  db.exec(`
    INSERT INTO lifecycle_transfers(id,client_id,native_id)
    SELECT 'torrent:' || id,client_id,native_id FROM media_torrents;

    INSERT INTO lifecycle_acquisition_transfers(acquisition_id,transfer_id)
    SELECT 'book:' || release_id,'torrent:' || torrent_id FROM book_torrent_bindings WHERE release_id IS NOT NULL
    UNION ALL
    SELECT 'movie:' || acquisition_id,'torrent:' || torrent_id FROM movie_acquisition_downloads
    UNION ALL
    SELECT 'tv:' || acquisition_id,'torrent:' || torrent_id FROM (
      SELECT acquisition_id,torrent_id FROM tv_acquisition_downloads
      UNION SELECT acquisition_id,torrent_id FROM tv_acquisition_rejections
    );
  `);
  importReleases(db);
  importTransferFiles(db);
}

function importEpisodeScope(db: Database) {
  // A request can outlive many batches. Never expand a request_id to its entire roster.
  db.exec(`
    WITH progress AS (
      SELECT a.id,coalesce(o.state_json -> '$.attachment',o.state_json) AS state
      FROM tv_acquisitions a JOIN job_executions e ON e.job_id=a.job_id
      JOIN operations o ON o.id=e.run_id AND o.kind='tv_acquire'
    ), batches(id,episodes) AS (
      SELECT id,decision_json -> '$.batchEpisodeIds' FROM tv_acquisitions WHERE json_valid(decision_json)
      UNION ALL
      SELECT id,state -> '$.episodeIds' FROM progress WHERE state ->> '$.acquisitionId'=id
      UNION ALL
      SELECT acquisition_id,episode_ids_json FROM tv_acquisition_rejections WHERE json_valid(episode_ids_json)
    ), scope(id,episode_id) AS (
      SELECT b.id,ep.value FROM batches b CROSS JOIN json_each(b.episodes) ep
      WHERE json_type(b.episodes)='array' AND ep.type='integer'
      UNION
      SELECT v.acquisition_id,f.episode_id FROM tv_versions v
      JOIN tv_version_file_episodes f ON f.version_id=v.id
    )
    INSERT INTO lifecycle_acquisition_items(acquisition_id,item_id)
    SELECT 'tv:' || a.id,'tv:' || a.target_id || ':' || s.episode_id
    FROM scope s JOIN tv_acquisitions a ON a.id=s.id
    JOIN tv_targets t ON t.id=a.target_id
    JOIN tv_entry_episodes ep ON ep.entry_id=t.entry_id AND ep.episode_id=s.episode_id;
  `);
}

function importReleases(db: Database) {
  // Offer keys are media-independent, not tracker GUIDs. Keep offers without
  // acquisitions (e.g. reuse), but never turn an unselected feed list into links.
  const evidence = `
    WITH offers(acquisition_id,key,provider) AS (
      SELECT a.acquisition_id,t.offer_key,NULL
      FROM media_torrents t LEFT JOIN lifecycle_acquisition_transfers a ON a.transfer_id='torrent:' || t.id
      UNION ALL
      SELECT 'tv:' || acquisition_id,offer_key,NULL FROM tv_acquisition_rejections
      UNION ALL
      SELECT 'tv:' || acquisition_id,facts_json ->> '$.source.offerKey',facts_json ->> '$.source.provider'
      FROM tv_versions WHERE json_valid(facts_json)
      UNION ALL
      SELECT 'tv:' || acquisition_id,facts_json ->> '$.selectedOfferKey',facts_json ->> '$.provider'
      FROM tv_versions WHERE json_valid(facts_json)
      UNION ALL
      SELECT 'movie:' || id,decision_json ->> '$.selection.offerKey',
        CASE WHEN decision_json ->> '$.manualOffer.key'=decision_json ->> '$.selection.offerKey'
          THEN decision_json ->> '$.manualOffer.provider' END
      FROM movie_acquisitions WHERE json_valid(decision_json)
      UNION ALL
      SELECT 'movie:' || id,decision_json ->> '$.publication.offerKey',NULL
      FROM movie_acquisitions WHERE json_valid(decision_json)
    ), known AS (
      SELECT acquisition_id,key,CASE WHEN typeof(provider)='text' THEN nullif(provider,'') END AS provider
      FROM offers WHERE typeof(key)='text' AND key<>''
    )`;
  db.exec(`
    ${evidence}
    INSERT INTO lifecycle_releases(id,provider,external_id)
    SELECT 'book:' || id,provider,provider_guid FROM releases
    UNION ALL
    SELECT 'offer:' || key,CASE WHEN count(DISTINCT provider)=1 THEN min(provider) ELSE 'unknown' END,NULL
    FROM known GROUP BY key;

    ${evidence}
    INSERT INTO lifecycle_acquisition_releases(acquisition_id,release_id)
    SELECT 'book:' || id,'book:' || id FROM releases
    UNION ALL
    SELECT DISTINCT acquisition_id,'offer:' || key FROM known WHERE acquisition_id IS NOT NULL;
  `);
}

function importTransferFiles(db: Database) {
  // Attempts include abandoned and shared downloads. Only an exact source
  // binding, a publication receipt, or recorded reuse proves file membership.
  db.exec(`
    WITH movies AS (
      SELECT v.id,v.acquisition_id,p.value_json AS pin,
        CASE WHEN json_valid(a.decision_json) THEN a.decision_json -> '$.publication' END AS receipt
      FROM movie_versions v JOIN movie_acquisitions a ON a.id=v.acquisition_id
      LEFT JOIN app_state p ON p.key='release-health:movie-version-source:' || v.id
    )
    INSERT INTO lifecycle_transfer_files(transfer_id,file_id)
    SELECT 'torrent:' || b.torrent_id,'asset:' || f.id
    FROM book_torrent_bindings b JOIN releases r ON r.id=b.release_id AND r.book_id=b.book_id
    JOIN media_torrents t ON t.id=b.torrent_id AND t.native_id=lower(r.info_hash)
    JOIN assets a ON a.source_release_id=r.id AND a.book_id=r.book_id
    JOIN asset_files f ON f.asset_id=a.id
    UNION
    SELECT 'torrent:' || t.id,'managed:' || f.file_id
    FROM movies v JOIN movie_version_files f ON f.version_id=v.id
    JOIN movie_acquisition_downloads d ON d.acquisition_id=v.acquisition_id
    JOIN media_torrents t ON t.id=d.torrent_id
    WHERE CASE WHEN v.pin IS NOT NULL THEN
      CASE WHEN json_valid(v.pin) THEN v.pin ->> '$.id'=t.id AND v.pin ->> '$.clientId'=t.client_id
        AND v.pin ->> '$.nativeId'=t.native_id AND v.pin ->> '$.offerKey'=t.offer_key END
    ELSE v.receipt ->> '$.versionId'=v.id AND v.receipt ->> '$.acquisitionId'=v.acquisition_id
      AND v.receipt ->> '$.downloadId'=t.id END
    UNION
    SELECT 'torrent:' || t.id,'managed:' || f.file_id
    FROM tv_versions v JOIN tv_version_files f ON f.version_id=v.id
    JOIN tv_acquisition_downloads d ON d.acquisition_id=v.acquisition_id
    JOIN media_torrents t ON t.id=d.torrent_id
    WHERE json_valid(v.facts_json) AND v.facts_json ->> '$.source.ref.clientId'=t.client_id
      AND v.facts_json ->> '$.source.ref.nativeId'=t.native_id
      AND coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key)=t.offer_key
      AND coalesce(v.facts_json ->> '$.source.manifest.infoHash',t.native_id)=t.native_id
    UNION
    SELECT 'torrent:' || t.id,'managed:' || f.id FROM cross_seed_file_history h
    JOIN media_torrents t ON t.id=h.torrent_id JOIN managed_content_files f ON f.id=h.source_id
    UNION
    SELECT 'torrent:' || t.id,'asset:' || f.id FROM cross_seed_file_history h
    JOIN media_torrents t ON t.id=h.torrent_id JOIN asset_files f ON 'book-file:' || f.id=h.source_id;
  `);
}
