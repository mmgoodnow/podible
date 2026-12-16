import type { Database } from "bun:sqlite";

/** Import into empty lifecycle tables on the caller's offline copy and transaction. */
export function importCatalog(db: Database): void {
  db.exec(`
    INSERT INTO lifecycle_works(id, family)
      SELECT 'book:' || id, 'books' FROM books
      UNION ALL
      SELECT 'movie:' || id, 'movies' FROM movies
      UNION ALL
      SELECT 'tv:' || id, 'tv' FROM tv_entries;

    INSERT INTO lifecycle_items(id, work_id, format, policy_key)
      SELECT 'audio:' || id, 'book:' || id, 'audio', 'default' FROM books
      UNION ALL
      SELECT 'ebook:' || id, 'book:' || id, 'ebook', 'default' FROM books
      UNION ALL
      SELECT 'movie:' || id, 'movie:' || movie_id, 'movie', policy_key FROM movie_targets
      UNION ALL
      SELECT 'tv:' || t.id || ':' || e.episode_id, 'tv:' || t.entry_id, 'tv', t.policy_key
      FROM tv_targets t JOIN tv_entry_episodes e ON e.entry_id=t.entry_id;

    -- BookCatalog.claims applies work-level intent to both formats. An empty
    -- request set retains library intent, not a guess based on added_by_user_id.
    INSERT INTO lifecycle_requests(id, source, user_id, created_at, withdrawn_at)
      SELECT COALESCE('book:' || r.id, 'library:' || b.id),
        COALESCE(r.source, 'library'), r.user_id, COALESCE(r.created_at, b.added_at), r.withdrawn_at
      FROM books b
      LEFT JOIN book_requests r ON r.book_id=b.id;

    -- Multiple Seerr origins can identify one movie request. Eviction suspends
    -- demand without withdrawing the request or changing its episode membership.
    INSERT INTO lifecycle_requests(id, source, user_id, created_at, withdrawn_at)
      SELECT 'movie:' || r.id,
        CASE WHEN r.id IN (SELECT request_id FROM movie_request_origins) THEN 'seerr' ELSE 'direct' END,
        r.user_id, r.created_at, r.withdrawn_at
      FROM movie_requests r
      UNION ALL
      SELECT 'tv:' || r.id,
        CASE WHEN r.id IN (SELECT request_id FROM tv_request_origins) THEN 'seerr' ELSE 'direct' END,
        r.user_id, r.created_at, r.withdrawn_at
      FROM tv_requests r;

    INSERT INTO lifecycle_request_items(id, item_id)
      SELECT COALESCE('book:' || r.id, 'library:' || b.id), i.id
      FROM books b JOIN lifecycle_items i ON i.work_id='book:' || b.id
      LEFT JOIN book_requests r ON r.book_id=b.id
      UNION ALL SELECT 'movie:' || id,'movie:' || target_id FROM movie_requests
      UNION ALL SELECT 'tv:' || r.id, 'tv:' || r.target_id || ':' || e.episode_id FROM tv_requests r
      JOIN tv_request_episodes e ON e.request_id=r.id;
  `);
}

// The standalone export has no catalog or season tables after extraction.
// Translate the final intent into item keys there, never on an application DB.
export function exportSuspensions(db: Database) {
  db.exec(`
    INSERT INTO retention_resources(namespace,resource_id,desired_presence,actual_presence,revision,updated_at)
    SELECT 'item',i.id,'evicted','unknown',1,max(s.at)
    FROM lifecycle_items i JOIN (
      SELECT 'movie:' || resource_id AS id,updated_at AS at FROM retention_resources
        WHERE namespace='movie-target' AND desired_presence='evicted'
      UNION ALL
      SELECT 'tv:' || t.id || ':' || e.episode_id,r.updated_at
        FROM tv_targets t JOIN tv_entry_episodes e ON e.entry_id=t.entry_id
        JOIN retention_resources r ON r.namespace='tv-target' AND r.resource_id=CAST(t.id AS TEXT)
        WHERE r.desired_presence='evicted'
      UNION ALL
      SELECT 'tv:' || a.target_id || ':' || a.episode_id,v.created_at
        FROM tv_episode_absences a JOIN tv_retention_evictions v ON v.id=a.eviction_id
    ) s ON s.id=i.id GROUP BY i.id;
  `);
}

/** Called inside the offline conversion, after attempts and their items exist. */
export function migrateBookAttempts(db: Database) {
  if (!db.inTransaction) throw new Error("Book attempt migration requires a transaction");
  if (db.query(`SELECT 1 FROM releases o WHERE NOT EXISTS (
    SELECT 1 FROM lifecycle_acquisition_releases x JOIN lifecycle_releases r ON r.id=x.release_id
    WHERE x.acquisition_id='book:' || o.id AND x.release_id=x.acquisition_id
      AND r.provider=o.provider AND r.external_id IS o.provider_guid
  ) LIMIT 1`).get()) throw new Error("Book release identity mismatch");
  // Rename in place so jobs, assets and torrent bindings keep referencing the numeric key.
  db.exec(`
    DROP INDEX IF EXISTS idx_releases_book_status;
    DROP INDEX IF EXISTS idx_releases_provider_guid;
    DROP INDEX IF EXISTS ux_releases_provider_guid;
    ALTER TABLE releases RENAME TO book_offers;
    ALTER TABLE book_offers DROP COLUMN provider;
    ALTER TABLE book_offers DROP COLUMN provider_guid;
    ALTER TABLE book_offers DROP COLUMN snatched_at;
    ALTER TABLE book_offers DROP COLUMN status;
    ALTER TABLE book_offers DROP COLUMN error;
    ALTER TABLE book_offers DROP COLUMN updated_at;
    -- A provider may reuse a GUID for a corrected release (migration 44).
    CREATE INDEX idx_releases_provider_guid ON lifecycle_releases(provider,external_id);
    CREATE UNIQUE INDEX book_release_owner ON lifecycle_acquisition_releases(release_id)
      WHERE release_id GLOB 'book:*';
  `);
}

/** After importVersions and before creating the publication views. */
export function migrateVideoVersions(db: Database) {
  if (!db.inTransaction) throw new Error("Video version migration requires a transaction");
  db.exec(`
    DROP TABLE tv_version_file_episodes;
    DROP TABLE tv_version_files;
    DROP TABLE movie_version_files;
    CREATE UNIQUE INDEX lifecycle_video_version_attempt ON lifecycle_versions(acquisition_id)
      WHERE acquisition_id GLOB 'movie:*' OR acquisition_id GLOB 'tv:*';
  `);

  // Rename first to retarget inbound FKs. Rebuild to remove the inline
  // acquisition constraints, keeping even previously deleted IDs reserved.
  for (const kind of ["movie", "tv"]) {
    const movie = kind === "movie";
    const keys = kind + "_version_keys";
    const columns = movie ? "movie_id" : "target_id,entry_id";
    db.exec(`
      ALTER TABLE ${kind}_versions RENAME TO ${keys};
      CREATE TABLE new_${keys}(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ${movie ? "movie_id INTEGER NOT NULL REFERENCES movies(id)" : "target_id INTEGER NOT NULL, entry_id INTEGER NOT NULL"},
        facts_json TEXT NOT NULL,
        version_id TEXT AS ('${kind}:' || id) UNIQUE
          REFERENCES lifecycle_versions(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
        ${movie ? "" : `, UNIQUE(id,entry_id), UNIQUE(id,target_id),
          FOREIGN KEY(target_id,entry_id) REFERENCES tv_target_keys(id,entry_id)`}
      );
      INSERT INTO new_${keys}(id,${columns},facts_json) SELECT id,${columns},facts_json FROM ${keys};
      UPDATE sqlite_sequence SET seq=(SELECT seq FROM sqlite_sequence WHERE name='${keys}')
        WHERE name='new_${keys}' AND EXISTS(SELECT 1 FROM sqlite_sequence WHERE name='${keys}');
      DROP TABLE ${keys};
      ALTER TABLE new_${keys} RENAME TO ${keys};
    `);
  }
}
