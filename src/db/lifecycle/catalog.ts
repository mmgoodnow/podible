import type { Database } from "bun:sqlite";
import { directSuspensions } from "@podible/lifecycle/schema";

// Project the current intent, not the state at conversion time. Neither
// withdrawing demand nor observing a missing file constitutes an eviction.
export function installCatalogSuspensions(db: Database) {
  db.exec(`
    CREATE INDEX lifecycle_movie_suspensions ON retention_resources('movie:' || resource_id)
      WHERE namespace='movie-target' AND desired_presence='evicted';
    DROP VIEW IF EXISTS lifecycle_suspensions;
    CREATE VIEW lifecycle_suspensions AS
      ${directSuspensions}
      UNION ALL
      SELECT 'movie:' || resource_id FROM retention_resources
      WHERE namespace='movie-target' AND desired_presence='evicted'
      UNION ALL
      SELECT i.item_id FROM lifecycle_tv_items i JOIN retention_resources r
        ON r.namespace='tv-target' AND r.resource_id=CAST(i.target_id AS TEXT)
      WHERE r.desired_presence='evicted'
      UNION ALL
      SELECT i.item_id FROM lifecycle_tv_items i JOIN tv_episode_absences a
        ON a.target_id=i.target_id AND a.episode_id=i.episode_id;
  `);
}

/** Import into empty lifecycle tables on the caller's offline copy and transaction. */
export function importCatalog(db: Database): void {
  // An offline snapshot can predate migration 74. A missing old request
  // cannot be distinguished from library intake; do not guess a withdrawal.
  if (!db.query("SELECT 1 FROM pragma_table_info('book_requests') WHERE name='withdrawn_at'").get())
    db.exec("ALTER TABLE book_requests ADD COLUMN withdrawn_at TEXT");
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
