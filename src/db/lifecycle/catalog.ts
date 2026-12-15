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

    INSERT INTO lifecycle_items(id, work_id, format, policy_key, evicted)
      SELECT 'audio:' || id, 'book:' || id, 'audio', 'default', 0 FROM books
      UNION ALL
      SELECT 'ebook:' || id, 'book:' || id, 'ebook', 'default', 0 FROM books
      UNION ALL
      SELECT 'movie:' || t.id, 'movie:' || t.movie_id, 'movie', t.policy_key,
        p.desired_presence IS 'evicted'
      FROM movie_targets t
      LEFT JOIN retention_resources p ON p.namespace='movie-target' AND p.resource_id=CAST(t.id AS TEXT)
      UNION ALL
      SELECT 'tv:' || t.id || ':' || e.episode_id, 'tv:' || t.entry_id, 'tv', t.policy_key,
        p.desired_presence IS 'evicted' OR a.episode_id IS NOT NULL
      FROM tv_targets t
      JOIN tv_entry_episodes e ON e.entry_id=t.entry_id
      LEFT JOIN retention_resources p ON p.namespace='tv-target' AND p.resource_id=CAST(t.id AS TEXT)
      LEFT JOIN tv_episode_absences a ON a.target_id=t.id AND a.episode_id=e.episode_id;

    -- BookCatalog.claims applies work-level intent to both formats. An empty
    -- request set retains library intent, not a guess based on added_by_user_id.
    INSERT INTO lifecycle_requests(id, source, user_id, created_at, withdrawn_at)
      SELECT COALESCE('book:' || r.id, 'library:' || b.id),
        COALESCE(r.source, 'library'), r.user_id, COALESCE(r.created_at, b.added_at), NULL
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
