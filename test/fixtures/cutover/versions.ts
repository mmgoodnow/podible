import type { Database } from "bun:sqlite";
import { bindPublishers } from "../../../src/db/lifecycle/publications";
import { fileManifest } from "@podible/lifecycle/store";

function reject(db: Database, message: string, sql: string) {
  const row = db.query(sql + " LIMIT 1").get();
  if (row) throw new Error(`${message}: ${JSON.stringify(row)}`);
}

function importBooks(db: Database) {
  reject(db, "Asset has no matching book manifestation", `
    SELECT a.id, a.manifestation_id FROM assets a
    LEFT JOIN manifestations m ON m.id=a.manifestation_id AND m.book_id=a.book_id
    WHERE m.id IS NULL`);
  reject(db, "Asset release does not match book or format", `
    SELECT a.id, a.source_release_id FROM assets a
    JOIN manifestations m ON m.id=a.manifestation_id
    LEFT JOIN releases r ON r.id=a.source_release_id AND r.book_id=m.book_id AND r.media_type=m.kind
    WHERE a.source_release_id IS NOT NULL AND r.id IS NULL`);
  reject(db, "Book file source belongs to another item", `
    SELECT a.id FROM assets a JOIN manifestations m ON m.id=a.manifestation_id
    JOIN releases r ON r.id=a.source_release_id WHERE r.book_id<>a.book_id OR r.media_type<>m.kind`);

  db.exec(`
    INSERT INTO lifecycle_versions(id, acquisition_id, created_at)
      SELECT 'book:' || m.id, CASE WHEN COUNT(DISTINCT a.source_release_id)=1
        AND COUNT(a.source_release_id)=COUNT(*) THEN 'book:' || MIN(a.source_release_id) END, m.created_at
      FROM manifestations m LEFT JOIN assets a ON a.manifestation_id=m.id
      GROUP BY m.id;
    INSERT INTO lifecycle_version_items(version_id, item_id)
      SELECT 'book:' || id, kind || ':' || book_id FROM manifestations;
    INSERT INTO lifecycle_version_files(version_id, item_id, file_id, sequence)
      SELECT 'book:' || m.id, m.kind || ':' || m.book_id, 'asset:' || f.id,
        ROW_NUMBER() OVER (PARTITION BY m.id ORDER BY a.sequence_in_manifestation, a.id, f.start, f.id)-1
      FROM asset_files f LEFT JOIN assets a ON a.id=f.asset_id
      LEFT JOIN manifestations m ON m.id=a.manifestation_id;
    INSERT INTO lifecycle_file_sources(version_id,item_id,file_id,acquisition_id)
      SELECT 'book:' || m.id, m.kind || ':' || m.book_id, 'asset:' || f.id, 'book:' || a.source_release_id
      FROM asset_files f JOIN assets a ON f.asset_id=a.id JOIN manifestations m ON m.id=a.manifestation_id
      WHERE a.source_release_id IS NOT NULL;

    -- Library alternatives are not a publication decision. Never promote an
    -- empty import placeholder or a pending/hidden edition.
    INSERT INTO lifecycle_publications(item_id, version_id, status)
      SELECT m.kind || ':' || m.book_id, 'book:' || m.id, 'active'
      FROM manifestations m JOIN (
        SELECT book_id, kind FROM manifestations GROUP BY book_id, kind HAVING COUNT(*)=1
      ) singleton USING(book_id, kind)
      WHERE m.preferred_score>=0 AND EXISTS (
        SELECT 1 FROM lifecycle_version_files f WHERE f.version_id='book:' || m.id
      );
  `);
}

function importMovies(db: Database) {
  // A version can also be selected or staged by another policy on the same movie.
  const coverage = `
    SELECT v.id AS version_id, a.target_id FROM movie_versions v
      LEFT JOIN movie_acquisitions a ON a.id=v.acquisition_id
    UNION SELECT active_version_id, id FROM movie_targets WHERE active_version_id IS NOT NULL
    UNION SELECT version_id, target_id FROM movie_publications`;
  reject(db, "Movie version does not belong to target", `
    SELECT c.* FROM (${coverage}) c
    LEFT JOIN movie_versions v ON v.id=c.version_id
    LEFT JOIN movie_targets t ON t.id=c.target_id
    WHERE v.movie_id IS NULL OR t.movie_id IS NOT v.movie_id`);
  reject(db, "Movie version has no files", `
    SELECT id FROM movie_versions v
    WHERE NOT EXISTS (SELECT 1 FROM movie_version_files f WHERE f.version_id=v.id)`);
  db.exec(`
    INSERT INTO lifecycle_versions(id, acquisition_id, created_at)
      SELECT 'movie:' || id, 'movie:' || acquisition_id, created_at FROM movie_versions;
    INSERT INTO lifecycle_version_items(version_id, item_id)
      SELECT 'movie:' || version_id, 'movie:' || target_id FROM (${coverage});
    INSERT INTO lifecycle_version_files(version_id, item_id, file_id, sequence)
      SELECT i.version_id, i.item_id, 'managed:' || f.file_id, f.sequence
      FROM movie_version_files f LEFT JOIN lifecycle_version_items i ON i.version_id='movie:' || f.version_id;
    INSERT INTO lifecycle_publications(item_id, version_id, status)
      SELECT 'movie:' || id, 'movie:' || active_version_id, 'active'
      FROM movie_targets WHERE active_version_id IS NOT NULL
      UNION ALL SELECT 'movie:' || target_id, 'movie:' || version_id, 'staged' FROM movie_publications;
  `);
}

function importTv(db: Database) {
  reject(db, "TV version missing file or episode coverage", `
    SELECT v.id, f.file_id FROM tv_versions v
    LEFT JOIN tv_version_files f ON f.version_id=v.id AND f.entry_id=v.entry_id
    WHERE NOT EXISTS (
      SELECT 1 FROM tv_version_file_episodes e
      WHERE e.version_id=v.id AND e.file_id=f.file_id AND e.entry_id=v.entry_id
    )`);
  reject(db, "Active TV episode not covered by version", `
    SELECT a.* FROM tv_active_episodes a WHERE NOT EXISTS (
      SELECT 1 FROM tv_versions v JOIN tv_version_file_episodes e ON e.version_id=v.id
      WHERE v.id=a.version_id AND v.target_id=a.target_id AND v.entry_id=a.entry_id
        AND e.episode_id=a.episode_id
    )`);
  db.exec(`
    INSERT INTO lifecycle_versions(id, acquisition_id, created_at)
      SELECT 'tv:' || id, 'tv:' || acquisition_id, created_at FROM tv_versions;
    INSERT INTO lifecycle_version_items(version_id, item_id)
      SELECT DISTINCT 'tv:' || e.version_id, 'tv:' || v.target_id || ':' || e.episode_id
      FROM tv_version_file_episodes e LEFT JOIN tv_versions v ON v.id=e.version_id AND v.entry_id=e.entry_id;
    INSERT INTO lifecycle_version_files(version_id, item_id, file_id, sequence)
      SELECT 'tv:' || e.version_id, 'tv:' || v.target_id || ':' || e.episode_id, 'managed:' || e.file_id, f.sequence
      FROM tv_version_file_episodes e
      JOIN tv_versions v ON v.id=e.version_id
      LEFT JOIN tv_version_files f ON f.version_id=e.version_id AND f.file_id=e.file_id AND f.entry_id=e.entry_id;
    INSERT INTO lifecycle_publications(item_id, version_id, status)
      SELECT 'tv:' || target_id || ':' || episode_id, 'tv:' || version_id, 'active' FROM tv_active_episodes
      UNION ALL
      SELECT i.item_id, i.version_id, 'staged' FROM tv_publications p
      LEFT JOIN tv_versions v ON v.id=p.version_id AND v.target_id=p.target_id
      LEFT JOIN lifecycle_version_items i ON i.version_id='tv:' || v.id;
  `);
}

export function importFiles(db: Database): void {
  db.exec(`
    INSERT INTO lifecycle_files(id, path, size_bytes)
      SELECT 'asset:' || id, path, size FROM asset_files
      UNION ALL SELECT 'managed:' || id, relative_path, size_bytes FROM managed_content_files;
  `);
}

export function importVersions(db: Database): void {
  importFiles(db);
  importBooks(db);
  importMovies(db);
  importTv(db);
  db.exec(`
    INSERT INTO lifecycle_publication_scopes
      SELECT 'movie:' || id,revision FROM movie_targets
      UNION ALL SELECT 'tv:' || id,revision FROM tv_targets;
    INSERT INTO lifecycle_publication_intents(scope,expected_revision,created_at,version_id,item_count)
      SELECT 'movie:' || target_id,expected_revision,created_at,'movie:' || version_id,1 FROM movie_publications
      UNION ALL SELECT 'tv:' || t.target_id,t.expected_revision,t.created_at,'tv:' || t.version_id,
        (SELECT count(*) FROM lifecycle_publications p WHERE p.version_id='tv:' || t.version_id AND p.status='staged')
      FROM tv_publications t;
    UPDATE lifecycle_publications AS p SET scope=f.scope
      FROM lifecycle_publication_intents f WHERE p.status='staged' AND f.version_id=p.version_id
        AND (f.scope=p.item_id OR f.scope GLOB 'tv:*');
  `);
  bindPublishers(db,false);
  db.exec(`INSERT INTO lifecycle_file_sources(version_id,item_id,file_id,acquisition_id)
    SELECT f.version_id,f.item_id,f.file_id,v.acquisition_id FROM lifecycle_version_files f
    JOIN lifecycle_versions v ON f.version_id=v.id
    WHERE v.acquisition_id IS NOT NULL AND v.id NOT LIKE 'book:%'`);
  db.exec(`UPDATE lifecycle_versions AS v SET file_manifest=${fileManifest}`);
}
