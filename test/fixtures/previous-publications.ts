import type { Database } from "bun:sqlite";

// Through revision 10 a staged selection did not name its batch and the
// intent did not identify its version. Keep the historical read paths too.
export function previousPublications(db: Database) {
  db.exec(`
    DROP INDEX lifecycle_staged_scope;
    ALTER TABLE lifecycle_publications DROP COLUMN publisher_id;
    ALTER TABLE lifecycle_publications DROP COLUMN scope;
    ALTER TABLE lifecycle_publication_intents DROP COLUMN publisher_id;
    ALTER TABLE lifecycle_publication_intents DROP COLUMN version_id;
    ALTER TABLE lifecycle_publication_intents DROP COLUMN item_count;
    CREATE VIEW movie_publications AS
      SELECT k.id AS target_id,v.id AS version_id,f.expected_revision,f.created_at
      FROM movie_target_keys k JOIN lifecycle_publications p ON p.item_id='movie:' || k.id AND p.status='staged'
      JOIN movie_version_keys v ON v.version_id=p.version_id
      JOIN lifecycle_publication_intents f ON f.scope=p.item_id;
    CREATE VIEW tv_publications AS
      SELECT v.target_id,v.id AS version_id,f.expected_revision,f.created_at FROM tv_version_keys v
      JOIN lifecycle_publication_intents f ON f.scope='tv:' || v.target_id
      WHERE EXISTS(SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.version_id AND p.status='staged');
  `);
}
