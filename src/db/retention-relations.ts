import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./lifecycle/installation";

// A shared origin proves where the bytes came from, not who may delete them.
// Check every membership, including versions invisible to the catalog views.
export function sharedVersionFiles(db: Database, fileIds: string[], scope:
  { movie: number } | { tv: number; episodes: number[] }) {
  if (!fileIds.length || !usesLifecycle(db)) return [];
  const movie = "movie" in scope;
  const owner = movie
    ? `SELECT 1 FROM movie_version_keys k JOIN lifecycle_versions v ON v.id=k.version_id
       JOIN movie_attempt_keys a ON 'movie:' || a.id=+v.acquisition_id
       WHERE k.version_id=f.version_id AND a.target_id=?2 AND f.item_id='movie:' || a.target_id`
    : `SELECT 1 FROM lifecycle_tv_items i JOIN tv_version_keys v ON v.target_id=i.target_id AND v.entry_id=i.entry_id
       WHERE v.version_id=f.version_id AND i.item_id=f.item_id AND i.target_id=?2
         AND i.episode_id IN (SELECT value FROM json_each(?3))`;
  return db.query<{file_id: string}, [string,number,...string[]]>(`
    SELECT ids.value AS file_id FROM json_each(?1) ids WHERE EXISTS (
      SELECT 1 FROM lifecycle_version_files f WHERE f.file_id='managed:' || ids.value
      AND NOT EXISTS (${owner})
    )`).all(JSON.stringify(fileIds), movie ? scope.movie : scope.tv,
      ...(movie ? [] : [JSON.stringify(scope.episodes)]));
}

/** Preview and commit must see the same consumers. Keep unknown tables in
 * the audit. The converted projections expose catalog file IDs and job IDs,
 * not the namespaced IDs in the backing tables. */
export function retentionRelations(db: Database) {
  const converted = usesLifecycle(db);
  const names = db.query<{ name: string }, []>(`SELECT name FROM sqlite_schema
    WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY name LIMIT 257`).all();
  if (names.length > 256) throw new Error("Retention reference schema exceeds budget");
  if (!converted) return names;
  const projections = ["managed_content_files",
    "asset_files", "lifecycle_seed_consumers", "movie_targets", "movie_versions", "movie_version_files",
    "tv_targets", "tv_versions", "tv_version_files", "tv_version_file_episodes", "tv_active_episodes"];
  for (const name of projections) {
    if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='view' AND name=?").get(name))
      throw new Error("Retention projection is missing: " + name);
  }
  const internal = new Set(["lifecycle_acquisitions", "lifecycle_seed_files", "lifecycle_version_files", "lifecycle_file_sources"]);
  return names.filter(({ name }) => !internal.has(name))
    .concat(projections.map(name => ({ name })));
}
