import type { Database } from "bun:sqlite";
import { fileManifest } from "@podible/lifecycle/store";
import { usesLifecycle } from "./lifecycle/installation";
import { videoHistory } from "./lifecycle/video-attempts";
import { attributedVideoVersions, videoVersionHistory, videoVersionKeys } from "./lifecycle/video-versions";

// A movie may have multiple policy targets. Scope by the attempt's target,
// not the catalog movie shared by those policies.
export function movieVersionsForTarget(db: Database, targetId: number) {
  const versions = db.query<{version_id:number},[number]>(`
    SELECT h.version_id FROM ${videoVersionHistory(db,"movie")} h
    JOIN ${videoHistory(db,"movie").keys} a ON a.id=h.acquisition_id
    WHERE a.target_id=? ORDER BY h.version_id LIMIT 5001`).all(targetId);
  if (versions.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
  const ids = versions.map(row => row.version_id);
  assertRetentionMembership(db, "movie", ids);
  return ids;
}

// The catalog membership join hides missing keys, and a cascading file
// deletion can remove a part entirely. Check the scoped versions before
// trusting the surviving members as a complete removal set.
export function assertRetentionMembership(db: Database, kind: "movie" | "tv", versionIds: number[]) {
  if (!versionIds.length || !usesLifecycle(db)) return;
  if (db.query(`
    SELECT 1 FROM json_each(?) ids
    LEFT JOIN lifecycle_versions v ON v.id=? || ':' || ids.value
    WHERE v.file_manifest IS NULL OR v.file_manifest<>${fileManifest} OR NOT EXISTS (
      SELECT 1 FROM ${attributedVideoVersions(db,kind)} h WHERE h.version_id=ids.value
    ) LIMIT 1`).get(JSON.stringify(versionIds), kind))
    throw new Error("Retention version membership is incomplete");
}

// A shared origin proves where the bytes came from, not who may delete them.
// Check every membership, including versions invisible to the catalog.
export function sharedVersionFiles(db: Database, fileIds: string[], scope:
  { movie: number; ownedVersionIds: number[] } | { tv: number; episodes: number[] }) {
  if (!fileIds.length || !usesLifecycle(db)) return [];
  const movie = "movie" in scope;
  const owner = movie
    ? `SELECT 1 WHERE f.item_id='movie:' || ?2
         AND f.version_id IN (SELECT 'movie:' || value FROM json_each(?3))`
    : `SELECT 1 FROM lifecycle_tv_items i JOIN tv_version_keys v ON v.target_id=i.target_id AND v.entry_id=i.entry_id
       WHERE v.version_id=f.version_id AND i.item_id=f.item_id AND i.target_id=?2
         AND i.episode_id IN (SELECT value FROM json_each(?3))`;
  return db.query<{file_id: string}, [string,number,string]>(`
    SELECT ids.value AS file_id FROM json_each(?1) ids WHERE EXISTS (
      SELECT 1 FROM lifecycle_version_files f WHERE f.file_id='managed:' || ids.value
      AND NOT EXISTS (${owner})
    )`).all(JSON.stringify(fileIds), movie ? scope.movie : scope.tv,
      JSON.stringify(movie ? scope.ownedVersionIds : scope.episodes));
}

/** Preview and commit must see the same consumers. Keep unknown tables in
 * the audit. The converted projections expose catalog file IDs and job IDs,
 * not the namespaced IDs in the backing tables. */
export function retentionRelations(db: Database) {
  const converted = usesLifecycle(db);
  const names = db.query<{ name: string }, []>(`SELECT name FROM sqlite_schema
    WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY name LIMIT 257`).all();
  if (names.length > 256) throw new Error("Retention reference schema exceeds budget");
  for (const kind of ["movie", "tv"] as const) {
    const keys = videoVersionKeys(db,kind);
    if (!names.some(({ name }) => name === keys)) throw new Error("Retention version keys are missing: " + keys);
  }
  if (!converted) {
    if (!names.some(({ name }) => name === "asset_files")) throw new Error("Retention book files are missing");
    return names;
  }
  const projections = ["lifecycle_seed_consumers", "movie_targets",
    "tv_targets", "tv_active_episodes"];
  for (const name of projections) {
    if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='view' AND name=?").get(name))
      throw new Error("Retention projection is missing: " + name);
  }
  const internal = new Set(["lifecycle_acquisitions", "lifecycle_seed_files", "lifecycle_version_files", "lifecycle_file_sources"]);
  return names.filter(({ name }) => !internal.has(name))
    .concat(projections.map(name => ({ name })));
}
