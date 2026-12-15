import type { Database } from "bun:sqlite";
import { fileManifest } from "@podible/lifecycle/store";
import { usesLifecycle } from "./lifecycle/installation";
import { assertPublicationLinks, publicationSql } from "./lifecycle/publication-reads";
import { attributedVideoVersions, versionHistory } from "./lifecycle/video-versions";

export function retentionMovieTarget(db: Database, shared: boolean, targetId: number) {
  assertPublicationLinks(db, "movie", targetId);
  // Include policy and movie identity in the audit fingerprint as well as the fence.
  const target = db.query<{ movie_id: number; policy_key: string; policy_json: string; active_version_id: number | null; revision: number }, [number]>(
    `SELECT movie_id,policy_key,policy_json,active_version_id,revision FROM ${publicationSql(shared).movies} WHERE id=?`).get(targetId);
  if (!target) throw new Error("Unknown movie target");
  return target;
}

// Another policy's missing catalog key must not hide its claim on these bytes.
export function moviePublicationConflict(db: Database, shared: boolean, targetId: number, versions: number[]) {
  return !!db.query(shared ? `
    WITH versions(id) AS (SELECT 'movie:' || value FROM json_each(?1))
    SELECT 1 FROM lifecycle_publications WHERE version_id IN versions
      AND (status<>'active' OR item_id<>'movie:' || ?2)
    UNION ALL SELECT 1 FROM lifecycle_publication_intents WHERE version_id IN versions LIMIT 1` : `
    WITH versions(id) AS (SELECT value FROM json_each(?1))
    SELECT 1 FROM movie_targets WHERE active_version_id IN versions AND id<>?2
    UNION ALL SELECT 1 FROM movie_publications WHERE version_id IN versions LIMIT 1`
  ).get(JSON.stringify(versions), targetId);
}

export function retentionFiles(shared: boolean) {
  return shared ? `(SELECT k.id,f.path AS relative_path,f.size_bytes,k.probe_json,k.created_at
    FROM managed_content_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id)` : "managed_content_files";
}

// A movie may have multiple policy targets. Scope by the attempt's target,
// not the catalog movie shared by those policies.
export function movieVersionsForTarget(db: Database, shared: boolean, targetId: number) {
  const versions = db.query<{version_id:number},[number]>(`
    SELECT h.version_id FROM ${versionHistory(shared,"movie")} h
    JOIN ${shared ? "movie_attempt_keys" : "movie_acquisitions"} a ON a.id=h.acquisition_id
    WHERE a.target_id=? ORDER BY h.version_id LIMIT 5001`).all(targetId);
  if (versions.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
  const ids = versions.map(row => row.version_id);
  assertRetentionMembership(db, "movie", ids, shared);
  return ids;
}

// The catalog membership join hides missing keys, and a cascading file
// deletion can remove a part entirely. Check the scoped versions before
// trusting the surviving members as a complete removal set.
export function assertRetentionMembership(db: Database, kind: "movie" | "tv", versionIds: number[], shared = usesLifecycle(db)) {
  if (!versionIds.length || !shared) return;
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
export function sharedVersionFiles(db: Database, shared: boolean, fileIds: string[], scope:
  { movie: number; ownedVersionIds: number[] } | { tv: number; episodes: number[] }) {
  if (!fileIds.length || !shared) return [];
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

// Discover unknown file consumers once per snapshot, including the seed
// projection that translates namespaced inventory IDs into catalog file IDs.
export function retentionRelations(db: Database, converted: boolean) {
  const names = db.query<{ name: string; consumer: number }, []>(`
    SELECT s.name,EXISTS(SELECT 1 FROM pragma_table_info(s.name) WHERE name='file_id') AS consumer
    FROM sqlite_schema s WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY s.name LIMIT 257`).all();
  if (names.length > 256) throw new Error("Retention reference schema exceeds budget");
  for (const kind of ["movie", "tv"] as const) {
    const keys = kind + (converted ? "_version_keys" : "_versions");
    if (!names.some(({ name }) => name === keys)) throw new Error("Retention version keys are missing: " + keys);
  }
  if (!converted && !names.some(({ name }) => name === "asset_files")) throw new Error("Retention book files are missing");
  const internal = new Set(["lifecycle_acquisitions", "lifecycle_seed_files", "lifecycle_version_files", "lifecycle_file_sources"]);
  const consumers = names.filter(row => row.consumer && !(converted && internal.has(row.name))).map(row => row.name);
  if (converted) {
    if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='view' AND name='lifecycle_seed_consumers'").get())
      throw new Error("Retention projection is missing: lifecycle_seed_consumers");
    consumers.push("lifecycle_seed_consumers");
  }
  return consumers.map(name => ({ name, quoted: '"' + name.replaceAll('"','""') + '"' }));
}
