import { typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { fileManifest } from "@podible/lifecycle/store";
import { assertPublicationLinks, publicationSql } from "./lifecycle/publication-reads";
import { attributedVideoVersions, versionHistory } from "./lifecycle/video-versions";

export interface RequestRestoration {
  restoreRequestedItems(ids: readonly string[]): void;
}

export function retentionMovieTarget(db: Database, targetId: number) {
  assertPublicationLinks(db, "movie", targetId);
  // Include policy and movie identity in the audit fingerprint as well as the fence.
  const target = typedGet(db, sql<{ movie_id: number; policy_key: string; policy_json: string; active_version_id: number | null; revision: number }>`SELECT movie_id,policy_key,policy_json,active_version_id,revision FROM ${sql.raw(publicationSql().movies)} WHERE id=${targetId}`);
  if (!target) throw new Error("Unknown movie target");
  return target;
}

// Another policy's missing catalog key must not hide its claim on these bytes.
export function moviePublicationConflict(db: Database, targetId: number, versions: number[]) {
  return !!typedGet(db, sql`
    WITH versions(id) AS (SELECT 'movie:' || value FROM json_each(${JSON.stringify(versions)}))
    SELECT 1 FROM lifecycle_publications WHERE version_id IN versions
      AND (status<>'active' OR item_id<>'movie:' || ${targetId})
    UNION ALL SELECT 1 FROM lifecycle_publication_intents WHERE version_id IN versions LIMIT 1`);
}

export function retentionFiles() {
  return `(SELECT k.id,f.path AS relative_path,f.size_bytes,k.probe_json,k.created_at
    FROM managed_content_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id)`;
}

// A movie may have multiple policy targets. Scope by the attempt's target,
// not the catalog movie shared by those policies.
export function movieVersionsForTarget(db: Database, targetId: number) {
  const versions = typedAll(db, sql<{version_id:number}>`
    SELECT h.version_id FROM ${sql.raw(versionHistory("movie"))} h
    JOIN movie_attempt_keys a ON a.id=h.acquisition_id
    WHERE a.target_id=${targetId} ORDER BY h.version_id LIMIT 5001`);
  if (versions.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
  const ids = versions.map(row => row.version_id);
  assertRetentionMembership(db, "movie", ids);
  return ids;
}

// The catalog membership join hides missing keys, and a cascading file
// deletion can remove a part entirely. Check the scoped versions before
// trusting the surviving members as a complete removal set.
export function assertRetentionMembership(db: Database, kind: "movie" | "tv", versionIds: number[]) {
  if (!versionIds.length) return;
  if (typedGet(db, sql`
    SELECT 1 FROM json_each(${JSON.stringify(versionIds)}) ids
    LEFT JOIN lifecycle_versions v ON v.id=${kind} || ':' || ids.value
    WHERE v.file_manifest IS NULL OR v.file_manifest<>${sql.raw(fileManifest)} OR NOT EXISTS (
      SELECT 1 FROM ${sql.raw(attributedVideoVersions(db,kind))} h WHERE h.version_id=ids.value
    ) LIMIT 1`))
    throw new Error("Retention version membership is incomplete");
}

// A shared origin proves where the bytes came from, not who may delete them.
// Check every membership, including versions invisible to the catalog.
export function sharedVersionFiles(db: Database, fileIds: string[], scope:
  { movie: number; ownedVersionIds: number[] } | { tv: number; episodes: number[] }) {
  if (!fileIds.length) return [];
  const movie = "movie" in scope;
  const owner = movie
    ? sql`SELECT 1 WHERE f.item_id='movie:' || ${scope.movie}
         AND f.version_id IN (SELECT 'movie:' || value FROM json_each(${JSON.stringify(scope.ownedVersionIds)}))`
    : sql`SELECT 1 FROM lifecycle_tv_items i JOIN tv_version_keys v ON v.target_id=i.target_id AND v.entry_id=i.entry_id
       WHERE v.version_id=f.version_id AND i.item_id=f.item_id AND i.target_id=${scope.tv}
         AND i.episode_id IN (SELECT value FROM json_each(${JSON.stringify(scope.episodes)}))`;
  return typedAll(db, sql<{file_id: string}>`
    SELECT ids.value AS file_id FROM json_each(${JSON.stringify(fileIds)}) ids WHERE EXISTS (
      SELECT 1 FROM lifecycle_version_files f WHERE f.file_id='managed:' || ids.value
      AND NOT EXISTS (${owner})
    )`);
}

// Discover unknown file consumers once per snapshot, including the seed
// projection that translates namespaced inventory IDs into catalog file IDs.
export function retentionRelations(db: Database) {
  const names = typedAll(db, sql<{ name: string; consumer: number }>`
    SELECT s.name,EXISTS(SELECT 1 FROM pragma_table_info(s.name) WHERE name='file_id') AS consumer
    FROM sqlite_schema s WHERE type='table' AND name NOT GLOB 'sqlite_*' ORDER BY s.name LIMIT 257`);
  if (names.length > 256) throw new Error("Retention reference schema exceeds budget");
  for (const kind of ["movie", "tv"] as const) {
    const keys = kind + ("_version_keys");
    if (!names.some(({ name }) => name === keys)) throw new Error("Retention version keys are missing: " + keys);
  }

  const internal = new Set(["lifecycle_acquisitions", "lifecycle_seed_files", "lifecycle_version_files", "lifecycle_file_sources"]);
  const consumers = names.filter(row => row.consumer && !(internal.has(row.name))).map(row => row.name);
  if (!typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='view' AND name='lifecycle_seed_consumers'`))
    throw new Error("Retention projection is missing: lifecycle_seed_consumers");
  consumers.push("lifecycle_seed_consumers");
  return consumers.map(name => ({ name }));
}
