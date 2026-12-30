import type { LocationReader } from "./lifecycle/ownership";
import { typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { movieVersionsForTarget, retentionFiles, retentionMovieTarget, retentionRelations, protectedObjects } from "./retention-relations";
import { bookPathClaims } from "./lifecycle/files";
import { retentionClaims } from "./lifecycle/retention-claims";
import { videoMembership } from "./lifecycle/video-members";

type ManagedFile = { id: string; relative_path: string; size_bytes: number; probe_json: string; created_at: string };
type BookReference = { id: number; path: string; identity_path: string | null; source_path: string | null };

// Include unknown file consumers conservatively, but never read unrelated data
// such as sessions or provider credentials to discover their column names.
export function retentionInventory(db: Database, locate: LocationReader, targetId: number, root: string) {
  return db.transaction(() => {
    const tables = new Map<string, { file_id: string }[]>();
    const { movie: members } = videoMembership(db);
    const target = retentionMovieTarget(db, targetId);
    const ownedVersionIds = movieVersionsForTarget(db, targetId);
    const versions = target.active_version_id === null ? ownedVersionIds : [...ownedVersionIds, target.active_version_id];
    const scope = sql`WITH files(id) AS (
      SELECT file_id FROM ${sql.raw(members)} WHERE version_id IN (SELECT value FROM json_each(${JSON.stringify(versions)}))
    )`;
    const files = typedAll(db, sql<ManagedFile>`${scope} SELECT * FROM ${sql.raw(retentionFiles())} WHERE id IN files ORDER BY id LIMIT 5001`);
    if (files.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    for (const { name } of retentionRelations(db)) {
      if (name === "movie_version_files") continue;
      const rows = typedAll(db, sql<{ file_id: string }>`${scope} SELECT * FROM ${sql.id(name)} WHERE file_id IN files LIMIT 5001`);
      if (rows.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
      tables.set(name, rows);
    }
    const bookReferences = typedAll(db, sql<BookReference>`
      WITH paths(path) AS (SELECT value FROM json_each(${JSON.stringify(files.map(file => root + "/" + file.relative_path))}))
      SELECT id,path,identity_path,source_path FROM ${sql.raw(bookPathClaims(db))}
      WHERE path IN paths OR identity_path IN paths OR source_path IN paths
      ORDER BY id LIMIT 5001`);
    if (bookReferences.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    const shared = protectedObjects(db, locate, files.map(file => file.id),
      ownedVersionIds.map(id=>({item:"movie:"+targetId,version:"movie:"+id})));
    if (shared.length) tables.set("lifecycle_version_files", shared);
    const associations = typedAll(db, sql<{file_id:string;version_id:number}>`${scope} SELECT DISTINCT file_id,version_id FROM ${sql.raw(members)}
       WHERE file_id IN files ORDER BY file_id,version_id LIMIT 5001`);
    if (associations.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    return { target, tables, files, ownedVersionIds, associations, bookReferences, claims: retentionClaims(db, { movie: targetId }) };
  })();
}
