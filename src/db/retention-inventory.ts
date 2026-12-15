import type { Database } from "bun:sqlite";
import { moviePublicationConflict, movieVersionsForTarget, retentionFiles, retentionMovieTarget, retentionRelations, sharedVersionFiles } from "./retention-relations";
import { bookPathClaims } from "./lifecycle/files";
import { retentionClaims } from "./lifecycle/retention-claims";
import { videoMembership } from "./lifecycle/video-members";

type ManagedFile = { id: string; relative_path: string; size_bytes: number; probe_json: string; created_at: string };
type BookReference = { id: number; path: string; identity_path: string | null; source_path: string | null };

// Include unknown file consumers conservatively, but never read unrelated data
// such as sessions or provider credentials to discover their column names.
export function retentionInventory(db: Database, targetId: number, root: string) {
  return db.transaction(() => {
    const tables = new Map<string, { file_id: string }[]>();
    const { shared: converted, movie: members } = videoMembership(db);
    const target = retentionMovieTarget(db, converted, targetId);
    const ownedVersionIds = movieVersionsForTarget(db, converted, targetId);
    const versions = target.active_version_id === null ? ownedVersionIds : [...ownedVersionIds, target.active_version_id];
    const publicationConflict = moviePublicationConflict(db, converted, targetId, versions);
    const params = { $versions: JSON.stringify(versions) };
    const scope = `WITH files(id) AS (
      SELECT file_id FROM ${members} WHERE version_id IN (SELECT value FROM json_each($versions))
    )`;
    const files = db.query<ManagedFile, [typeof params]>(
      `${scope} SELECT * FROM ${retentionFiles(converted)} WHERE id IN files ORDER BY id LIMIT 5001`
    ).all(params);
    if (files.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    for (const { name, quoted } of retentionRelations(db, converted)) {
      if (name === "movie_version_files") continue;
      const rows = db.query<{ file_id: string }, [typeof params]>(
        `${scope} SELECT * FROM ${quoted} WHERE file_id IN files LIMIT 5001`
      ).all(params);
      if (rows.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
      tables.set(name, rows);
    }
    const bookReferences = db.query<BookReference, [string]>(`
      WITH paths(path) AS (SELECT value FROM json_each(?))
      SELECT id,path,identity_path,source_path FROM ${bookPathClaims(db)}
      WHERE path IN paths OR identity_path IN paths OR source_path IN paths
      ORDER BY id LIMIT 5001`).all(JSON.stringify(files.map(file => root + "/" + file.relative_path)));
    if (bookReferences.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    const shared = sharedVersionFiles(db, converted, files.map(file => file.id), { movie: targetId, ownedVersionIds });
    if (shared.length) tables.set("lifecycle_version_files", shared);
    const associations = db.query<{file_id:string;version_id:number},[typeof params]>(
      `${scope} SELECT DISTINCT file_id,version_id FROM ${members}
       WHERE file_id IN files ORDER BY file_id,version_id LIMIT 5001`
    ).all(params);
    if (associations.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    return { target, publicationConflict, tables, files, ownedVersionIds, associations, bookReferences, claims: retentionClaims(db, { movie: targetId }) };
  })();
}
