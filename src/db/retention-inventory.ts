import type { Database } from "bun:sqlite";
import { movieVersionsForTarget, retentionRelations, sharedVersionFiles } from "./retention-relations";
import { bookPathClaims } from "./lifecycle/files";
import { pendingPublications } from "./lifecycle/publications";
import { retentionClaims } from "./lifecycle/retention-claims";
import { videoMembers } from "./lifecycle/video-members";

const required = ["managed_content_files", "movie_targets", "movie_publications"];
type BookReference = { id: number; path: string; identity_path: string | null; source_path: string | null };

// Include unknown file consumers conservatively, but never read unrelated data
// such as sessions or provider credentials to discover their column names.
export function retentionInventory(db: Database, targetId: number, root: string) {
  return db.transaction(() => {
    const tables = new Map<string, { columns: string[]; rows: Record<string, unknown>[] }>();
    const members = videoMembers(db,"movie");
    const ownedVersionIds = movieVersionsForTarget(db, targetId);
    const params = { $target: targetId, $root: root, $owned: JSON.stringify(ownedVersionIds) };
    const scope = `WITH versions(id) AS (
      SELECT value FROM json_each($owned)
      UNION SELECT active_version_id FROM movie_targets WHERE id=$target
    ), files(id) AS (
      SELECT file_id FROM ${members} WHERE version_id IN versions
    ), paths(path) AS (
      SELECT $root || '/' || relative_path FROM managed_content_files WHERE id IN files
    )`;
    const filters = new Map([
      ["managed_content_files", "id IN files"],
      ["movie_targets", "id=$target OR active_version_id IN versions"],
      ["movie_publications", "version_id IN versions"],
    ]);
    const sources = new Map(retentionRelations(db).map(({name}) => [name, '"' + name.replaceAll('"','""') + '"']));
    sources.delete("movie_version_files");
    sources.set("movie_publications",pendingPublications(db,"movie"));
    for (const [name,table] of sources) {
      const columns = name === "movie_publications" ? ["target_id","version_id","expected_revision","created_at"]
        : db.query<{ name: string }, [string]>("SELECT name FROM pragma_table_info(?)").all(name).map(row => row.name);
      if (!required.includes(name) && !columns.includes("file_id")) continue;
      const predicates: string[] = [];
      const filter = filters.get(name);
      if (filter) predicates.push(filter);
      if (columns.includes("file_id")) predicates.push("file_id IN files");
      if (!predicates.length) continue;
      const rows = db.query<Record<string,unknown>, [typeof params]>(
        `${scope} SELECT * FROM ${table} WHERE ${predicates.join(" OR ")} LIMIT 5001`
      ).all(params);
      if (rows.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
      tables.set(name, { columns, rows });
    }
    if (required.some(name => !tables.has(name))) throw new Error("Retention inventory is incomplete");
    const bookReferences = db.query<BookReference, [typeof params]>(`
      ${scope} SELECT id,path,identity_path,source_path FROM ${bookPathClaims(db)}
      WHERE path IN paths OR identity_path IN paths OR source_path IN paths
      ORDER BY id LIMIT 5001`).all(params);
    if (bookReferences.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    const files = tables.get("managed_content_files")!.rows.map(row => String(row.id));
    const shared = sharedVersionFiles(db, files, { movie: targetId, ownedVersionIds });
    if (shared.length) tables.set("lifecycle_version_files", { columns: ["file_id"], rows: shared });
    const associations = db.query<{file_id:string;version_id:number},[typeof params]>(
      `${scope} SELECT DISTINCT file_id,version_id FROM ${members}
       WHERE file_id IN files ORDER BY file_id,version_id LIMIT 5001`
    ).all(params);
    if (associations.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
    return { tables, ownedVersionIds, associations, bookReferences, claims: retentionClaims(db, { movie: targetId }) };
  })();
}
