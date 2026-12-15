import type { Database } from "bun:sqlite";
import { retentionRelations, sharedVersionFiles } from "./retention-relations";
import { videoHistory } from "./lifecycle/video-attempts";
import { pendingPublications } from "./lifecycle/publications";

const required = ["managed_content_files", "movie_targets", "movie_versions", "movie_acquisitions",
  "movie_version_files", "movie_publications", "asset_files"];

// Include unknown file consumers conservatively, but never read unrelated data
// such as sessions or provider credentials to discover their column names.
export function retentionInventory(db: Database, targetId: number, root: string, whole: boolean) {
  return db.transaction(() => {
    const tables = new Map<string, { columns: string[]; rows: Record<string, unknown>[] }>();
    const scope = `WITH versions(id) AS (
      SELECT v.id FROM movie_versions v JOIN ${videoHistory(db,"movie").keys} a ON a.id=v.acquisition_id WHERE a.target_id=$target
      UNION SELECT active_version_id FROM movie_targets WHERE id=$target
    ), files(id) AS (
      SELECT file_id FROM movie_version_files WHERE version_id IN versions
    ), paths(path) AS (
      SELECT $root || '/' || relative_path FROM managed_content_files WHERE id IN files
    )`;
    const filters = new Map([
      ["managed_content_files", "id IN files"],
      ["movie_targets", "id=$target OR active_version_id IN versions"],
      ["movie_versions", "id IN versions"],
      ["movie_acquisitions", "target_id=$target"],
      ["movie_publications", "version_id IN versions"],
      ["asset_files", "path IN paths OR identity_path IN paths"],
    ]);
    const sources = new Map(retentionRelations(db).map(({name}) => [name, '"' + name.replaceAll('"','""') + '"']));
    sources.set("movie_publications",pendingPublications(db,"movie"));
    for (const kind of ["movie","tv"] as const)
      sources.set(kind + "_acquisitions", videoHistory(db,kind).attempts);
    for (const [name,table] of sources) {
      const video = name === "movie_acquisitions" || name === "tv_acquisitions";
      const columns = name === "movie_publications" ? ["target_id","version_id","expected_revision","created_at"] : video
        ? ["id","target_id","job_id","finished_at"]
        : db.query<{ name: string }, [string]>("SELECT name FROM pragma_table_info(?)").all(name).map(row => row.name);
      if (!required.includes(name) && !columns.includes("file_id") && !name.endsWith("_acquisitions")) continue;
      const projection = video ? columns.join(",") : "*";
      const predicates: string[] = [];
      const filter = filters.get(name);
      if (filter) predicates.push(filter);
      if (columns.includes("file_id")) predicates.push("file_id IN files");
      // A broad audit also counts work elsewhere, but completed history on
      // unrelated items must not consume this item's reference budget.
      if (!whole && name.endsWith("_acquisitions")) predicates.push(`finished_at IS NULL OR job_id IN (
        SELECT e.job_id FROM job_executions e JOIN operations o ON o.id=e.run_id
        WHERE o.status IN ('ready','running','waiting'))`);
      if (!predicates.length) continue;
      const rows = db.query<Record<string,unknown>, [{ $target: number; $root: string }]>(
        `${scope} SELECT ${projection} FROM ${table} WHERE ${predicates.join(" OR ")} LIMIT 5001`
      ).all({ $target: targetId, $root: root });
      if (rows.length > 5000) throw new Error("Retention inventory exceeds bounded read budget");
      tables.set(name, { columns, rows });
    }
    if (required.some(name => !tables.has(name))) throw new Error("Retention inventory is incomplete");
    const files = tables.get("managed_content_files")!.rows.map(row => String(row.id));
    const shared = sharedVersionFiles(db, files, { movie: targetId });
    if (shared.length) tables.set("lifecycle_version_files", { columns: ["file_id"], rows: shared });
    return tables;
  })();
}
