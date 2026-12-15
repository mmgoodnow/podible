import type { Database } from "bun:sqlite";
import { isDeepStrictEqual } from "node:util";
import { assertVersionMembership } from "@podible/lifecycle/store";
import { usesLifecycle } from "./installation";

type Kind = "movie" | "tv";

// One row per item using a file. Keep the catalog IDs at this boundary;
// the engine owns membership and order, including multi-item files.
export function videoMembership(db: Database) {
  const shared = usesLifecycle(db);
  return { shared, movie: memberSql(shared,"movie"), tv: memberSql(shared,"tv"),
    files: (kind: Kind) => memberSql(shared,kind,true) };
}

export function videoMembers(db: Database, kind: Kind) {
  return memberSql(usesLifecycle(db),kind);
}

// Only callers inspecting content need physical fields. Keep missing
// catalog or inventory data out of ownership decisions, not out of history.
export function videoFileMembers(db: Database, kind: Kind) {
  return memberSql(usesLifecycle(db),kind,true);
}

function memberSql(shared: boolean, kind: Kind, content = false) {
  if (!shared) {
    const members = kind === "movie"
      ? "(SELECT version_id,file_id,sequence,NULL AS episode_id FROM movie_version_files)"
      : `(SELECT f.version_id,f.entry_id,f.file_id,f.sequence,e.episode_id
          FROM tv_version_files f LEFT JOIN tv_version_file_episodes e USING(version_id,file_id,entry_id))`;
    return content ? `(SELECT m.*,f.relative_path,f.size_bytes,f.probe_json,f.created_at
      FROM ${members} m JOIN managed_content_files f ON f.id=m.file_id)` : members;
  }
  const tv = kind === "tv";
  return `(SELECT k.id AS version_id,m.id AS file_id,f.sequence,
      ${tv ? "k.entry_id,i.episode_id" : "NULL AS episode_id"}
      ${content ? ",inventory.path AS relative_path,inventory.size_bytes,m.probe_json,m.created_at" : ""}
    FROM ${tv ? "tv" : "movie"}_version_keys k
    JOIN lifecycle_version_files f ON f.version_id=k.version_id
    JOIN managed_content_file_keys m ON m.inventory_id=f.file_id
    ${content ? "JOIN lifecycle_files inventory ON inventory.id=f.file_id" : ""}
    ${tv ? `JOIN lifecycle_tv_items i ON i.item_id=f.item_id
      AND i.target_id=k.target_id AND i.entry_id=k.entry_id` : ""})`;
}

type Content = { id: string; relativePath: string; sizeBytes: number; probe: unknown };
type Covered = Content & { episodeIds: number[] };

export function videoFiles(db: Database, kind: "movie", id: number): Content[];
export function videoFiles(db: Database, kind: "tv", id: number): Covered[];
export function videoFiles(db: Database, kind: Kind, id: number) {
  const rows = db.query<{
    id: string; relative_path: string; size_bytes: number; probe_json: string; episode_id: number | null;
  },[number]>(`SELECT file_id AS id,relative_path,size_bytes,probe_json,episode_id
    FROM ${videoFileMembers(db,kind)}
    WHERE version_id=? ORDER BY sequence,file_id,episode_id`).all(id);
  const files = new Map<string,Content & { episodeIds?: number[] }>();
  for (const row of rows) {
    let file = files.get(row.id);
    if (!file) {
      file = { id:row.id, relativePath:row.relative_path, sizeBytes:row.size_bytes, probe:JSON.parse(row.probe_json) };
      files.set(row.id,file);
    }
    if (kind === "tv") {
      if (row.episode_id === null) throw new Error("Missing episode coverage for verified file");
      (file.episodeIds ??= []).push(row.episode_id);
    }
  }
  return [...files.values()];
}

// Compare the persisted JSON meaning, not object key order. Array order
// (especially the sequence of parts) is significant.
export function verifyRecordedVersion(db: Database, kind: Kind, prior: { id: number; facts: unknown; files: Content[] } | null,
  facts: unknown, files: (Content & { episodeIds?: number[] })[]) {
  if (!prior) throw new Error("Recorded version has missing or conflicting acquisition evidence");
  if (usesLifecycle(db)) assertVersionMembership(db,kind + ":" + prior.id);
  const stored = files.map(({id,relativePath,sizeBytes,probe,episodeIds}) =>
    ({id,relativePath,sizeBytes,probe,episodeIds}));
  if (!isDeepStrictEqual([prior.facts,prior.files],JSON.parse(JSON.stringify([facts,stored]))))
    throw new Error("Acquisition already has a different verified version");
  return prior.id;
}
