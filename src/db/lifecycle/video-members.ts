import { typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { isDeepStrictEqual } from "node:util";
import { assertVersionMembership } from "@podible/lifecycle/store";

type Kind = "movie" | "tv";

// The version key names the original policy. A second policy can publish
// that episode only through the exact same physical membership and origin.
export function tvEpisodeMember(version: "v" | "p", item: "i" | "t" | "e") {
  return `(${item}.entry_id=${version}.entry_id AND (${item}.target_id=${version}.target_id OR EXISTS (
    SELECT 1 FROM lifecycle_tv_items origin
    JOIN lifecycle_version_files original ON original.version_id=${version}.version_id AND original.item_id=origin.item_id
    JOIN lifecycle_version_files shared ON shared.version_id=original.version_id AND shared.item_id=${item}.item_id
      AND shared.file_id=original.file_id AND shared.sequence=original.sequence
    JOIN lifecycle_file_sources a ON a.version_id=original.version_id AND a.item_id=original.item_id AND a.file_id=original.file_id
    JOIN lifecycle_file_sources b ON b.version_id=shared.version_id AND b.item_id=shared.item_id AND b.file_id=shared.file_id
      AND b.acquisition_id=a.acquisition_id AND b.part=a.part
    WHERE origin.item_id='tv:' || ${version}.target_id || ':' || ${item}.episode_id
      AND origin.target_id=${version}.target_id AND origin.episode_id=${item}.episode_id AND origin.entry_id=${item}.entry_id
  )))`;
}

// One physical Plex entry can span several episodes. Project the original
// file's whole coverage into the selected policy, even if a receipt is gone.
export function tvFileGroup(db: Database, item: string) {
  return typedAll(db,sql<{id:string}>`
    SELECT 'tv:' || t.target_id || ':' || origin.episode_id AS id
    FROM lifecycle_publications p JOIN lifecycle_tv_items t USING(item_id)
    JOIN tv_version_keys k USING(version_id)
    JOIN lifecycle_version_files own ON own.item_id=p.item_id AND own.version_id=p.version_id
    JOIN lifecycle_version_files sibling ON sibling.version_id=own.version_id AND sibling.file_id=own.file_id
    JOIN lifecycle_tv_items origin ON origin.item_id=sibling.item_id
      AND origin.target_id=k.target_id AND origin.entry_id=t.entry_id
    WHERE p.item_id=${item} AND p.status='active' ORDER BY origin.episode_id`).map(r=>r.id);
}

// One row per item using a file. Keep the catalog IDs at this boundary;
// the engine owns membership and order, including multi-item files.
export function videoMembership(db: Database) {
  return { movie: memberSql("movie"), tv: memberSql("tv"),
    files: (kind: Kind) => memberSql(kind,true) };
}

export function videoMembers(db: Database, kind: Kind) {
  return memberSql(kind);
}

// Only callers inspecting content need physical fields. Keep missing
// catalog or inventory data out of ownership decisions, not out of history.
export function videoFileMembers(db: Database, kind: Kind) {
  return memberSql(kind,true);
}

function memberSql(kind: Kind, content = false) {
  const tv = kind === "tv";
  return `(SELECT k.id AS version_id,m.id AS file_id,f.sequence,
      ${tv ? "k.entry_id,i.episode_id" : "NULL AS episode_id"}
      ${tv && content ? ",k.target_id,f.file_id AS inventory_id" : ""}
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
  const rows = typedAll(db, sql<{
    id: string; relative_path: string; size_bytes: number; probe_json: string; episode_id: number | null;
  }>`SELECT file_id AS id,relative_path,size_bytes,probe_json,episode_id
    FROM ${sql.raw(videoFileMembers(db,kind))}
    WHERE version_id=${id} ORDER BY sequence,file_id,episode_id`);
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
  assertVersionMembership(db,kind + ":" + prior.id);
  const stored = files.map(({id,relativePath,sizeBytes,probe,episodeIds}) =>
    ({id,relativePath,sizeBytes,probe,episodeIds}));
  if (!isDeepStrictEqual([prior.facts,prior.files],JSON.parse(JSON.stringify([facts,stored]))))
    throw new Error("Acquisition already has a different verified version");
  return prior.id;
}
