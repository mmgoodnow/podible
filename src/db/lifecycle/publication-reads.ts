import { typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";

// Catalog searches only need policies. Only readers of the actual selection
// need to join publication state and its concurrency fence.
export function publicationSql() {
  return {
    moviePolicies: "movie_target_keys", tvPolicies: "tv_target_keys",
    movies: `(SELECT k.id,k.movie_id,k.policy_key,k.policy_json,v.id AS active_version_id,s.revision,k.created_at
      FROM movie_target_keys k JOIN lifecycle_publication_scopes s ON s.id=k.scope
      LEFT JOIN lifecycle_publications p ON p.item_id=k.scope AND p.status='active'
      LEFT JOIN movie_version_keys v ON v.version_id=p.version_id AND v.movie_id=k.movie_id)`,
    tv: `(SELECT k.id,k.entry_id,k.policy_key,k.policy_json,s.revision,k.created_at
      FROM tv_target_keys k JOIN lifecycle_publication_scopes s ON s.id=k.scope)`,
    episodes: `(SELECT i.target_id,i.entry_id,i.episode_id,v.id AS version_id
      FROM lifecycle_tv_items i JOIN lifecycle_publications p ON p.item_id=i.item_id AND p.status='active'
      JOIN tv_version_keys v ON v.version_id=p.version_id AND v.target_id=i.target_id AND v.entry_id=i.entry_id
      WHERE i.item_id='tv:' || i.target_id || ':' || i.episode_id)`,
  };
}

type PublishedItem = { itemId:string; versionId:number; episodeId:number|null };

export function publishedItems(db: Database, family: "movie" | "tv", attempt: {id:number; target_id:number}) {
  const {movies,episodes} = publicationSql();
  assertPublicationLinks(db,family,attempt.target_id);
  const selected = family === "movie"
    ? sql`SELECT 'movie:' || id AS item_id, active_version_id AS version_id, NULL AS episode_id FROM ${sql.raw(movies)} WHERE id=${attempt.target_id}`
    : sql`SELECT 'tv:' || target_id || ':' || episode_id AS item_id, version_id, episode_id FROM ${sql.raw(episodes)} WHERE target_id=${attempt.target_id}`;
  const ownership = sql`JOIN lifecycle_publications p ON p.item_id=s.item_id AND p.status='active'
        AND p.version_id=${family + ":"} || s.version_id AND p.publisher_id=${family + ":"} || a.id`;
  const rows = typedAll(db, sql<PublishedItem>`
    SELECT s.item_id AS itemId,s.version_id AS versionId,s.episode_id AS episodeId
    FROM (${selected}) s JOIN ${sql.table(family + "_attempt_keys")} a ON a.id=${attempt.id} AND a.target_id=${attempt.target_id}
    ${ownership} ORDER BY s.episode_id`);
  if (rows.some(row => row.versionId !== rows[0]!.versionId)) throw new Error("Ambiguous publication version");
  return rows;
}

// A missing catalog link can hide an active version from presentation. Never
// use its apparent absence as permission to retire, replace or repair it.
export function assertPublicationLinks(db: Database, family: "movie" | "tv", targetId: number) {
  checkSharedLinks(db,family,targetId);
}

// Walk the stored publications, never the subset that joined successfully.
// For rendering, check the entire requested scope before unlinking any path.
export function checkSharedLinks(db: Database, family: "movie" | "tv", targetId?: number, includeStaged = true) {
  const tv = family === "tv";
  const scope = family + ":" + (targetId ?? "*");
  const key = tv ? "entry_id" : "movie_id";
  const policy = tv
    ? `JOIN lifecycle_tv_items e ON e.item_id=p.item_id AND e.target_id=v.target_id AND e.entry_id=v.entry_id
       JOIN tv_target_keys k ON k.id=e.target_id AND k.entry_id=e.entry_id AND e.item_id=k.scope || ':' || e.episode_id`
    : `JOIN movie_target_keys k ON k.movie_id=v.movie_id AND k.scope=p.item_id`;
  if (typedGet(db, sql`
    SELECT 1 FROM lifecycle_publications p
    WHERE p.item_id GLOB ${tv ? scope + ":*" : scope} ${includeStaged ? sql`` : sql`AND p.status='active'`}
      AND NOT EXISTS (
        SELECT 1 FROM ${sql.table(family + "_version_keys")} v
        ${sql.raw(policy)}
        JOIN lifecycle_publication_scopes s ON s.id=k.scope
        JOIN lifecycle_items i ON i.id=p.item_id AND i.work_id=${family + ":"} || k.${sql.ref(key)}
          AND i.policy_key=k.policy_key AND i.format=${family}
        WHERE v.version_id=p.version_id AND (p.status='active' OR p.scope=k.scope)
      ) LIMIT 1`))
    throw new Error("Incomplete publication links");
}
