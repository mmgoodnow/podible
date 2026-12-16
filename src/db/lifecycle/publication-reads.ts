import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./installation";

// Catalog searches only need policies. Only readers of the actual selection
// need to join publication state and its concurrency fence.
export function publicationSql(shared: boolean) {
  if (!shared) return { shared, moviePolicies: "movie_targets", tvPolicies: "tv_targets",
    movies: "movie_targets", tv: "tv_targets", episodes: "tv_active_episodes" };
  return {
    shared, moviePolicies: "movie_target_keys", tvPolicies: "tv_target_keys",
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

export function publicationReads(db: Database) {
  return publicationSql(usesLifecycle(db));
}

type PublishedItem = { itemId:string; versionId:number; episodeId:number|null };

// Only historical writers lack an explicit link to the active selection.
// Do not reuse this inference on a shared library after the upgrade.
export function oldPublisherEvidence(family: "movie" | "tv") {
  return family === "tv" ? "a.id=v.acquisition_id" : `(a.id=v.acquisition_id OR
    CASE WHEN json_valid(a.decision_json) THEN
      json_type(a.decision_json,'$.reusedVersionId')='integer'
      AND json_extract(a.decision_json,'$.reusedVersionId')=v.version_id
      AND NOT EXISTS (SELECT 1 FROM json_each(a.decision_json)
        WHERE key IN ('adding','transfer','publication','manualOffer','feedOffers'))
    END)`;
}

export function publishedItems(db: Database, family: "movie" | "tv", attempt: {id:number; target_id:number}) {
  const {shared,movies,episodes} = publicationReads(db);
  assertPublicationLinks(db,family,attempt.target_id);
  const selected = family === "movie"
    ? `SELECT 'movie:' || id AS item_id, active_version_id AS version_id, NULL AS episode_id FROM ${movies} WHERE id=?1`
    : `SELECT 'tv:' || target_id || ':' || episode_id AS item_id, version_id, episode_id FROM ${episodes} WHERE target_id=?1`;
  const ownership = shared
    ? `JOIN lifecycle_publications p ON p.item_id=s.item_id AND p.status='active'
        AND p.version_id='${family}:' || s.version_id AND p.publisher_id='${family}:' || a.id`
    : `JOIN (SELECT id AS version_id,acquisition_id FROM ${family}_versions) v
        ON v.version_id=s.version_id AND ${oldPublisherEvidence(family)}`;
  const rows = db.query<PublishedItem,[number,number]>(`
    SELECT s.item_id AS itemId,s.version_id AS versionId,s.episode_id AS episodeId
    FROM (${selected}) s JOIN ${family}_${shared ? "attempt_keys" : "acquisitions"} a ON a.id=?2 AND a.target_id=?1
    ${ownership} ORDER BY s.episode_id`).all(attempt.target_id,attempt.id);
  if (rows.some(row => row.versionId !== rows[0]!.versionId)) throw new Error("Ambiguous publication version");
  return rows;
}

// A missing catalog link can hide an active version from presentation. Never
// use its apparent absence as permission to retire, replace or repair it.
export function assertPublicationLinks(db: Database, family: "movie" | "tv", targetId: number) {
  if (usesLifecycle(db)) checkSharedLinks(db,family,targetId);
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
  if (db.query(`
    SELECT 1 FROM lifecycle_publications p
    WHERE p.item_id GLOB ?1 ${includeStaged ? "" : "AND p.status='active'"}
      AND NOT EXISTS (
        SELECT 1 FROM ${family}_version_keys v
        ${policy}
        JOIN lifecycle_publication_scopes s ON s.id=k.scope
        JOIN lifecycle_items i ON i.id=p.item_id AND i.work_id='${family}:' || k.${key}
          AND i.policy_key=k.policy_key AND i.format='${family}'
        WHERE v.version_id=p.version_id AND (p.status='active' OR p.scope=k.scope)
      ) LIMIT 1`).get(tv ? scope + ":*" : scope))
    throw new Error("Incomplete publication links");
}
