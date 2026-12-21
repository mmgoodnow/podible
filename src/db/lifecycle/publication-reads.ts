import { typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { builtinIdentities, type FamilyIdentity } from "@podible/application/formats";
import { verifiedSelection } from "./availability";
import { requestReads } from "./request-reads";

export function movieAvailability(db: Database, binding: FamilyIdentity<"movie"> = builtinIdentities[1]) {
  return sql`(SELECT k.id,k.movie_id,k.policy_json,v.version AS active_version_id,v.facts_json
    FROM movie_target_keys k
    LEFT JOIN ${verifiedSelection(db, binding)} v ON v.target_id=k.id)`;
}

// One physical version may satisfy several policies. Never expose policy
// text, claimant identity, inventory paths or a requested (unverified) size.
export function availableMovies(db: Database, binding?: FamilyIdentity<"movie">) {
  return sql`(SELECT movie_id,json_group_array(json_object('width',facts_json ->> '$.width',
      'height',facts_json ->> '$.height') ORDER BY active_version_id) AS copies
    FROM (SELECT DISTINCT movie_id,active_version_id,facts_json FROM ${movieAvailability(db, binding)}
      WHERE active_version_id IS NOT NULL) GROUP BY movie_id)`;
}

export function availableEpisodes(db: Database, binding: FamilyIdentity<"tv"> = builtinIdentities[2]) {
  return sql`(SELECT target_id,entry_id,episode_id,version AS version_id FROM ${verifiedSelection(db, binding)})`;
}

// Demand is independent of publication. Only the special-selection exclusion
// needs to know about competing demand, never who holds it.
export function episodeDemand(db: Database, userId: number, keys: string[]) {
  const rows = typedAll(db, sql<{ key: string; mine: number }>`
    SELECT DISTINCT e.episode_key AS key, r.user_id IS ${userId} AS mine
    FROM json_each(${JSON.stringify(keys)}) keys JOIN tv_episodes e ON e.episode_key=keys.value
    JOIN ${sql.raw(requestReads.wanted)} w ON w.episode_id=e.id
    JOIN ${sql.raw(requestReads.tvClaims)} r ON r.id=w.request_id
    LEFT JOIN retention_resources p ON p.namespace='tv-target' AND p.resource_id=CAST(r.target_id AS TEXT)
    WHERE p.desired_presence IS NOT 'evicted'`);
  const mine = new Set<string>(), others = new Set<string>();
  for (const row of rows) (row.mine ? mine : others).add(row.key);
  return { mine, others };
}

// Start at the claim, never at the pack. A handoff releases a reservation
// without deleting its history. A newer sibling job is not a retry of this item.
export function tvClaimItems(db: Database, binding?: FamilyIdentity<"tv">) {
  return sql`(SELECT r.id AS request_id,r.target_id,r.user_id,r.withdrawn_at,w.entry_id,w.episode_id,
      ep.metadata_json ->> '$.airDate' AS air_date,p.version_id,k.id AS attempt_id,
      j.id AS job_id,a.reason,a.finished_at
    FROM ${sql.raw(requestReads.tv)} r JOIN ${sql.raw(requestReads.wanted)} w ON w.request_id=r.id
    JOIN tv_episodes ep ON ep.id=w.episode_id
    LEFT JOIN ${availableEpisodes(db, binding)} p ON p.target_id=r.target_id AND p.episode_id=w.episode_id
    LEFT JOIN tv_attempt_keys k ON k.id=(
      SELECT b.id FROM lifecycle_acquisition_items m
      JOIN lifecycle_acquisitions h ON h.id=m.acquisition_id
      JOIN tv_attempt_keys b ON b.target_id=r.target_id AND h.id='tv:' || b.id
      WHERE m.item_id='tv:' || r.target_id || ':' || w.episode_id AND m.reserved=1
        AND (h.required_request_id IS NULL OR h.required_request_id='tv:' || r.id)
      ORDER BY b.id DESC LIMIT 1)
    LEFT JOIN lifecycle_acquisitions a ON a.id='tv:' || k.id
    LEFT JOIN jobs j ON j.acquisition_id=a.id)`;
}

export type TvClaimItem = {
  request_id: number; episode_id: number; air_date: string | null; version_id: number | null;
  attempt_id: number | null; job_id: number | null; reason: string | null; finished_at: string | null;
};

export function readTvClaims(db: Database, scope: { requestId: number } | { requestIds: number[] } | { entryId: number; userId: number } | { userId: number },
  binding?: FamilyIdentity<"tv">) {
  const where = "requestId" in scope ? sql`request_id=${scope.requestId}`
    : "requestIds" in scope ? sql`request_id IN (SELECT value FROM json_each(${JSON.stringify(scope.requestIds)}))`
    : sql`user_id=${scope.userId} AND withdrawn_at IS NULL ${"entryId" in scope ? sql`AND entry_id=${scope.entryId}` : sql``}`;
  const rows = typedAll(db, sql<TvClaimItem>`
    SELECT request_id,episode_id,air_date,version_id,attempt_id,job_id,reason,finished_at
    FROM ${tvClaimItems(db, binding)} WHERE ${where} ORDER BY episode_id`);
  const claims = new Map<number, TvClaimItem[]>();
  for (const row of rows) {
    const items = claims.get(row.request_id) ?? [];
    items.push(row);
    claims.set(row.request_id, items);
  }
  return claims;
}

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
