import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import { assertPublicationLinks, checkSharedLinks, publicationSql } from "./publication-reads";
import { requestReads } from "./request-reads";
import { attributedVideoVersions } from "./video-versions";
import { blockedFile } from "./release-evidence";
import { sharedPlaybackLink, videoMembers } from "./video-members";
import type { Database } from "bun:sqlite";
import { EvictionStore } from "@podible/lifecycle/evictions";
import { IncompletePublication, VersionStore } from "@podible/lifecycle/store";
import { videoQualityPolicySchema } from "@podible/video/quality";

type Family = "movie" | "tv";

export function publicationOwner(db: Database, family: Family, target: number) {
  const scope = family + ":" + target;
  const row = typedGet(db, sql<{publisher_id:string|null; id:number|null}>`
    SELECT f.publisher_id,k.id FROM lifecycle_publication_intents f
    LEFT JOIN ${sql.table(family + "_attempt_keys")} k ON ${family + ":"} || k.id=+f.publisher_id AND k.target_id=${target}
    WHERE f.scope=${scope}`);
  if (!row) return undefined;
  if (row.id !== null) return row.id;
  // A standalone publication can have no writer. Once attempts exist,
  // guessing from the version or a prior reuse decision could admit a different job.
  if (row.publisher_id !== null || typedGet(db, dbSql.selectFrom(family === "movie" ? "movie_attempt_keys" : "tv_attempt_keys")
    .select("id").where("target_id", "=", target).limit(1)))
    throw new IncompletePublication(scope);
  return null;
}

export type PendingPublication = { target_id:number; version_id:number; expected_revision:number };

// Only a migration may infer a batch from its staged rows. Reject missing,
// orphaned or mixed-version groups rather than resuming the wrong release.
export function pendingPublications(db: Database, family: Family) {
  return `(SELECT t.id AS target_id,v.id AS version_id,f.expected_revision,f.created_at
    FROM lifecycle_publication_intents f
    JOIN ${family}_target_keys t ON f.scope=t.scope
    JOIN ${family}_version_keys v ON v.version_id=f.version_id)`;
}

export function publicationScope(db: Database, family: Family, work: number, key: string, policy: string, at: string, userId: number) {
  const table = family + ("_target_keys");
  const column = family === "movie" ? "movie_id" : "entry_id";
  // Compare decoded policies while keeping the original key and all its
  // links. Older TV targets may have an opaque policy, so keep exact matches.
  const canonical = (raw: string) => {
    const parsed = videoQualityPolicySchema.safeParse(JSON.parse(raw));
    return parsed.success ? JSON.stringify(parsed.data) : raw;
  };
  const requested = canonical(policy);
  const prior = typedAll(db, sql<{ id: number; policy: string }>`
    SELECT t.id,json_remove(t.policy_json,'$.minimumPreferenceGain') AS policy FROM ${sql.table(table)} t
    WHERE t.${sql.ref(column)}=${work}
    ORDER BY EXISTS(SELECT 1 FROM ${sql.raw(requestReads[family])} r
      WHERE r.target_id=t.id AND r.user_id=${userId} AND r.withdrawn_at IS NULL) DESC,t.id`)
    .find(t => canonical(t.policy) === requested);
  if (prior) return { id: prior.id };
  const row = typedGet(db, sql<{ id: number }>`
    INSERT INTO ${sql.table(table)}(${sql.ref(column)},policy_key,policy_json,created_at) VALUES(${work},${key},${policy},${at})
    ON CONFLICT(${sql.ref(column)},policy_key) DO UPDATE SET policy_key=excluded.policy_key RETURNING id
  `)!;
  new VersionStore(db).ensureScope(family + ":" + row.id);
  return row;
}

export function advanceTv(db: Database, target: number, revision: number) {
  return new VersionStore(db).advance("tv:" + target,revision);
}

function coverMovie(db: Database, version: string, item: string) {
  const owner = typedGet(db, dbSql.selectFrom("lifecycle_version_items").select("item_id").where("version_id", "=", version).limit(1));
  if (!owner) throw new Error("Unknown movie version");
  if (owner.item_id !== item) new VersionStore(db).share(version,owner.item_id,item);
}

function publicationItems(db: Database, family: Family, target: number, version: string) {
  if (family === "movie") return ["movie:" + target];
  return typedAll(db, dbSql.selectFrom("lifecycle_version_items as v").innerJoin("lifecycle_tv_items as i", "i.item_id", "v.item_id")
    .select("v.item_id").where("v.version_id", "=", version).where("i.target_id", "=", target)).map(row => row.item_id);
}

// The published view must still describe the files that were approved.
// Check the underlying rows again when Plex verification returns.
function publicationFiles(db: Database, family: Family, target: number, version: number) {
  assertPublicationLinks(db, family, target);
  if (!typedGet(db, sql`SELECT 1 FROM ${sql.raw(attributedVideoVersions(db, family))} WHERE version_id=${version}`))
    throw Error("Incomplete video recording evidence");
  const files = typedAll(db, sql<{file_id:string; lost:number}>`
    SELECT DISTINCT f.file_id, EXISTS (SELECT 1 FROM media_content_losses l WHERE l.file_id=f.file_id) AS lost
    FROM ${sql.raw(videoMembers(db,family))} f WHERE f.version_id=${version}`);
  if (!files.length || files.some(file => file.lost)) throw Error("Missing or confirmed missing video content");
  if (files.some(file => blockedFile(db,"managed:" + file.file_id))) throw Error("Cannot publish a confirmed defective file");
}

// A new link must cover the whole file. An incumbent can keep serving a
// sibling through its verified link, or be replaced in full by the batch.
function assertWholeFiles(db: Database, scope: string, items: readonly string[], incoming?: string) {
  const members = JSON.stringify(items);
  const splits = typedAll(db, sql<{version:string; item:string; sibling:string}>`
    WITH batch AS (SELECT value AS item FROM json_each(${members}))
    SELECT DISTINCT f.version_id AS version, b.item AS item, sibling.item_id AS sibling
    FROM batch b JOIN lifecycle_version_files f ON f.item_id=b.item
    JOIN lifecycle_version_files sibling ON sibling.version_id=f.version_id AND sibling.file_id=f.file_id
    WHERE ${incoming ? sql`f.version_id=${incoming}` : sql`EXISTS (
      SELECT 1 FROM lifecycle_publications p WHERE p.status='active'
      AND p.item_id=b.item AND p.version_id=f.version_id) AND EXISTS (
      SELECT 1 FROM lifecycle_publications s WHERE s.status='active'
      AND s.item_id=sibling.item_id AND s.version_id=f.version_id)`}
      AND sibling.item_id GLOB ${scope + ":*"} AND sibling.item_id NOT IN (SELECT item FROM batch)`);
  if (splits.some(row => incoming || !sharedPlaybackLink(db,row.version,row.item,row.sibling)))
    throw Error("Cannot partially invalidate a combined episode file");
}

export function stagePublication(db: Database, family: Family, target: number, id: number, revision: number,
  selected?: readonly string[], publisherId?: number, expectedRevision?: number) {
  const scope = family + ":" + target;
  const version = family + ":" + id;
  publicationFiles(db, family, target, id);
  if (selected) assertWholeFiles(db, scope, selected, version);
  const store = new VersionStore(db);
  const publisher = publisherId === undefined ? null : family + ":" + publisherId;
  const replay = store.isPublicationReplay(scope,version,selected,publisher,expectedRevision);
  const table = family === "movie" ? "movie_attempt_keys" : "tv_attempt_keys";
  if (publisherId !== undefined && !typedGet(db, dbSql.selectFrom(table).select("id").where("id", "=", publisherId).where("target_id", "=", target)))
    throw new Error("Publisher does not own this scope");
  if (replay) return;
  const at = new Date().toISOString();
  if (family === "movie") coverMovie(db,version,scope);
  const owner = publisherId ?? typedGet(db, sql<{id:number}>`
    SELECT a.id FROM lifecycle_versions v JOIN ${sql.table(table)} a ON ${family + ":"} || a.id=+v.acquisition_id
    WHERE v.id=${version} AND a.target_id=${target}`)?.id;
  store.begin(scope,revision,at,version,selected ?? publicationItems(db,family,target,version),
    owner === undefined ? null : family + ":" + owner,expectedRevision);
  // Check the new links before this transaction commits, including the
  // first publication for an item with no previous selection to validate.
  checkSharedLinks(db,family,target);
}

export function clearPublication(db: Database, family: Family, target: number, id: number) {
  const scope = family + ":" + target;
  const version = family + ":" + id;
  new VersionStore(db).clear(scope,version);
}

export function clearMovie(db:Database, target:number, revision:number) {
  const scope = "movie:" + target;
  return new VersionStore(db).deselect(scope,revision,scope);
}

export function publishVideoBatch(db: Database, family: Family, target: number,
  groups: ReadonlyMap<number, readonly string[]>, publisher: number) {
  if (!db.inTransaction) throw Error("Publication requires an activation transaction");
  // Verify the entire plan before moving any pointer. A season may combine
  // an existing pack, separate singles and newly acquired episodes.
  const scope = family + ":" + target;
  const replacing = Array.from(groups.values()).flat();
  for (const [storage,items] of groups) {
    const fence = typedGet(db, sql<{ revision: number }>`SELECT revision FROM lifecycle_publication_scopes WHERE id=${scope}`);
    if (!fence) throw Error("Unknown publication scope");
    stagePublication(db, family, target, storage, fence.revision, items, publisher);
    promoteVideo(db, family, target, storage, fence.revision, items, items, replacing);
    clearPublication(db, family, target, storage);
  }
}

export function promoteVideo(db:Database, family:Family, target:number, version:number, revision:number,
  wanted:readonly string[], verified:readonly string[], batch:readonly string[]=wanted) {
  publicationFiles(db, family, target, version);
  assertWholeFiles(db, family + ":" + target, batch);
  const scope = family + ":" + target;
  const first = new VersionStore(db).promote({
    version:family+":"+version,wanted,verified,quality:"replacement",
    fence:{scope,revision},
  });
  if (!first) throw Error("Selection changed during publication");
  checkSharedLinks(db,family,target);
  return new Set(first);
}

export function restoreVideo(db:Database, family:Family, target:number, revision:number,
  rows:readonly {episodeId?:number;versionId:number}[], present:string[]) {
  const scope = family + ":" + target;
  const members = rows.map(({episodeId,versionId}) => ({
    item:episodeId === undefined ? scope : scope + ":" + episodeId,version:family + ":" + versionId,
  }));
  const inventory = typedAll(db, dbSql.selectFrom("managed_content_file_keys").select("inventory_id")
    .where(sql<boolean>`id IN (SELECT value FROM json_each(${JSON.stringify(present)}))`)
    .$narrowType<{ inventory_id: string }>()).map(row => row.inventory_id);
  const restored = new EvictionStore(db).restore(members,inventory,{scope,revision});
  if (restored.size) checkSharedLinks(db,family,target);
  return rows.filter((_,i) => restored.has(members[i]!.item));
}

export function deselectEpisode(db: Database, target: number, episode: number, version: number) {
  return new VersionStore(db).unpublish(`tv:${target}:${episode}`,"tv:" + version);
}

export function clearEpisodes(db: Database, target: number, file?: string) {
  assertPublicationLinks(db,"tv",target);
  const selected = typedAll(db, sql<{ episode_id: number; version_id: number }>`
    SELECT episode_id,version_id FROM ${sql.raw(publicationSql().episodes)} a WHERE target_id=${target} AND (${file ?? null} IS NULL OR EXISTS(
      SELECT 1 FROM ${sql.raw(videoMembers(db,"tv"))} f WHERE f.file_id=${file ?? null} AND f.version_id=a.version_id
        AND f.episode_id=a.episode_id))`);
  for (const row of selected) deselectEpisode(db,target,row.episode_id,row.version_id);
}
