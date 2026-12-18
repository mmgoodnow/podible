import { assertPublicationLinks, checkSharedLinks, publicationSql } from "./publication-reads";
import { videoMembers } from "./video-members";
import type { Database } from "bun:sqlite";
import { IncompletePublication, VersionStore } from "@podible/lifecycle/store";
import { executionJoin, liveExecution } from "../execution-link";

type Family = "movie" | "tv";

export function publisherExecution(db: Database, family: Family, owner: number) {
  const jobs = db.query<{live:number|null},[string,number,string]>(`
    SELECT CASE WHEN j.type=? AND json_extract(j.payload_json,'$.acquisitionId') IS ?
      THEN ${liveExecution(db)} END AS live FROM jobs j ${executionJoin}
    WHERE j.acquisition_id=? LIMIT 2`).all(family + "_acquire",owner,family + ":" + owner);
  return jobs.length === 1 ? jobs[0]!.live : null;
}

export function publicationOwner(db: Database, family: Family, target: number) {
  const scope = family + ":" + target;
  const row = db.query<{publisher_id:string|null; id:number|null},[number,string]>(`
    SELECT f.publisher_id,k.id FROM lifecycle_publication_intents f
    LEFT JOIN ${family}_attempt_keys k ON '${family}:' || k.id=+f.publisher_id AND k.target_id=?
    WHERE f.scope=?`).get(target,scope);
  if (!row) return undefined;
  if (row.id !== null) return row.id;
  // A standalone publication can have no writer. Once attempts exist,
  // guessing from the version or a prior reuse decision could admit a different job.
  if (row.publisher_id !== null || db.query(`SELECT 1 FROM ${family}_attempt_keys WHERE target_id=? LIMIT 1`).get(target))
    throw new IncompletePublication(scope);
  return null;
}

export type PendingPublication = { target_id:number; version_id:number; expected_revision:number };

// Re-read the fence and its exact execution together, including retries.
// Never infer abandonment from a timestamp or an unrelated queued job.
export function publicationRecovery(db: Database, family: Family, row: PendingPublication) {
  const {target_id:target,version_id:version,expected_revision:revision} = row;
  const scope = family + ":" + target;
  if (!db.query(`SELECT 1 FROM ${pendingPublications(db,family)}
      WHERE target_id=? AND version_id=? AND expected_revision=?`).get(target,version,revision)) return "gone";
  const owner = publicationOwner(db,family,target);

  if (owner != null) {
    const live = publisherExecution(db,family,owner);
    if (live === null) throw new IncompletePublication(scope);
    if (live) return "wait";
  }
  return new VersionStore(db).recovery(scope,family + ":" + version);
}

// Only a migration may infer a batch from its staged rows. Reject missing,
// orphaned or mixed-version groups rather than resuming the wrong release.
export function pendingPublications(db: Database, family: Family) {
  return `(SELECT t.id AS target_id,v.id AS version_id,f.expected_revision,f.created_at
    FROM lifecycle_publication_intents f
    JOIN ${family}_target_keys t ON f.scope=t.scope
    JOIN ${family}_version_keys v ON v.version_id=f.version_id)`;
}

export function publicationScope(db: Database, family: Family, work: number, key: string, policy: string, at: string) {
  const table = family + ("_target_keys");
  const column = family === "movie" ? "movie_id" : "entry_id";
  const row = db.query<{ id: number }, [number,string,string,string]>(`
    INSERT INTO ${table}(${column},policy_key,policy_json,created_at) VALUES(?,?,?,?)
    ON CONFLICT(${column},policy_key) DO UPDATE SET policy_key=excluded.policy_key RETURNING id
  `).get(work,key,policy,at)!;
  new VersionStore(db).ensureScope(family + ":" + row.id);
  return row;
}

export function advanceTv(db: Database, target: number, revision: number) {
  return new VersionStore(db).advance("tv:" + target,revision);
}

function coverMovie(db: Database, version: string, item: string) {
  const owner = db.query<{ item_id: string }, [string]>(
    "SELECT item_id FROM lifecycle_version_items WHERE version_id=? LIMIT 1").get(version);
  if (!owner) throw new Error("Unknown movie version");
  if (owner.item_id !== item) new VersionStore(db).share(version,owner.item_id,item);
}

function publicationItems(db: Database, family: Family, target: number, version: string) {
  if (family === "movie") return ["movie:" + target];
  return db.query<{ item_id: string }, [string,number]>(`
    SELECT item_id FROM lifecycle_version_items JOIN lifecycle_tv_items USING(item_id)
    WHERE version_id=? AND target_id=?`).all(version,target).map(row => row.item_id);
}

export function stagePublication(db: Database, family: Family, target: number, id: number, revision: number,
  selected?: readonly string[], publisherId?: number, expectedRevision?: number) {
  const prior = db.query<PendingPublication,[number]>(`
    SELECT * FROM ${pendingPublications(db,family)} WHERE target_id=?`).get(target);
  if (prior) {
    if (prior.version_id !== id || (publisherId !== undefined && publicationOwner(db,family,target) !== publisherId))
      throw new Error("Another publication is pending");
    if (expectedRevision !== undefined && prior.expected_revision !== expectedRevision)
      throw new Error("Publication revision conflicts with staged intent");
    return;
  }
  if (expectedRevision !== undefined && revision !== expectedRevision)
    throw new Error("Selection changed during publication");
  const at = new Date().toISOString();

  const table = family + ("_attempt_keys");
  if (publisherId !== undefined && !db.query(`SELECT 1 FROM ${table} WHERE id=? AND target_id=?`).get(publisherId,target))
    throw new Error("Publisher does not own this scope");

  const scope = family + ":" + target;
  const version = family + ":" + id;
  const store = new VersionStore(db);
  if (family === "movie") coverMovie(db,version,scope);
  const owner = publisherId ?? db.query<{id:number},[string,number]>(`
    SELECT a.id FROM lifecycle_versions v JOIN ${table} a ON '${family}:' || a.id=+v.acquisition_id
    WHERE v.id=? AND a.target_id=?`).get(version,target)?.id;
  store.begin(scope,revision,at,version,selected ?? publicationItems(db,family,target,version),
    owner === undefined ? null : family + ":" + owner);
  // Check the new links before this transaction commits, including the
  // first publication for an item with no previous selection to validate.
  checkSharedLinks(db,family,target);
}

export function stagedEpisodes(db: Database, version: number) {
  return db.query<{ episode: number }, [string]>(`
    SELECT i.episode_id AS episode FROM lifecycle_publications p JOIN lifecycle_tv_items i USING(item_id)
    WHERE p.version_id=? AND p.status='staged' ORDER BY i.episode_id`)
    .all("tv:" + version).map(row => row.episode);
}

export function clearPublication(db: Database, family: Family, target: number, id: number) {
  const scope = family + ":" + target;
  const version = family + ":" + id;
  new VersionStore(db).clear(scope,version);
}

export function selectMovie(db: Database, target: number, version: number | null, revision: number, verified = false) {
  const scope = "movie:" + target;
  const store = new VersionStore(db);
  if (verified || db.query("SELECT 1 FROM lifecycle_publication_intents WHERE scope=?").get(scope)) {
    if (version === null) throw new Error("Another publication is pending");
    store.promote("movie:" + version,[scope],[scope],{scope,revision});
    checkSharedLinks(db,"movie",target);
    return {changes:1};
  }
  const changed = store.advance(scope,revision);
  if (changed.changes) {
    const item = "movie:" + target;
    const id = version === null ? null : "movie:" + version;
    if (id !== null) coverMovie(db,id,item);
    store.publish(item,id);
    if (id !== null) checkSharedLinks(db,"movie",target);
  }
  return changed;
}

export function promoteEpisodes(db: Database, target: number, entry: number, episodes: readonly number[],
  version: number, revision: number) {
  const scope = "tv:" + target;
  const items = episodes.map(episode => scope + ":" + episode);
  new VersionStore(db).promote("tv:" + version,items,items,{scope,revision});
  checkSharedLinks(db,"tv",target);
}

export function selectEpisode(db: Database, target: number, entry: number, episode: number, version: number, restore = false) {
  const item = `tv:${target}:${episode}`;
  if (restore && db.query("SELECT 1 FROM lifecycle_publications WHERE item_id=? AND status='active'").get(item))
    throw new Error("TV season selection changed");
  new VersionStore(db).publish(item,"tv:" + version);
  checkSharedLinks(db,"tv",target);
}

export function deselectEpisode(db: Database, target: number, episode: number, version: number) {
  return new VersionStore(db).unpublish(`tv:${target}:${episode}`,"tv:" + version);
}

export function clearEpisodes(db: Database, target: number, file?: string) {
  assertPublicationLinks(db,"tv",target);
  const selected = db.query<{ episode_id: number; version_id: number }, [number,string|null,string|null]>(`
    SELECT episode_id,version_id FROM ${publicationSql().episodes} a WHERE target_id=? AND (? IS NULL OR EXISTS(
      SELECT 1 FROM ${videoMembers(db,"tv")} f WHERE f.file_id=? AND f.version_id=a.version_id
        AND f.episode_id=a.episode_id))`).all(target,file ?? null,file ?? null);
  for (const row of selected) deselectEpisode(db,target,row.episode_id,row.version_id);
}
