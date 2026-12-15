import type { Database } from "bun:sqlite";
import { VersionStore } from "@podible/lifecycle/store";
import { publicationBatches, publicationScopeColumn } from "@podible/lifecycle/schema";
import { usesLifecycle } from "./installation";

type Family = "movie" | "tv";

// Keep the optimistic concurrency fence for the whole operation, even
// when a season pack has one staged publication per episode.
export function preparePublications(db: Database) {
  db.exec(`
    DROP TABLE movie_publications;
    DROP TABLE tv_publications;
    DROP TABLE tv_active_episodes;
  `);
  for (const family of ["movie","tv"]) {
    db.exec(`
      ALTER TABLE ${family}_targets RENAME TO ${family}_target_keys;
      ALTER TABLE ${family}_target_keys DROP COLUMN revision;
      ALTER TABLE ${family}_target_keys ADD COLUMN scope TEXT AS ('${family}:' || id)
        REFERENCES lifecycle_publication_scopes(id) DEFERRABLE INITIALLY DEFERRED;
    `);
  }
  db.exec("ALTER TABLE movie_target_keys DROP COLUMN active_version_id");
}

// Only a migration may infer a batch from its staged rows. Reject missing,
// orphaned or mixed-version groups rather than resuming the wrong release.
function bindBatches(db: Database) {
  db.exec(`
    CREATE TEMP TABLE pending_members AS
      SELECT p.item_id,p.version_id,t.scope FROM lifecycle_publications p
        JOIN movie_target_keys t ON t.scope=p.item_id
        JOIN movie_version_keys v ON v.version_id=p.version_id AND v.movie_id=t.movie_id
        WHERE p.status='staged'
      UNION ALL
      SELECT p.item_id,p.version_id,t.scope FROM lifecycle_publications p
        JOIN lifecycle_tv_items i ON i.item_id=p.item_id JOIN tv_target_keys t ON t.id=i.target_id
        JOIN tv_version_keys v ON v.version_id=p.version_id AND v.target_id=t.id
        WHERE p.status='staged';
  `);
  if (db.query(`
      SELECT 1 FROM previous_publication_intents f LEFT JOIN pending_members m USING(scope)
        GROUP BY f.scope HAVING count(DISTINCT m.version_id)<>1
      UNION ALL SELECT 1 FROM pending_members m LEFT JOIN previous_publication_intents f USING(scope) WHERE f.scope IS NULL
      UNION ALL SELECT 1 FROM lifecycle_publications p WHERE p.status='staged'
        AND (p.version_id IN (SELECT version_id FROM tv_version_keys) OR p.version_id IN (SELECT version_id FROM movie_version_keys))
        AND NOT EXISTS(SELECT 1 FROM pending_members m WHERE m.item_id=p.item_id)
      LIMIT 1`).get()) throw new Error("Incomplete or ambiguous pending publication");
  db.exec(`
    INSERT INTO lifecycle_publication_intents
      SELECT scope,expected_revision,created_at,version_id,count(*)
      FROM previous_publication_intents JOIN pending_members USING(scope)
      GROUP BY scope,expected_revision,created_at,version_id;
    UPDATE lifecycle_publications AS p SET scope=m.scope FROM pending_members m
      WHERE p.status='staged' AND p.item_id=m.item_id AND p.version_id=m.version_id;
    DROP TABLE temp.pending_members;
    DROP TABLE previous_publication_intents;
  `);
}

export function upgradeBatches(db: Database) {
  db.exec(`
    DROP VIEW movie_publications;
    DROP VIEW tv_publications;
    ALTER TABLE lifecycle_publication_intents RENAME TO previous_publication_intents;
    ALTER TABLE lifecycle_publications ADD COLUMN ${publicationScopeColumn};
    ${publicationBatches}
  `);
  bindBatches(db);
}

export function pendingPublications(db: Database, family: Family) {
  if (!usesLifecycle(db)) return family + "_publications";
  return `(SELECT t.id AS target_id,v.id AS version_id,f.expected_revision,f.created_at
    FROM lifecycle_publication_intents f
    JOIN ${family}_target_keys t ON f.scope=t.scope
    JOIN ${family}_version_keys v ON v.version_id=f.version_id)`;
}

export function projectPublications(db: Database) {
  db.exec(`
    CREATE VIEW movie_targets AS
      SELECT k.id,k.movie_id,k.policy_key,k.policy_json,v.id AS active_version_id,s.revision,k.created_at
      FROM movie_target_keys k JOIN lifecycle_publication_scopes s ON s.id=k.scope
      LEFT JOIN lifecycle_publications p ON p.item_id='movie:' || k.id AND p.status='active'
      LEFT JOIN movie_version_keys v ON v.version_id=p.version_id;
    CREATE VIEW tv_targets AS
      SELECT k.id,k.entry_id,k.policy_key,k.policy_json,s.revision,k.created_at
      FROM tv_target_keys k JOIN lifecycle_publication_scopes s ON s.id=k.scope;
    CREATE VIEW tv_active_episodes AS
      SELECT i.target_id,i.entry_id,i.episode_id,v.id AS version_id
      FROM lifecycle_tv_items i JOIN lifecycle_publications p ON p.item_id=i.item_id AND p.status='active'
      JOIN tv_version_keys v ON v.version_id=p.version_id AND v.target_id=i.target_id;
  `);
}

export function publicationScope(db: Database, family: Family, work: number, key: string, policy: string, at: string) {
  const converted = usesLifecycle(db);
  const table = family + (converted ? "_target_keys" : "_targets");
  const column = family === "movie" ? "movie_id" : "entry_id";
  const row = db.query<{ id: number }, [number,string,string,string]>(`
    INSERT INTO ${table}(${column},policy_key,policy_json,created_at) VALUES(?,?,?,?)
    ON CONFLICT(${column},policy_key) DO UPDATE SET policy_key=excluded.policy_key RETURNING id
  `).get(work,key,policy,at)!;
  if (converted) new VersionStore(db).ensureScope(family + ":" + row.id);
  return row;
}

export function advanceTv(db: Database, target: number, revision: number) {
  if (!usesLifecycle(db))
    return db.run("UPDATE tv_targets SET revision=revision+1 WHERE id=? AND revision=?",[target,revision]);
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
  selected?: readonly string[]) {
  const at = new Date().toISOString();
  if (!usesLifecycle(db)) {
    db.run(`INSERT INTO ${family}_publications(target_id,version_id,expected_revision,created_at) VALUES(?,?,?,?)`,
      [target,id,revision,at]);
    return;
  }
  const scope = family + ":" + target;
  const version = family + ":" + id;
  const store = new VersionStore(db);
  if (family === "movie") coverMovie(db,version,scope);
  store.begin(scope,revision,at,version,selected ?? publicationItems(db,family,target,version));
}

export function stagedEpisodes(db: Database, version: number) {
  if (!usesLifecycle(db)) return null;
  return db.query<{ episode: number }, [string]>(`
    SELECT i.episode_id AS episode FROM lifecycle_publications p JOIN lifecycle_tv_items i USING(item_id)
    WHERE p.version_id=? AND p.status='staged' ORDER BY i.episode_id`)
    .all("tv:" + version).map(row => row.episode);
}

export function clearPublication(db: Database, family: Family, target: number, id: number) {
  if (!usesLifecycle(db)) {
    db.run(`DELETE FROM ${family}_publications WHERE target_id=? AND version_id=?`,[target,id]);
    return;
  }
  const scope = family + ":" + target;
  const version = family + ":" + id;
  new VersionStore(db).clear(scope,version);
}

export function selectMovie(db: Database, target: number, version: number | null, revision: number, verified = false) {
  if (!usesLifecycle(db))
    return db.run("UPDATE movie_targets SET active_version_id=?,revision=revision+1 WHERE id=? AND revision=?",
      [version,target,revision]);
  const scope = "movie:" + target;
  const store = new VersionStore(db);
  if (verified || db.query("SELECT 1 FROM lifecycle_publication_intents WHERE scope=?").get(scope)) {
    if (version === null) throw new Error("Another publication is pending");
    store.promote("movie:" + version,[scope],[scope],{scope,revision});
    return {changes:1};
  }
  const changed = store.advance(scope,revision);
  if (changed.changes) {
    const item = "movie:" + target;
    const id = version === null ? null : "movie:" + version;
    if (id !== null) coverMovie(db,id,item);
    store.publish(item,id);
  }
  return changed;
}

export function promoteEpisodes(db: Database, target: number, entry: number, episodes: readonly number[],
  version: number, revision: number) {
  if (!usesLifecycle(db)) {
    if (!advanceTv(db,target,revision).changes) throw new Error("TV target changed during publication");
    for (const episode of episodes) selectEpisode(db,target,entry,episode,version);
    return;
  }
  const scope = "tv:" + target;
  const items = episodes.map(episode => scope + ":" + episode);
  new VersionStore(db).promote("tv:" + version,items,items,{scope,revision});
}

export function selectEpisode(db: Database, target: number, entry: number, episode: number, version: number, restore = false) {
  if (!usesLifecycle(db)) {
    db.run(`INSERT INTO tv_active_episodes(target_id,entry_id,episode_id,version_id) VALUES(?,?,?,?)
      ${restore ? "" : "ON CONFLICT(target_id,episode_id) DO UPDATE SET version_id=excluded.version_id"}`,
      [target,entry,episode,version]);
    return;
  }
  const item = `tv:${target}:${episode}`;
  if (restore && db.query("SELECT 1 FROM lifecycle_publications WHERE item_id=? AND status='active'").get(item))
    throw new Error("TV season selection changed");
  new VersionStore(db).publish(item,"tv:" + version);
}

export function deselectEpisode(db: Database, target: number, episode: number, version: number) {
  if (!usesLifecycle(db))
    return db.run("DELETE FROM tv_active_episodes WHERE target_id=? AND episode_id=? AND version_id=?",[target,episode,version]);
  return db.run("DELETE FROM lifecycle_publications WHERE item_id=? AND version_id=? AND status='active'",
    [`tv:${target}:${episode}`,"tv:" + version]);
}

export function clearEpisodes(db: Database, target: number, file?: string) {
  const selected = db.query<{ episode_id: number; version_id: number }, [number,string|null,string|null]>(`
    SELECT episode_id,version_id FROM tv_active_episodes a WHERE target_id=? AND (? IS NULL OR EXISTS(
      SELECT 1 FROM tv_version_file_episodes f WHERE f.file_id=? AND f.version_id=a.version_id
        AND f.episode_id=a.episode_id))`).all(target,file ?? null,file ?? null);
  for (const row of selected) deselectEpisode(db,target,row.episode_id,row.version_id);
}
