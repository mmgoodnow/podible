import type { Database } from "bun:sqlite";
import { publicationSql } from "../../../src/db/lifecycle/publication-reads";
import { publisherExecution } from "../../../src/db/lifecycle/publications";
import { versionHistory } from "../../../src/db/lifecycle/video-versions";
import { videoHistory } from "../../../src/db/lifecycle/video-attempts";

type Family = "movie" | "tv";

// Only historical writers lack an explicit link to the active selection.
// Do not reuse this inference on a shared library after the upgrade.
function oldPublisherEvidence(family: "movie" | "tv") {
  return family === "tv" ? "a.id=v.acquisition_id" : `(a.id=v.acquisition_id OR
    CASE WHEN json_valid(a.decision_json) THEN
      json_type(a.decision_json,'$.reusedVersionId')='integer'
      AND json_extract(a.decision_json,'$.reusedVersionId')=v.version_id
      AND NOT EXISTS (SELECT 1 FROM json_each(a.decision_json)
        WHERE key IN ('adding','transfer','publication','manualOffer','feedOffers'))
    END)`;
}

// A version can be reused by a different policy. Its original download
// is not the job publishing it there. Only old intents lack this binding.
function previousPublisher(db: Database, family: Family, target: number, version: number, converted: boolean, active = false) {
  const table = converted ? videoHistory(db,family).attempts : family + "_acquisitions";
  const rows = db.query<{id:number},[number,number]>(`
    SELECT a.id FROM ${table} a JOIN ${converted ? versionHistory(family) : `(SELECT id AS version_id,acquisition_id,created_at FROM ${family}_versions)`} v ON v.version_id=?1
    WHERE a.target_id=?2 AND ${oldPublisherEvidence(family)}`).all(version,target);
  if (rows.length < 2) return rows[0]?.id ?? null;
  if (active) return "ambiguous";
  // A cancelled reuse can be followed by another attempt at the very same
  // version. Don't prefer an attempt just because it has the largest ID.
  let owner: number | null = null;
  for (const {id} of rows) {
    const live = publisherExecution(db,family,id);
    if (live === null || (live && owner !== null)) return "ambiguous";
    if (live) owner = id;
  }
  return owner;
}

// Only resume old, unacknowledged promotions, including retryable cleanup
// failures. An archived job or a second matching attempt is not proof.
export function bindActivePublishers(db: Database) {
  const {movies,episodes} = publicationSql();
  for (const family of ["movie","tv"] as const) {
    const selected = family === "movie"
      ? `SELECT id AS target_id,active_version_id AS version_id FROM ${movies}`
      : `SELECT target_id,version_id FROM ${episodes}`;
    const rows = db.query<{id:number; target_id:number; version_id:number},[]>(`
      SELECT DISTINCT k.id,k.target_id,s.version_id FROM operations o
      JOIN job_executions e ON e.run_id=o.id JOIN jobs j ON j.id=e.job_id
      JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
      JOIN ${family}_attempt_keys k ON a.id='${family}:' || k.id
      JOIN (${selected}) s ON s.target_id=k.target_id
      WHERE j.type='${family}_acquire' AND o.status IN ('ready','running','waiting','failed')
        AND a.status='finished' AND s.version_id IS NOT NULL`).all();
    for (const {id,target_id:target,version_id:version} of rows) {
      if (previousPublisher(db,family,target,version,true,true) !== id || publisherExecution(db,family,id) === null)
        continue;
      db.run(`UPDATE lifecycle_publications SET publisher_id=?
        WHERE status='active' AND publisher_id IS NULL AND version_id=?
          AND ${family === "movie" ? "item_id='movie:' || ?" : "item_id IN (SELECT item_id FROM lifecycle_tv_items WHERE target_id=?)"}`,
        [family + ":" + id,family + ":" + version,target]);
    }
  }
}

export function bindPublishers(db: Database) {
  for (const family of ["movie","tv"] as const) {
    const rows = db.query<{target:number; version:number},[]>(`SELECT target_id AS target,version_id AS version FROM ${family}_publications`).all();
    for (const {target,version} of rows) {
      const owner = previousPublisher(db,family,target,version,false);
      if (typeof owner === "number") db.run("UPDATE lifecycle_publication_intents SET publisher_id=? WHERE scope=?",
        [family + ":" + owner,family + ":" + target]);
    }
  }
}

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
