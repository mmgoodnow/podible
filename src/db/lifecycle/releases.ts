import { ReleaseStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./installation";

// SQLite's ->> also returns text for arrays and objects. Only JSON strings
// identify offers or providers, and historical JSON may be malformed.
function field(path: string) {
  return `CASE WHEN json_type(body,'$.${path}')='text' THEN nullif(body ->> '$.${path}','') END`;
}

// Used both for the bulk import and for individual writes. Feed lists and
// TV search decisions are not evidence of a selected offer key.
const selected = field("selection.offerKey");
export const movieEvidence = `
  SELECT acquisition_id,${selected} AS key,
    CASE WHEN ${field("manualOffer.key")}=${selected} THEN ${field("manualOffer.provider")} END AS provider
  FROM movie_decisions WHERE json_valid(body)
  UNION ALL
  SELECT acquisition_id,${field("publication.offerKey")},NULL
  FROM movie_decisions WHERE json_valid(body)`;
export const tvEvidence = `
  SELECT acquisition_id,${field("source.offerKey")} AS key,${field("source.provider")} AS provider
  FROM tv_facts WHERE json_valid(body)
  UNION ALL
  SELECT acquisition_id,${field("selectedOfferKey")},${field("provider")}
  FROM tv_facts WHERE json_valid(body)`;
export const supportedProvider = "CASE WHEN count(DISTINCT provider)=1 THEN min(provider) ELSE 'unknown' END";

export function reserveRelease(db: Database, offerKey: string) {
  if (!usesLifecycle(db) || !offerKey) return;
  new ReleaseStore(db).reserve("offer:" + offerKey);
}

function attachOffer(store: ReleaseStore, acquisition: string, key: string) {
  if (!key) return;
  const id = "offer:" + key;
  store.reserve(id);
  store.attach(acquisition, id);
}

export function bindRelease(db: Database, family: "movie" | "tv" | "book", attemptId: number, torrentId: number) {
  if (!usesLifecycle(db)) return;
  const store = new ReleaseStore(db);
  const acquisition = family + ":" + attemptId;
  const row = db.query<{ offer_key: string }, [string, number]>(`
    SELECT t.offer_key FROM torrent_keys t JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.transfer_id
    WHERE x.acquisition_id=? AND t.id=?`).get(acquisition, torrentId);
  if (!row) throw new Error("Missing release transfer binding");
  attachOffer(store, acquisition, row.offer_key);
}

export function recordTvRejectionRelease(db: Database, acquisitionId: number, offerKey: string) {
  if (!usesLifecycle(db)) return;
  attachOffer(new ReleaseStore(db), "tv:" + acquisitionId, offerKey);
}

// Re-read only the attempts linked to this key. 'unknown' may mean no
// provider or conflicting providers; a retry must not break a tie.
function refreshProvider(db: Database, id: string) {
  db.run(`WITH linked AS (
      SELECT acquisition_id FROM lifecycle_acquisition_releases WHERE release_id=?1
    ), movie_decisions(acquisition_id,body) AS (
      SELECT x.acquisition_id,m.decision_json FROM linked x
      JOIN movie_attempt_keys m ON 'movie:' || m.id=+x.acquisition_id
    ), tv_facts(acquisition_id,body) AS (
      SELECT x.acquisition_id,v.facts_json FROM linked x
      JOIN lifecycle_versions version ON version.acquisition_id=x.acquisition_id
      JOIN tv_version_keys v ON v.version_id=version.id
      WHERE version.acquisition_id GLOB 'tv:*'
    ), evidence AS (${movieEvidence} UNION ALL ${tvEvidence})
    UPDATE lifecycle_releases SET provider=(
      SELECT ${supportedProvider} FROM evidence WHERE 'offer:' || key=?1
    ) WHERE id=?1`, [id]);
}

export function recordDecisionReleases(db: Database, kind: "movie" | "tv", id: number, decisionJson: string) {
  if (!usesLifecycle(db) || kind !== "movie") return;
  const store = new ReleaseStore(db);
  const acquisition = "movie:" + id;
  const keys = db.query<{ key: string }, [string,string]>(`
    WITH movie_decisions(acquisition_id,body) AS (VALUES(?,?)), evidence AS (${movieEvidence})
    SELECT DISTINCT key FROM evidence WHERE key IS NOT NULL`).all(acquisition, decisionJson);
  for (const { key } of keys) attachOffer(store, acquisition, key);

  // A replacement decision can retract a selection, but not an actual download.
  const links = db.query<{ release_id: string }, [string]>(`
    SELECT release_id FROM lifecycle_acquisition_releases
    WHERE acquisition_id=? AND release_id GLOB 'offer:*'`).all(acquisition);
  for (const { release_id } of links) {
    if (!keys.some(({ key }) => release_id === "offer:" + key)) {
      db.run(`DELETE FROM lifecycle_acquisition_releases WHERE acquisition_id=?1 AND release_id=?2
        AND NOT EXISTS (SELECT 1 FROM lifecycle_version_releases WHERE acquisition_id=?1 AND release_id=?2)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers x JOIN torrent_keys t ON t.transfer_id=x.transfer_id
          WHERE x.acquisition_id=?1 AND 'offer:' || t.offer_key=?2)`, [acquisition, release_id]);
      db.run(`DELETE FROM lifecycle_releases WHERE id=?1
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_releases WHERE release_id=?1)
        AND NOT EXISTS (SELECT 1 FROM torrent_keys WHERE 'offer:' || offer_key=?1)`, [release_id]);
    }
    refreshProvider(db, release_id);
  }
}

export function recordTvVersionReleases(db: Database, acquisitionId: number, factsJson: string) {
  if (!usesLifecycle(db)) return;
  const store = new ReleaseStore(db);
  const acquisition = "tv:" + acquisitionId;
  const keys = db.query<{ key: string }, [string,string]>(`
    WITH tv_facts(acquisition_id,body) AS (VALUES(?,?)), evidence AS (${tvEvidence})
    SELECT DISTINCT key FROM evidence WHERE key IS NOT NULL`).all(acquisition, factsJson);
  for (const { key } of keys) {
    attachOffer(store, acquisition, key);
    refreshProvider(db, "offer:" + key);
  }
}

export function removeBookReleases(db: Database, bookId: number) {
  if (!usesLifecycle(db)) return;
  if (!db.inTransaction) throw new Error("Removing book releases requires a transaction");
  const attempts = "SELECT 'book:' || id FROM book_offers WHERE book_id=?";
  db.run(`DELETE FROM lifecycle_acquisition_releases WHERE acquisition_id IN (${attempts})`, [bookId]);
  // Torrent reservations can outlive their owner, even with no other links.
  db.run(`DELETE FROM lifecycle_releases WHERE id IN (${attempts})`, [bookId]);
}
