import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import { ReleaseStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";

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

export function reserveRelease(db: Database, offerKey: string, acquisition?:string) {
  if (!offerKey) return;
  const store = new ReleaseStore(db);
  const id = "offer:" + offerKey;
  store.reserve(id);
  if (acquisition) store.attach(acquisition,id);
}

export function recordTvRejectionRelease(db: Database, acquisitionId: number, offerKey: string) {

  reserveRelease(db,offerKey,"tv:"+acquisitionId);
}

// Re-read only the attempts linked to this key. 'unknown' may mean no
// provider or conflicting providers; a retry must not break a tie.
function refreshProvider(db: Database, store: ReleaseStore, id: string) {
  const row = typedGet(db, sql<{provider:string}>`WITH linked AS (
      SELECT acquisition_id FROM lifecycle_acquisition_releases WHERE release_id=${id}
    ), movie_decisions(acquisition_id,body) AS (
      SELECT x.acquisition_id,m.decision_json FROM linked x
      JOIN lifecycle_acquisitions m ON m.id=x.acquisition_id AND m.id GLOB 'movie:*'
    ), tv_facts(acquisition_id,body) AS (
      SELECT x.acquisition_id,v.facts_json FROM linked x
      JOIN lifecycle_versions version ON version.acquisition_id=x.acquisition_id
      JOIN tv_version_keys v ON v.version_id=version.id
      WHERE version.acquisition_id GLOB 'tv:*'
    ), evidence AS (${sql.raw(movieEvidence)} UNION ALL ${sql.raw(tvEvidence)})
    SELECT ${sql.raw(supportedProvider)} AS provider FROM evidence WHERE 'offer:' || key=${id}`)!;
  store.updateProvider(id,row.provider);
}

export function recordDecisionReleases(db: Database, kind: "movie" | "tv", id: number, decisionJson: string) {
  if (kind !== "movie") return;
  const store = new ReleaseStore(db);
  const acquisition = "movie:" + id;
  const keys = typedAll(db, sql<{ key: string }>`
    WITH movie_decisions(acquisition_id,body) AS (VALUES(${acquisition},${decisionJson})), evidence AS (${sql.raw(movieEvidence)})
    SELECT DISTINCT key FROM evidence WHERE key IS NOT NULL`);
  for (const { key } of keys) reserveRelease(db,key,acquisition);

  // A replacement decision can retract a selection, but not an actual download.
  const links = typedAll(db, dbSql.selectFrom("lifecycle_acquisition_releases").select("release_id")
    .where("acquisition_id", "=", acquisition).where(sql<boolean>`release_id GLOB 'offer:*'`));
  for (const { release_id } of links) {
    if (!keys.some(({ key }) => release_id === "offer:" + key)) {
      const reservation = typedGet(db, sql<{bound:number|null}>`SELECT max(x.acquisition_id=${acquisition}) AS bound
        FROM lifecycle_transfers t LEFT JOIN lifecycle_acquisition_transfers x ON t.id=x.transfer_id
        WHERE 'offer:' || t.offer_key=${release_id} GROUP BY t.offer_key`);
      if (!reservation?.bound) store.retractSelection(acquisition,release_id,!!reservation);
    }
    refreshProvider(db, store, release_id);
  }
}

export function recordTvVersionReleases(db: Database, acquisitionId: number, factsJson: string) {

  const store = new ReleaseStore(db);
  const acquisition = "tv:" + acquisitionId;
  const keys = typedAll(db, sql<{ key: string }>`
    WITH tv_facts(acquisition_id,body) AS (VALUES(${acquisition},${factsJson})), evidence AS (${sql.raw(tvEvidence)})
    SELECT DISTINCT key FROM evidence WHERE key IS NOT NULL`);
  for (const { key } of keys) {
    reserveRelease(db,key,acquisition);
    refreshProvider(db, store, "offer:" + key);
  }
}
