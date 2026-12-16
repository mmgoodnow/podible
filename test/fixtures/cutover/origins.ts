import type { Database } from "bun:sqlite";

import { tvIdentity } from "../../../src/db/lifecycle/file-proofs";

// SQLite compares booleans and numeric strings equal to integer IDs.
// Resolve the claimed identity *before* checking acquisition membership:
// an unbound but known claim must still protect that client registration.
function movieEvidence() {
  return `evidence AS (
    SELECT v.version_id AS id,v.acquisition_id,p.value_json AS pin,
      CASE WHEN json_valid(a.decision_json) THEN a.decision_json -> '$.publication' END AS receipt,
      a.decision_json IS NOT NULL AND NOT json_valid(a.decision_json) AS unreadable
    FROM (SELECT id AS version_id,acquisition_id,created_at FROM movie_versions) v
    LEFT JOIN movie_acquisitions a ON a.id=v.acquisition_id
    LEFT JOIN app_state p ON p.key='release-health:movie-version-source:' || v.version_id
  ), claims AS (
    SELECT e.*,t.id AS torrent_id,t.client_id,t.native_id,t.offer_key FROM evidence e
    LEFT JOIN media_torrents t ON t.id=CASE WHEN pin IS NOT NULL THEN
      CASE WHEN json_valid(pin) THEN pin ->> '$.id' END ELSE receipt ->> '$.downloadId' END
    AND t.id BETWEEN 1 AND 9007199254740991
    AND CASE WHEN pin IS NOT NULL THEN CASE WHEN json_valid(pin) THEN
      json_type(pin,'$.id')='integer' AND (SELECT count(*) FROM json_each(pin))=4
      AND json_type(pin,'$.clientId')='text' AND pin ->> '$.clientId'=t.client_id AND t.client_id<>''
      AND json_type(pin,'$.nativeId')='text' AND pin ->> '$.nativeId'=t.native_id AND t.native_id<>''
      AND json_type(pin,'$.offerKey')='text' AND pin ->> '$.offerKey'=t.offer_key END
    ELSE json_type(receipt,'$.downloadId')='integer'
      AND json_type(receipt,'$.versionId')='integer' AND receipt ->> '$.versionId'=e.id
      AND json_type(receipt,'$.acquisitionId')='integer' AND receipt ->> '$.acquisitionId'=e.acquisition_id
      AND (json_type(receipt,'$.offerKey') IS NULL OR
        (json_type(receipt,'$.offerKey')='text' AND receipt ->> '$.offerKey'=t.offer_key))
    END WHERE pin IS NOT NULL OR receipt IS NOT NULL OR unreadable
  )`;
}

// Historical import only. Never infer a source from the last transfer tried.
function origins(family: "movie" | "tv" | "book") {
  const insert = "INSERT INTO lifecycle_version_transfers(version_id,acquisition_id,transfer_id)";
  if (family === "book") return `${insert}
    SELECT DISTINCT s.version_id,s.acquisition_id,'torrent:' || b.torrent_id
    FROM manifestations v JOIN lifecycle_file_sources s ON s.version_id='book:' || v.id
    JOIN releases r ON 'book:' || r.id=+s.acquisition_id AND r.book_id=v.book_id AND r.media_type=v.kind
    JOIN book_torrent_bindings b ON b.release_id=r.id AND b.book_id=r.book_id
    JOIN lifecycle_transfers t ON t.id='torrent:' || b.torrent_id AND t.native_id=lower(r.info_hash)`;
  if (family === "tv") return `${insert}
    SELECT h.id,h.acquisition_id,d.transfer_id
    FROM tv_versions v
    JOIN lifecycle_versions h ON h.id='tv:' || v.id
    JOIN lifecycle_acquisition_transfers d ON d.acquisition_id=h.acquisition_id
    JOIN media_torrents t ON t.id=substr(d.transfer_id,9) AND 'torrent:' || t.id=d.transfer_id
    WHERE json_valid(v.facts_json) AND h.acquisition_id GLOB 'tv:*'
      AND ${tvIdentity}`;
  return `WITH ${movieEvidence()} ${insert}
    SELECT 'movie:' || v.id,'movie:' || v.acquisition_id,'torrent:' || v.torrent_id
    FROM claims v JOIN lifecycle_acquisition_transfers d
      ON d.acquisition_id='movie:' || v.acquisition_id AND d.transfer_id='torrent:' || v.torrent_id`;
}

// Unbound historical references must not disappear from the orphan audit.
// Keep them apart from proved origins so they cannot authorize file reuse.
function holds(family: "movie" | "tv") {
  const movie = family === "movie";
  return `WITH ${movie ? movieEvidence() + "," : ""} refs AS (
    SELECT '${family}:' || v.id AS version_id, json_valid(v.facts_json) AS valid,
      CASE WHEN json_valid(v.facts_json) THEN v.facts_json ->> '$.source.ref.clientId' END AS client,
      CASE WHEN json_valid(v.facts_json) THEN v.facts_json ->> '$.source.ref.nativeId' END AS native
    FROM ${family}_versions v
    ${movie ? "UNION SELECT 'movie:' || id,torrent_id IS NOT NULL,client_id,native_id FROM claims" : ""}
  )
  INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id)
    SELECT version_id,CASE WHEN valid THEN client END,CASE WHEN valid THEN native END FROM refs r WHERE NOT valid OR
      ((client IS NOT NULL OR native IS NOT NULL) AND NOT EXISTS (
        SELECT 1 FROM lifecycle_version_transfers o JOIN lifecycle_transfers t ON t.id=o.transfer_id
        WHERE o.version_id=r.version_id AND t.client_id=r.client AND t.native_id=r.native))
    ON CONFLICT(version_id) DO UPDATE SET client_id=NULL,native_id=NULL`;
}

// Only materialize an offer after proving a version's exact registration.
// The original torrent offer remains the fallback for older ref-only facts.
function captureReleases(db: Database) {
  // The offline importer runs before numeric catalog IDs have indexed
  // lifecycle keys. Build those joins once, not per file or registration.
  db.exec(`WITH
    torrent_keys AS MATERIALIZED (SELECT 'torrent:' || id AS transfer_id,offer_key FROM media_torrents),
    tv_version_keys AS MATERIALIZED (SELECT 'tv:' || id AS version_id,facts_json FROM tv_versions)
    INSERT INTO lifecycle_version_releases(version_id,acquisition_id,release_id)
    SELECT o.version_id,o.acquisition_id,r.release_id
    FROM lifecycle_version_transfers o
    JOIN torrent_keys t ON o.transfer_id=t.transfer_id
    LEFT JOIN tv_version_keys v ON o.version_id=v.version_id
    JOIN lifecycle_acquisition_releases r ON r.acquisition_id=o.acquisition_id
      AND r.release_id=CASE WHEN o.acquisition_id GLOB 'book:*' THEN o.acquisition_id
        WHEN v.version_id IS NULL THEN 'offer:' || t.offer_key
        WHEN json_valid(v.facts_json) THEN 'offer:' || coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key) END
    WHERE 1
    ON CONFLICT(version_id,acquisition_id,part) DO NOTHING`);
}

export function importTransferFiles(db: Database) {
  for (const family of ["book","movie","tv"] as const) db.exec(origins(family));
  captureReleases(db);
  for (const family of ["movie","tv"] as const) db.exec(holds(family));
  importPendingSources(db);
  importSeedFiles(db);
}

// Freeze only verifiable unbound claims during conversion. A known client
// identity alone blocks retirement but never authorizes a later attachment.
function importPendingSources(db: Database) {
  if (!db.inTransaction) throw new Error("Source conversion requires a transaction");
  if (!db.query("SELECT 1 FROM lifecycle_origin_holds WHERE client_id IS NOT NULL AND native_id IS NOT NULL").get()) return;
  db.exec(`WITH ${movieEvidence()}, candidates AS (
    SELECT 'movie:' || c.id AS version_id,c.torrent_id AS id,c.client_id,c.native_id,c.offer_key
    FROM claims c WHERE c.torrent_id IS NOT NULL
    UNION ALL
    SELECT 'tv:' || v.id,t.id,t.client_id,t.native_id,coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key)
    FROM tv_versions v
    JOIN lifecycle_origin_holds held ON held.version_id='tv:' || v.id
    JOIN media_torrents t ON t.client_id=held.client_id AND t.native_id=held.native_id
    WHERE CASE WHEN json_valid(v.facts_json) THEN ${tvIdentity} END
  )
  UPDATE lifecycle_origin_holds AS h SET expected_transfer='torrent:' || c.id,expected_release='offer:' || c.offer_key
    FROM candidates c JOIN lifecycle_versions v ON v.id=c.version_id
    WHERE h.version_id=c.version_id AND h.client_id=c.client_id AND h.native_id=c.native_id
      AND c.offer_key<>'' AND h.expected_transfer IS NULL AND h.expected_release IS NULL
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_transfers o WHERE o.version_id=c.version_id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers d
        WHERE d.acquisition_id=v.acquisition_id AND d.transfer_id='torrent:' || c.id)`);
}

// The legacy key has a reserved prefix for numeric asset IDs. Compare
// namespaced strings, never CAST: book-file:09 must not authorize asset:9.
function importSeedFiles(db: Database) {
  if (!db.inTransaction) throw new Error("Seed conversion requires a transaction");
  // The previous worker erased feed rows as soon as a mismatch was
  // detected, before asking the client to stop. Also protect registrations
  // still waiting for their first observation. Neither earns a feed ordinal.
  db.exec(`WITH active AS MATERIALIZED (
    SELECT value_json AS body FROM app_state
    WHERE key GLOB 'cross-seed:optimistic:*' AND CASE WHEN json_valid(value_json) THEN
      value_json ->> '$.status' IN ('monitoring','removing')
      AND key='cross-seed:optimistic:' || (value_json ->> '$.operationId')
      AND value_json ->> '$.plan.id'=value_json ->> '$.planId'
      AND value_json ->> '$.plan.candidate.identity.v1'=value_json ->> '$.ref.nativeId'
      AND json_type(value_json,'$.torrentId')='integer' END
  ), evidence(source_id,torrent_id,operation_id,seeded_at) AS (
    SELECT source_id,torrent_id,operation_id,seeded_at FROM cross_seed_file_history
    UNION ALL
    SELECT DISTINCT member.value ->> '$.source.id',body ->> '$.torrentId',body ->> '$.operationId',NULL
    FROM active JOIN lifecycle_transfers t ON t.id='torrent:' || (body ->> '$.torrentId')
      AND t.client_id=body ->> '$.ref.clientId' AND t.native_id=body ->> '$.ref.nativeId'
    CROSS JOIN json_each(body,'$.plan.files') member
    WHERE member.type='object' AND member.value ->> '$.role'='content' AND json_type(member.value,'$.source.id')='text'
      AND NOT EXISTS (SELECT 1 FROM cross_seed_file_history h
        WHERE h.source_id=member.value ->> '$.source.id' AND h.torrent_id=body ->> '$.torrentId')
  ), claims AS (
    SELECT *,CASE WHEN source_id GLOB 'book-file:*' THEN 'asset:' || substr(source_id,11)
      ELSE 'managed:' || source_id END AS inventory_id FROM evidence
  )
  INSERT INTO lifecycle_seed_files(transfer_id,file_id,operation_id,seeded_at,source_key,registration_no,pending_file)
    SELECT t.id,f.id,c.operation_id,c.seeded_at,c.source_id,c.torrent_id,
      CASE WHEN t.id IS NOT NULL AND f.id IS NULL AND c.inventory_id GLOB 'managed:?*' THEN c.inventory_id END
    FROM claims c LEFT JOIN lifecycle_transfers t ON t.id='torrent:' || c.torrent_id
    LEFT JOIN lifecycle_files f ON t.id IS NOT NULL AND f.id=c.inventory_id`);
  const old = "SELECT source_id,torrent_id,operation_id,seeded_at FROM cross_seed_file_history";
  const current = "SELECT source_key,registration_no,operation_id,seeded_at FROM lifecycle_seed_files WHERE seeded_at IS NOT NULL";
  if (db.query(old + " EXCEPT " + current + " LIMIT 1").get() ||
      db.query(current + " EXCEPT " + old + " LIMIT 1").get())
    throw new Error("Seed history conversion mismatch");
}
