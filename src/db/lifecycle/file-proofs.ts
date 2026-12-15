import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./installation";
import { bookEdges } from "./transfer-links";

type Version = { movieVersionId: number } | { tvVersionId: number } | { bookVersionId: number };
type Scope = Version | { family: "movie" | "tv" | "book"; attempt: number } | { torrentId: number } | { managedFileId: string };

// SQLite compares booleans and numeric strings equal to integer IDs.
// Resolve the claimed identity *before* checking acquisition membership:
// an unbound but known claim must still protect that client registration.
function movieEvidence(where: string, importing: boolean) {
  return `evidence AS (
    SELECT v.id,v.acquisition_id,p.value_json AS pin,
      CASE WHEN json_valid(a.decision_json) THEN a.decision_json -> '$.publication' END AS receipt,
      a.decision_json IS NOT NULL AND NOT json_valid(a.decision_json) AS unreadable
    FROM movie_versions v LEFT JOIN ${importing ? "movie_acquisitions" : "movie_attempt_keys"} a ON a.id=v.acquisition_id
    LEFT JOIN app_state p ON p.key='release-health:movie-version-source:' || v.id
    WHERE 1 ${where}
  ), claims AS (
    SELECT e.*,t.id AS torrent_id,t.client_id,t.native_id FROM evidence e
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

// Interpret each family's import evidence at the write boundary. Never infer
// a source from the only (or most recent) transfer tried during acquisition.
function origins(family: "movie" | "tv" | "book", all = false) {
  const where = all ? "" : " AND v.id=?1";
  const insert = "INSERT INTO lifecycle_version_transfers(version_id,acquisition_id,transfer_id)";
  if (family === "book") return `${insert}
    SELECT DISTINCT s.version_id,s.acquisition_id,'torrent:' || b.torrent_id
    FROM ${all ? "manifestations" : "manifestation_keys"} v JOIN lifecycle_file_sources s ON s.version_id='book:' || v.id
    JOIN releases r ON 'book:' || r.id=+s.acquisition_id AND r.book_id=v.book_id AND r.media_type=v.kind
    JOIN ${all ? "book_torrent_bindings" : bookEdges} b ON b.release_id=r.id AND b.book_id=r.book_id
    JOIN media_torrents t ON t.id=b.torrent_id AND t.native_id=lower(r.info_hash)
    WHERE 1 ${where}`;
  if (family === "tv") return `${insert}
    SELECT 'tv:' || v.id,'tv:' || v.acquisition_id,'torrent:' || t.id
    FROM tv_versions v JOIN lifecycle_acquisition_transfers d ON d.acquisition_id='tv:' || v.acquisition_id
    JOIN media_torrents t ON t.id=substr(d.transfer_id,9) AND 'torrent:' || t.id=d.transfer_id
    WHERE json_valid(v.facts_json) ${where}
      AND json_type(v.facts_json,'$.source.ref.clientId')='text' AND v.facts_json ->> '$.source.ref.clientId'=t.client_id
      AND json_type(v.facts_json,'$.source.ref.nativeId')='text' AND v.facts_json ->> '$.source.ref.nativeId'=t.native_id
      -- One registration retains its first offer even when a later batch
      -- selects the same pack under another GUID. Require the full binding
      -- for that alias; ref-only historical records cannot establish one.
      AND (coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key)=t.offer_key OR (
        json_type(v.facts_json,'$.source.offerKey')='text'
        AND json_type(v.facts_json,'$.selectedOfferKey')='text'
        AND nullif(v.facts_json ->> '$.source.offerKey','')=v.facts_json ->> '$.selectedOfferKey'
        AND json_type(v.facts_json,'$.source.manifest.infoHash')='text'
        AND v.facts_json ->> '$.source.manifest.infoHash'=t.native_id
        AND v.facts_json ->> '$.source.location.rootId'='tv'
        AND json_type(v.facts_json,'$.source.location.relativePath')='text'
        AND CASE WHEN json_valid(t.location_json) THEN t.location_json ->> '$.rootId'='tv'
          AND nullif(t.location_json ->> '$.relativePath','')=v.facts_json ->> '$.source.location.relativePath' END
      ))
      AND coalesce(v.facts_json ->> '$.source.manifest.infoHash',t.native_id)=t.native_id`;
  return `WITH ${movieEvidence(where,all)} ${insert}
    SELECT 'movie:' || v.id,'movie:' || v.acquisition_id,'torrent:' || v.torrent_id
    FROM claims v JOIN lifecycle_acquisition_transfers d
      ON d.acquisition_id='movie:' || v.acquisition_id AND d.transfer_id='torrent:' || v.torrent_id`;
}

// Unbound historical references must not disappear from the orphan audit.
// Keep them apart from proved origins so they cannot authorize file reuse.
function holds(family: "movie" | "tv", all = false) {
  const movie = family === "movie";
  return `WITH ${movie ? movieEvidence(all ? "" : " AND v.id=?1",all) + "," : ""} refs AS (
    SELECT '${family}:' || v.id AS version_id, json_valid(v.facts_json) AS valid,
      CASE WHEN json_valid(v.facts_json) THEN v.facts_json ->> '$.source.ref.clientId' END AS client,
      CASE WHEN json_valid(v.facts_json) THEN v.facts_json ->> '$.source.ref.nativeId' END AS native
    FROM ${family}_versions v ${all ? "" : "WHERE v.id=?1"}
    ${movie ? "UNION SELECT 'movie:' || id,torrent_id IS NOT NULL,client_id,native_id FROM claims" : ""}
  )
  INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id)
    SELECT version_id,CASE WHEN valid THEN client END,CASE WHEN valid THEN native END FROM refs r WHERE NOT valid OR
      ((client IS NOT NULL OR native IS NOT NULL) AND NOT EXISTS (
        SELECT 1 FROM lifecycle_version_transfers o JOIN lifecycle_transfers t ON t.id=o.transfer_id
        WHERE o.version_id=r.version_id AND t.client_id=r.client AND t.native_id=r.native))
    ON CONFLICT(version_id) DO UPDATE SET client_id=NULL,native_id=NULL`;
}

const managedSeedRows = `
  SELECT 'torrent:' || t.id,'managed:' || f.id FROM cross_seed_file_history h
  JOIN media_torrents t ON t.id=h.torrent_id JOIN managed_content_files f ON f.id=h.source_id`;

function managedSeeds(all = false) {
  return `INSERT INTO lifecycle_seed_files(transfer_id,file_id)
    ${managedSeedRows} WHERE ${all ? "1" : "h.source_id=?1"}
    ON CONFLICT(transfer_id,file_id) WHERE acquisition_id IS NULL DO NOTHING`;
}

function seeds(all = false) {
  const where = all ? "" : " WHERE h.torrent_id=?1";
  return `INSERT INTO lifecycle_seed_files(transfer_id,file_id)
    SELECT 'torrent:' || t.id,'asset:' || f.id FROM cross_seed_file_history h
    JOIN media_torrents t ON t.id=h.torrent_id
    JOIN asset_files f ON 'book-file:' || f.id=h.source_id
      AND f.id=substr(h.source_id,length('book-file:')+1) ${where}
    UNION ${managedSeedRows} ${where}`;
}

// Only materialize an offer after proving a version's exact registration.
// The original torrent offer remains the fallback for older ref-only facts.
function captureReleases(db: Database, version?: string, importing = false) {
  const where = version === undefined ? "" : "AND o.version_id=?1";
  // The offline importer runs before numeric catalog IDs have indexed
  // lifecycle keys. Build those joins once, not per file or registration.
  const keys = importing ? `WITH
    torrent_keys AS MATERIALIZED (SELECT 'torrent:' || id AS transfer_id,offer_key FROM media_torrents),
    tv_version_keys AS MATERIALIZED (SELECT 'tv:' || id AS version_id,facts_json FROM tv_versions)` : "";
  db.run(`
    ${keys}
    INSERT INTO lifecycle_version_releases(version_id,acquisition_id,release_id)
    SELECT o.version_id,o.acquisition_id,r.release_id
    FROM lifecycle_version_transfers o
    JOIN torrent_keys t ON o.transfer_id=t.transfer_id
    LEFT JOIN tv_version_keys v ON o.version_id=v.version_id
    JOIN lifecycle_acquisition_releases r ON r.acquisition_id=o.acquisition_id
      AND r.release_id=CASE WHEN o.acquisition_id GLOB 'book:*' THEN o.acquisition_id
        WHEN v.version_id IS NULL THEN 'offer:' || t.offer_key
        WHEN json_valid(v.facts_json) THEN 'offer:' || coalesce(v.facts_json ->> '$.source.offerKey',t.offer_key) END
    WHERE 1 ${where}
    ON CONFLICT(version_id,acquisition_id) DO NOTHING`, version === undefined ? [] : [version]);
}

export function importTransferFiles(db: Database) {
  db.exec("CREATE INDEX IF NOT EXISTS cross_seed_files_by_torrent ON cross_seed_file_history(torrent_id,source_id)");
  for (const family of ["book","movie","tv"] as const) db.exec(origins(family,true));
  captureReleases(db, undefined, true);
  for (const family of ["movie","tv"] as const) db.exec(holds(family,true));
  db.exec(seeds(true));
}

/** Run inside the shared-install upgrade, before advancing its revision. */
export function backfillFileProofs(db: Database) {
  if (!db.inTransaction) throw new Error("Backfilling file proofs requires a transaction");
  db.exec(managedSeeds(true));
  captureReleases(db);
  // Recheck only held TV references with a matching registration. Do not
  // clear unknown holds or replace an existing source during the upgrade.
  const held = db.query<{ id: number }, []>(`
    SELECT v.id FROM lifecycle_origin_holds h JOIN tv_version_keys v USING(version_id)
    JOIN media_torrents t ON t.client_id=h.client_id AND t.native_id=h.native_id
    WHERE NOT EXISTS (SELECT 1 FROM lifecycle_version_transfers o WHERE o.version_id=h.version_id)
      AND CASE WHEN json_valid(v.facts_json) THEN
        v.facts_json ->> '$.source.ref.clientId'=h.client_id
        AND v.facts_json ->> '$.source.ref.nativeId'=h.native_id
        AND v.facts_json ->> '$.source.offerKey'<>t.offer_key END`).all();
  for (const { id } of held) recordSource(db,"tv",id);
}

export function refreshProofs(db: Database, scope: Scope): void {
  if (!usesLifecycle(db)) return;
  if (!db.inTransaction) throw new Error("Refreshing file proofs requires a transaction");
  if ("managedFileId" in scope) {
    // A sealed pack member can supply a seed before the library adopts it.
    db.query(managedSeeds()).run(scope.managedFileId);
    return;
  }
  if ("torrentId" in scope) {
    // An optimistic seed may disappear while the same registration remains
    // an exact source. Neither role can erase or manufacture the other.
    db.run("DELETE FROM lifecycle_seed_files WHERE transfer_id=? AND acquisition_id IS NULL",["torrent:" + scope.torrentId]);
    db.query(seeds()).run(scope.torrentId);
    return;
  }
  if ("attempt" in scope) {
    // Recovery can bind an import after its version has already been saved.
    // Limit revalidation to that attempt, not all versions sharing its files.
    const table = scope.family === "book" ? "manifestation_keys" : scope.family + "_version_keys";
    const versions = db.query<{ id: number }, [string]>(`SELECT DISTINCT k.id FROM lifecycle_file_sources s
      JOIN ${table} k ON k.version_id=s.version_id WHERE s.acquisition_id=?`).all(scope.family + ":" + scope.attempt);
    for (const version of versions) recordSource(db,scope.family,version.id);
    return;
  }
  const [family,id] = "movieVersionId" in scope ? ["movie",scope.movieVersionId] as const
    : "tvVersionId" in scope ? ["tv",scope.tvVersionId] as const : ["book",scope.bookVersionId] as const;
  recordSource(db,family,id);
}

function recordSource(db: Database, family: "book" | "tv" | "movie", id: number) {
  db.run("DELETE FROM lifecycle_version_transfers WHERE version_id=?",[family + ":" + id]);
  db.query(origins(family)).run(id);
  captureReleases(db, family + ":" + id);
  if (family !== "book") {
    db.run("DELETE FROM lifecycle_origin_holds WHERE version_id=?",[family + ":" + id]);
    db.query(holds(family)).run(id);
  }
}
