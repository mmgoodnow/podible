import { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { copyFileSync, constants, existsSync, linkSync, mkdtempSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { z } from "zod";
import { installImports, destinationSchema, sourcePairSchema, installTransferFiles, installVersionOrigins } from "@podible/lifecycle/schema";
import { installCheckpoints, migrateCheckpoints } from "@podible/lifecycle/schema";
import { revision, requireCurrentInstallation, upgradeInventory } from "../src/db/lifecycle/installation";
import { PENDING_EDITION_SCORE } from "../src/library/asset-selection";
import { assignDestination, splitDestination, type writerDestination } from "../src/db/lifecycle/writer-destinations";
import { initializeApplication } from "../src/db";
import { tvRetentionPlanSchema, tvSeasonKey } from "../src/media/tv-retention-types";

type Writer = Parameters<typeof writerDestination>[1];
type Destination = Parameters<typeof assignDestination>[2];

const standalone = z.union([z.object({basePath:z.string().min(1)}),
  z.object({selectedPaths:z.array(z.string().min(1)).nonempty()})]);

// Old commands don't distinguish a lost placement from "choose a new
// edition". Require independent evidence before carrying either right over.
function previousAssignments(db:Database) {
  const occupied = db.query(`SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=?1
    UNION ALL SELECT 1 FROM lifecycle_job_handoffs WHERE job_id=?1
    UNION ALL SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id='book:'||?2`);
  const slot = db.query(`SELECT 1 FROM manifestation_keys m JOIN lifecycle_versions v ON v.id=m.version_id
    JOIN jobs j ON j.id=?1
    LEFT JOIN lifecycle_choices c ON c.version_id=v.id
    LEFT JOIN lifecycle_choice_parts p ON p.choice_id=c.id AND p.position=?3
    WHERE m.id=?2 AND (c.id IS NULL OR (p.writer_job_id=j.id AND p.release_id=j.acquisition_id
      AND EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers x
        WHERE x.acquisition_id=j.acquisition_id AND x.transfer_id=p.transfer_id)))
    AND NOT EXISTS (SELECT 1 FROM lifecycle_choice_parts other WHERE other.writer_job_id=j.id
      AND (other.choice_id IS NOT c.id OR other.position<>?3))
    AND (c.id IS NOT NULL OR v.coordinator_id IS NULL OR EXISTS (
      SELECT 1 FROM lifecycle_job_handoffs h JOIN jobs parent ON parent.id=h.previous_job_id
      WHERE h.job_id=j.id AND parent.acquisition_id=v.coordinator_id))
    AND ((m.preferred_score=?4 AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE version_id=v.id)
      AND NOT EXISTS (SELECT 1 FROM assets WHERE manifestation_id=m.id AND sequence_in_manifestation=?3))
      OR EXISTS (SELECT 1 FROM book_import_outputs o JOIN assets a ON a.id=o.asset_id
        WHERE o.job_id=j.id AND a.manifestation_id=m.id AND a.sequence_in_manifestation=?3
          AND a.source_release_id=j.release_id))`);
  const claims = db.query<{key:string;value_json:string},[number]>(`SELECT key,value_json FROM app_state
    WHERE key IN ('book-quality-upgrade:'||?1,'book-quality-repair:'||?1)
      OR (key GLOB 'book-audio-edition-request:*' AND CASE WHEN json_valid(value_json)
        THEN value_json ->> '$.candidate.id'=?1 END)`);
  return (job:Writer, input:Destination, raw:unknown) => {
    const {manifestationId:id,sequenceInManifestation:index,audioEditionRequestId:audio,repairReviewJobId:repair} = input;
    if (!id) return job.type==="import" && (input.userReportedIssue ||
      (standalone.safeParse(raw).success && !occupied.get(job.id,job.release_id)));
    if (index == null || !slot.get(job.id,id,index,PENDING_EDITION_SCORE)) return false;
    const evidence = claims.all(id);
    if (!evidence.length) return !audio && !repair && !!db.query(
      "SELECT 1 FROM lifecycle_choice_parts WHERE writer_job_id=?").get(job.id);
    if (evidence.length !== 1) return false;
    const {key,value_json} = evidence[0]!;
    let state;
    try { state = JSON.parse(value_json); } catch { return false; }
    if (state?.bookId !== job.book_id) return false;
    if (audio) {
      const part = state.candidate?.parts?.[index];
      return key==="book-audio-edition-request:"+audio && index<state.candidate.count &&
        part?.releaseId===job.release_id && (part.importJobId ?? part.downloadJobId)===job.id;
    }
    return key===(repair ? "book-quality-repair:" : "book-quality-upgrade:")+id &&
      state.candidateId===id && state.reviewJobId===repair && index<state.parts;
  };
}

// Read legacy instructions once, never on a subsequent startup. An
// unverifiable instruction must not become permission to allocate a version.
export function importDestinations(db:Database) {
  const proven = previousAssignments(db);
  const rows = db.query<Writer,[]>(`SELECT id,type,book_id,release_id,payload_json FROM jobs
    WHERE type IN ('download','import') AND release_id IS NOT NULL`);
  for (const job of rows.iterate()) {
    let raw:unknown;
    try { raw = JSON.parse(job.payload_json ?? "{}"); } catch { continue; }
    let input;
    try { input = splitDestination(raw).grant; } catch { continue; }
    if (proven(job,input,raw)) assignDestination(db,job.id,input);
  }
}

const cutoverRevision = 31;
function installedRevision(db: Database) {
  const rows = db.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  const value = rows[0]?.revision;
  if (rows.length !== 1 || !value || value < cutoverRevision || value > revision || !Number.isSafeInteger(value))
    throw new Error("Unsupported lifecycle installation");
  const required = ["operation_cutover","lifecycle_requests","lifecycle_job_handoffs","book_import_outputs",
    "lifecycle_choices","lifecycle_choice_parts","lifecycle_choice_recovery"];
  const tables = new Set(db.query<{name:string},[]>("SELECT name FROM sqlite_schema WHERE type='table'").all().map(row => row.name));
  if (!required.every(name => tables.has(name)) || tables.has("lifecycle_writer_destinations") !== (value !== cutoverRevision)
      || tables.has("lifecycle_source_pairs") !== (value >= 34))
    throw new Error("Incomplete lifecycle installation");
  return value;
}

// Only import exact associations: a registration's original offer, the
// book it was bound to, or a pinned version (including proven offer aliases).
// A list of releases and a list of transfers are not a matching.
export function importSourcePairs(db:Database) {
  if (!db.inTransaction) throw new Error("Source import requires a transaction");
  db.exec(`INSERT INTO lifecycle_source_pairs
    SELECT x.acquisition_id,x.transfer_id,r.release_id
    FROM lifecycle_acquisition_transfers x
    JOIN torrent_keys k USING(transfer_id)
    JOIN lifecycle_acquisition_releases r ON r.acquisition_id=x.acquisition_id
      AND r.release_id='offer:'||k.offer_key
    WHERE k.offer_key<>'' AND (x.acquisition_id GLOB 'movie:*' OR x.acquisition_id GLOB 'tv:*')
    UNION
    SELECT x.acquisition_id,x.transfer_id,x.acquisition_id
    FROM book_offers b JOIN lifecycle_acquisition_transfers x ON x.acquisition_id='book:'||b.id
    JOIN lifecycle_acquisition_releases r ON r.acquisition_id=x.acquisition_id AND r.release_id=x.acquisition_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.native_id=lower(b.info_hash)
    JOIN torrent_keys k USING(transfer_id)
    JOIN lifecycle_transfer_custody h ON h.transfer_id=k.transfer_id AND h.work_id='book:' || b.book_id
    UNION
    SELECT o.acquisition_id,o.transfer_id,r.release_id
    FROM lifecycle_version_transfers o JOIN lifecycle_version_releases r USING(version_id,acquisition_id,part)
    JOIN lifecycle_acquisitions a ON a.id=o.acquisition_id
    WHERE o.acquisition_id GLOB 'movie:*' OR o.acquisition_id GLOB 'tv:*' OR a.reason='item-part';

    -- The item worker formerly recorded a pair once per reserved item.
    -- Require every witness; a partial history cannot grant new ownership.
    WITH witnesses AS MATERIALIZED (
      SELECT item_id,reference,reference ->> '$[0]' AS acquisition_id,
        reference ->> '$[1]' AS transfer_id,reference ->> '$[2]' AS release_id
      FROM lifecycle_events WHERE event='source-pair' AND json_valid(reference)
    )
    INSERT INTO lifecycle_source_pairs
    SELECT DISTINCT w.acquisition_id,w.transfer_id,w.release_id FROM witnesses w
    JOIN lifecycle_acquisition_transfers USING(acquisition_id,transfer_id)
    JOIN lifecycle_acquisition_releases USING(acquisition_id,release_id)
    JOIN lifecycle_acquisition_items m USING(acquisition_id,item_id)
    WHERE m.reserved=1 AND w.reference=json_array(w.acquisition_id,w.transfer_id,w.release_id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items i
        WHERE i.acquisition_id=w.acquisition_id AND i.reserved=1 AND NOT EXISTS (
          SELECT 1 FROM witnesses e WHERE e.item_id=i.item_id AND e.reference=w.reference))
    ON CONFLICT DO NOTHING;`);
}

// A pre-cutover Seerr request may represent multiple origins. Preserve its
// exact membership and withdrawal history rather than inventing new demand.
export function separateMovieRequests(db: Database) {
  if (!db.inTransaction) throw new Error("Request conversion requires a transaction");
  if (db.query("SELECT 1 FROM pragma_table_info('movie_request_keys') WHERE name='request_key'").get()) return;
  if (db.query(`SELECT 1 FROM sqlite_schema s JOIN pragma_foreign_key_list(s.name) f
    WHERE s.type='table' AND (f."table"='movie_request_origins' OR
      (f."table"='movie_request_keys' AND s.name<>'movie_request_origins'))`).get())
    throw new Error("Unexpected movie request references");
  const catalog = readFileSync(new URL("../src/db/catalog.sql", import.meta.url), "utf8");
  const tables = catalog.match(/CREATE TABLE "movie_request_keys" [^;]+;\s*CREATE TABLE movie_request_origins[^;]+;/)?.[0];
  if (!tables) throw new Error("Missing movie request schema");
  db.exec(`ALTER TABLE movie_request_origins RENAME TO prior_movie_origins;
    ALTER TABLE movie_request_keys RENAME TO prior_movie_keys;
    ${tables}
    INSERT INTO movie_request_keys
      SELECT k.id,k.user_id,k.target_id,CASE WHEN r.source='seerr' THEN 'imported:'||k.id ELSE 'direct' END
      FROM prior_movie_keys k LEFT JOIN lifecycle_requests r ON r.id='movie:'||k.id;
    UPDATE sqlite_sequence SET seq=max(seq,coalesce((SELECT seq FROM sqlite_sequence WHERE name='prior_movie_keys'),0))
      WHERE name='movie_request_keys';
    INSERT INTO movie_request_origins SELECT * FROM prior_movie_origins;
    DROP TABLE prior_movie_origins;
    DROP TABLE prior_movie_keys;`);
}

export function mergeEvictions(db:Database) {
  if (!db.inTransaction) throw new Error("Cleanup conversion requires a transaction");
  if (!db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='tv_retention_evictions'").get()) return;
  const catalog = readFileSync(new URL("../src/db/catalog.sql",import.meta.url),"utf8");
  const table = catalog.match(/CREATE TABLE tv_episode_absences [^;]+;/)?.[0]?.replace("lifecycle_evictions","retention_evictions");
  const index = catalog.match(/CREATE UNIQUE INDEX retention_tv_job [^;]+;/)?.[0]?.replace("lifecycle_evictions","retention_evictions");
  const absences = catalog.match(/CREATE INDEX tv_absences_by_eviction [^;]+;/)?.[0];
  if (!table || !index || !absences) throw new Error("Missing cleanup schema");
  const plans = db.query<{id:string;target_id:number;command_hash:string;plan_json:string;created_at:string},[]>(
    "SELECT id,target_id,command_hash,plan_json,created_at FROM tv_retention_evictions").all();
  for (const row of plans) {
    const plan = tvRetentionPlanSchema.parse(JSON.parse(row.plan_json));
    if (row.id!==plan.id || row.target_id!==plan.scope.targetId || row.command_hash!==plan.commandHash ||
        row.created_at!==plan.createdAt || db.query(`SELECT 1 FROM tv_episode_absences WHERE eviction_id=?
          AND (target_id<>? OR episode_id NOT IN (SELECT value FROM json_each(?)))`)
          .get(row.id,row.target_id,JSON.stringify(plan.episodes.map(ep=>ep.id))))
      throw new Error("Inconsistent TV cleanup identity");
    const key = plan.seasonOnly ? tvSeasonKey(plan.scope) : {namespace:"tv-target",id:String(row.target_id)};
    db.run(`INSERT INTO retention_evictions(id,namespace,resource_id,plan_json,job_id,created_at,finished_at,result_json)
      SELECT id,?,?,plan_json,job_id,created_at,finished_at,result_json FROM tv_retention_evictions WHERE id=?`,
      [key.namespace,key.id,row.id]);
  }
  db.exec(`CREATE TEMP TABLE previous_absences AS SELECT * FROM tv_episode_absences;
    DROP TABLE tv_episode_absences;
    ${table}
    ${absences}
    INSERT INTO tv_episode_absences SELECT * FROM previous_absences;
    DROP TABLE previous_absences;
    DROP TABLE tv_retention_evictions;
    ${index}`);
  if (db.query("PRAGMA foreign_key_check(tv_episode_absences)").get() ||
      db.query("PRAGMA foreign_key_check(retention_evictions)").get()) throw new Error("Invalid cleanup references");
}

export function upgradeInstallation(db: Database) {
  db.transaction(() => {
    const prior = installedRevision(db);
    if (prior === revision) throw new Error("Already prepared");
    mergeEvictions(db);
    if (prior < 39) upgradeInventory(db);
    installCheckpoints(db);
    migrateCheckpoints(db);
    separateMovieRequests(db);
    widenOrigins(db);
    if (prior < 34) {
      db.exec(sourcePairSchema);
      importSourcePairs(db);
    }
    if (prior === cutoverRevision) {
      db.exec(destinationSchema);
      importDestinations(db);
    }
    // A located transfer used to be a top-level subscription. Preserve
    // its clock, attachment and wake sequence, including manual retries.
    if (prior < 33) db.exec(`UPDATE operations SET state_json=json_set(
      json_remove(state_json,'$.source','$.client','$.root','$.path','$.saved'),
      '$.v',2,'$.members',json_array(json_patch(
        json_object('source',state_json ->> '$.source','nativeId',substr(state_json ->> '$.source',9),
          'clientId',state_json ->> '$.client','location',json_object(
            'rootId',state_json ->> '$.root','relativePath',state_json ->> '$.path')),
        json_object('saved',state_json -> '$.saved'))))
      WHERE stage='observe-transfer' AND state_json ->> '$.v'=1
        AND state_json ->> '$.source' GLOB 'torrent:?*' AND json_type(state_json,'$.members') IS NULL`);
    installImports(db);
    db.run("UPDATE lifecycle_installation SET revision=? WHERE revision=?", [revision, prior]);
    requireCurrentInstallation(db);
  }).immediate();
}

// SQLite cannot widen a primary key in place. Keep both sets in the same
// transaction until the old rows and every relationship are accounted for.
function widenOrigins(db:Database) {
  const tables = ["lifecycle_version_transfers","lifecycle_version_releases"];
  const columns = [...tables,"lifecycle_file_sources"].map(table =>
    !!db.query("SELECT 1 FROM pragma_table_info(?) WHERE name='part'").get(table));
  if (columns.every(Boolean)) return;
  if (columns.some(Boolean) || db.query(`SELECT 1 FROM sqlite_schema s JOIN pragma_foreign_key_list(s.name) f
    WHERE s.type='table' AND f."table" IN ('lifecycle_version_transfers','lifecycle_version_releases')
      AND s.name<>'lifecycle_version_releases'`).get() || db.query(`SELECT 1 FROM sqlite_schema WHERE type='trigger'
      AND tbl_name IN ('lifecycle_version_transfers','lifecycle_version_releases')`).get())
    throw new Error("Unexpected version origin schema");
  db.exec(`DROP VIEW lifecycle_transfer_files;
    ALTER TABLE lifecycle_file_sources ADD COLUMN part INTEGER NOT NULL DEFAULT 0 CHECK(part>=0);
    DROP INDEX lifecycle_transfer_versions;
    DROP INDEX lifecycle_release_versions;
    ALTER TABLE lifecycle_version_transfers RENAME TO old_transfers;
    ALTER TABLE lifecycle_version_releases RENAME TO old_releases;`);
  installVersionOrigins(db);
  for (const kind of ["transfers","releases"]) {
    db.exec(`INSERT INTO lifecycle_version_${kind} SELECT *,0 FROM old_${kind}`);
    if (db.query(`SELECT *,0 FROM old_${kind} EXCEPT SELECT * FROM lifecycle_version_${kind}`).get())
      throw new Error("Incomplete version origin copy");
  }
  installTransferFiles(db);
  if (db.query("PRAGMA foreign_key_check").get()) throw new Error("Invalid version references");
  db.exec("DROP TABLE old_releases; DROP TABLE old_transfers");
}

function closed(path:string) {
  if (["-wal","-shm","-journal"].some(ext => existsSync(path+ext)))
    throw new Error("Use a closed, checkpointed database backup");
}

// Only accept a closed backup. Don't expose a partially upgraded file or
// replace an existing destination, even if two operators race.
export function prepareMultipart(source:string, destination:string) {
  closed(source);
  closed(destination);
  if (existsSync(destination)) throw new Error("Destination exists");
  const scratch = mkdtempSync(join(dirname(destination),".podible-parts-"));
  try {
    const path = join(scratch,"candidate.sqlite");
    copyFileSync(source,path,constants.COPYFILE_EXCL);
    closed(source);
    {
      using db = new Database(path,{readwrite:true});
      db.exec("PRAGMA foreign_keys=ON");
      upgradeInstallation(db);
      initializeApplication(db);
      if (db.query("PRAGMA integrity_check").values().flat().join()!=="ok" ||
          db.query("PRAGMA foreign_key_check").get()) throw new Error("Invalid staged database");
      const checkpoint = db.query("PRAGMA wal_checkpoint(TRUNCATE)").values();
      if (checkpoint[0]?.some(value=>value!==0)) throw new Error("Incomplete staging checkpoint");
    }
    closed(destination);
    linkSync(path,destination);
  } finally {
    rmSync(scratch,{recursive:true,force:true});
  }
}

if (import.meta.main) {
  if (process.argv.length!==4) throw new Error("Expected a closed backup path and a new output path");
  prepareMultipart(process.argv[2]!,process.argv[3]!);
}
