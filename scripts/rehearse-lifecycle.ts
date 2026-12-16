import { Database } from "bun:sqlite";
import { chmodSync, constants, copyFileSync, existsSync, lstatSync, mkdirSync, mkdtempSync, renameSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { convertLifecycle, verifyConversion } from "../src/db/lifecycle/convert";
import { convertApplication } from "../src/db/lifecycle/application";
import { usesLifecycle } from "../src/db/lifecycle/installation";
import { readBookEditions } from "../src/db/lifecycle/book-editions";
import type { AssetRow, ManifestationRow } from "../src/app-types";
import { PENDING_EDITION_SCORE, selectPreferredAudioManifestation, selectPreferredDownloadableEbookAsset } from "../src/library/asset-selection";

// Freeze the old eligibility query here. Rehearsal must compare what the old
// library actually served, not run the new publication reader on both sides.
function previousSelections(db: Database) {
  const options = db.query<ManifestationRow,[number]>(`SELECT m.* FROM manifestations m
    WHERE m.preferred_score<>${PENDING_EDITION_SCORE}
    AND EXISTS (SELECT 1 FROM assets a JOIN asset_files f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id AND a.book_id=m.book_id
        AND (m.kind='audio' OR a.mime IN ('application/epub+zip','application/pdf')))
    AND NOT EXISTS (SELECT 1 FROM assets a JOIN asset_files f ON f.asset_id=a.id
      JOIN releases r ON r.id=a.source_release_id
      WHERE a.manifestation_id=m.id AND r.status='failed')
    AND NOT EXISTS (SELECT 1 FROM assets part WHERE part.manifestation_id=m.id AND NOT EXISTS (
      SELECT 1 FROM assets a JOIN asset_files f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id AND a.book_id=m.book_id
        AND a.sequence_in_manifestation=part.sequence_in_manifestation))
    AND NOT EXISTS (SELECT 1 FROM assets part WHERE part.manifestation_id=m.id
      GROUP BY part.manifestation_id
      HAVING MAX(part.sequence_in_manifestation)-MIN(part.sequence_in_manifestation)+1
        <> COUNT(DISTINCT part.sequence_in_manifestation))
    AND NOT EXISTS (SELECT 1 FROM assets a JOIN asset_files f ON f.asset_id=a.id
      WHERE a.manifestation_id=m.id
      GROUP BY a.id HAVING
        (a.kind='multi' AND SUM(f.size)<>a.total_size))
    AND m.book_id=? ORDER BY m.preferred_score DESC,m.created_at DESC,m.id DESC`);
  const files = db.query<AssetRow,[number,number]>(`SELECT a.*,m.preferred_score AS manifestation_preferred_score
    FROM assets a JOIN manifestations m ON m.id=a.manifestation_id
    WHERE a.book_id=? AND m.id=? AND EXISTS (SELECT 1 FROM asset_files f WHERE f.asset_id=a.id)
    ORDER BY a.sequence_in_manifestation,a.id`);
  return db.query<{id:number},[]>("SELECT id FROM books ORDER BY id").all().map(({id}) => {
    const choices = options.all(id).map(manifestation => ({ manifestation, containers: files.all(id,manifestation.id) }));
    const audio = selectPreferredAudioManifestation(choices);
    const ebook = selectPreferredDownloadableEbookAsset(choices.filter(c => c.manifestation.kind==="ebook").flatMap(c => c.containers));
    return [id,audio?.manifestation.id,ebook?.manifestation_id];
  });
}

function selections(db: Database) {
  return db.query<{id:number},[]>("SELECT id FROM books ORDER BY id").all().map(({id}) => {
    const {audio,ebook} = readBookEditions(db,id);
    return [id,audio?.manifestation.id,ebook?.manifestation.id];
  });
}

// Rehearse the writable application schema separately from the complete
// inventory conversion. Neither is allowed to rely on the other's tables.
function rehearseApplication(source: string, copy: string, inventory: string) {
  copyFileSync(source, copy, constants.COPYFILE_EXCL);
  {
    using db = new Database(copy, { readwrite: true });
    db.exec("PRAGMA journal_mode=DELETE");
    const before = previousSelections(db);
    convertApplication(db);
    if (JSON.stringify(before) !== JSON.stringify(selections(db)))
      throw new Error("Book selection changed during conversion");
  }
  using db = new Database(copy, { readonly: true });
  if (!usesLifecycle(db) || db.query("PRAGMA quick_check").values()[0]?.[0] !== "ok" ||
      db.query("PRAGMA foreign_key_check").get()) throw new Error("Application rehearsal failed integrity checks");
  db.query("ATTACH DATABASE ? AS inventory").run(inventory);
  verifyConversion(db);
  for (const table of ["users","sessions","settings","operations","job_executions","jobs","lifecycle_works","lifecycle_items","lifecycle_requests","lifecycle_request_items",
    "lifecycle_acquisitions","lifecycle_acquisition_items",
    "lifecycle_transfers","lifecycle_acquisition_transfers","lifecycle_files","lifecycle_transfer_files",
    "lifecycle_releases","lifecycle_acquisition_releases","lifecycle_versions","lifecycle_version_items",
    "lifecycle_version_files","lifecycle_file_sources","lifecycle_publications","lifecycle_version_transfers",
    "lifecycle_publication_intents","lifecycle_publication_scopes",
    "lifecycle_seed_files","lifecycle_origin_holds","lifecycle_version_releases","lifecycle_suspensions"]) {
    // Only the application selects among competing book editions. The raw
    // inventory deliberately leaves that decision to the library selector.
    const where = table === "lifecycle_publications" ? " WHERE version_id NOT GLOB 'book:*'" : "";
    const rows = (schema: string) => `SELECT * FROM ${schema}.${table}${where}`;
    if (db.query(`${rows("main")} EXCEPT ${rows("inventory")} LIMIT 1`).get() ||
        db.query(`${rows("inventory")} EXCEPT ${rows("main")} LIMIT 1`).get())
      throw new Error("Application inventory mismatch: " + table);
  }
  return db.query(`SELECT
    (SELECT count(*) FROM lifecycle_requests) AS requests,
    (SELECT count(*) FROM lifecycle_acquisitions) AS attempts,
    (SELECT count(*) FROM lifecycle_transfers) AS transfers,
    (SELECT count(*) FROM lifecycle_acquisition_transfers) AS bindings,
    (SELECT count(*) FROM lifecycle_files) AS files,
    (SELECT count(*) FROM lifecycle_transfer_files) AS fileLinks,
    (SELECT count(*) FROM lifecycle_version_releases) AS versionReleases,
    (SELECT count(DISTINCT item_id) FROM lifecycle_suspensions) AS suspendedItems,
    (SELECT count(*) FROM lifecycle_origin_holds) AS unresolvedSources,
    (SELECT count(*) FROM lifecycle_releases) AS releases,
    (SELECT count(*) FROM lifecycle_versions) AS versions,
    (SELECT count(*) FROM lifecycle_publications WHERE status='active') AS active,
    (SELECT count(*) FROM lifecycle_publications WHERE status='staged') AS staged,
    (SELECT count(*) FROM lifecycle_acquisition_items) AS coverage,
    (SELECT count(*) FROM lifecycle_acquisition_items WHERE reserved=1) AS reservations`).get();
}

function stamp(path: string) {
  const stat = lstatSync(path, { bigint: true });
  if (!stat.isFile() || !stat.size || ["-wal", "-shm", "-journal"].some(ext => existsSync(path + ext)))
    throw new Error("Use a closed, self-contained SQLite backup");
  return [stat.dev, stat.ino, stat.size, stat.ctimeNs, stat.mtimeNs].join(":");
}

export function rehearseLifecycle(source: string) {
  return prepareLifecycle(source);
}

// Offline only. Publish a new candidate, never replace or open the live DB.
export function stageLifecycle(source: string, destination: string) {
  if (!destination) throw new Error("Expected a new destination directory");
  return prepareLifecycle(source, destination);
}

function prepareLifecycle(source: string, destination?: string) {
  const before = stamp(source);
  if (destination) mkdirSync(destination, {mode:0o700});
  const directory = mkdtempSync(join(destination ?? tmpdir(), "podible-lifecycle-"));
  try {
    const copy = join(directory, "rehearsal.sqlite");
    copyFileSync(source, copy, constants.COPYFILE_EXCL);
    if (stamp(source) !== before) throw new Error("Source changed during copy");
    {
      using db = new Database(copy, { readwrite: true });
      convertLifecycle(db);
    }
    using reopened = new Database(copy, { readonly: true });
    const report = verifyConversion(reopened);
    const candidate = join(directory, "application.sqlite");
    const application = rehearseApplication(source, candidate, copy);
    if (stamp(source) !== before) throw new Error("Source changed during rehearsal");
    if (destination) {
      stamp(candidate);
      {
        using check = new Database(candidate, {readonly:true});
        if (check.query("SELECT 1 FROM operations WHERE status='running' LIMIT 1").get())
          throw new Error("Drain the worker before staging");
        if (report.unresolved.openWithoutItems || check.query("SELECT 1 FROM lifecycle_origin_holds LIMIT 1").get())
          throw new Error("Resolve missing acquisition or file ownership before staging");
      }
      chmodSync(candidate,0o600);
      renameSync(candidate,join(destination,"podible.sqlite"));
    }
    return { ...report, application };
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  if (Bun.argv.length === 5 && Bun.argv[2] === "--stage")
    console.log(JSON.stringify(stageLifecycle(Bun.argv[3]!,Bun.argv[4]!),null,2));
  else if (Bun.argv.length === 3) console.log(JSON.stringify(rehearseLifecycle(Bun.argv[2]!), null, 2));
  else throw new Error("Expected BACKUP or --stage BACKUP NEW_DIRECTORY");
}
