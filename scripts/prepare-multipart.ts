import { Database } from "bun:sqlite";
import { copyFileSync, constants, existsSync, linkSync, mkdtempSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { installTransferFiles, installVersionOrigins } from "@podible/lifecycle/schema";
import { installedRevision } from "../src/db/lifecycle/upgrade";
import { initializeApplication } from "../src/db";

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
      if (installedRevision(db,"offline-copy")>=35) throw new Error("Already prepared");
      db.transaction(()=>widenOrigins(db)).immediate();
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
