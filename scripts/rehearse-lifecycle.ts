import { Database } from "bun:sqlite";
import { constants, copyFileSync, existsSync, lstatSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { convertLifecycle, verifyConversion } from "../src/db/lifecycle/convert";
import { convertApplication } from "../src/db/lifecycle/application";
import { usesLifecycle } from "../src/db/lifecycle/installation";

// Rehearse the writable application schema separately from the complete
// inventory conversion. Neither is allowed to rely on the other's tables.
function rehearseApplication(source: string, copy: string, inventory: string) {
  copyFileSync(source, copy, constants.COPYFILE_EXCL);
  {
    using db = new Database(copy, { readwrite: true });
    convertApplication(db);
  }
  using db = new Database(copy, { readonly: true });
  if (!usesLifecycle(db) || db.query("PRAGMA quick_check").values()[0]?.[0] !== "ok" ||
      db.query("PRAGMA foreign_key_check").get()) throw new Error("Application rehearsal failed integrity checks");
  db.query("ATTACH DATABASE ? AS inventory").run(inventory);
  verifyConversion(db);
  for (const table of ["jobs","lifecycle_works","lifecycle_items","lifecycle_requests","lifecycle_request_items",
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
  const before = stamp(source);
  const directory = mkdtempSync(join(tmpdir(), "podible-lifecycle-"));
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
    const application = rehearseApplication(source, join(directory, "application.sqlite"), copy);
    if (stamp(source) !== before) throw new Error("Source changed during rehearsal");
    return { ...report, application };
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  if (Bun.argv.length !== 3) throw new Error("Expected one closed backup path");
  console.log(JSON.stringify(rehearseLifecycle(Bun.argv[2]!), null, 2));
}
