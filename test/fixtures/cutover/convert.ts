import type { Database } from "bun:sqlite";
import { installLifecycle } from "@podible/lifecycle/schema";
import { exportSuspensions, importCatalog } from "../../../src/db/lifecycle/catalog";
import { importAttempts, importTransfers, importReleases } from "./acquisitions";
import { importTransferFiles } from "../../../src/db/lifecycle/file-proofs";
import { importVersions } from "./versions";

const parity = {
  works: "(SELECT count(*) FROM books)+(SELECT count(*) FROM movies)+(SELECT count(*) FROM tv_entries)",
  items: "2*(SELECT count(*) FROM books)+(SELECT count(*) FROM movie_targets)+(SELECT count(*) FROM tv_targets JOIN tv_entry_episodes USING(entry_id))",
  demands: "2*(SELECT count(*) FROM books b LEFT JOIN book_requests r ON b.id=r.book_id)+(SELECT count(*) FROM movie_requests)+(SELECT count(*) FROM tv_request_episodes)",
  acquisitions: `(SELECT count(*) FROM releases)+(SELECT count(*) FROM movie_acquisitions)+(SELECT count(*) FROM tv_acquisitions)
    +(SELECT count(*) FROM jobs WHERE type='acquire' AND book_id IS NOT NULL AND release_id IS NULL)`,
  transfers: "(SELECT count(*) FROM media_torrents)",
  files: "(SELECT count(*) FROM asset_files)+(SELECT count(*) FROM managed_content_files)",
  versions: "(SELECT count(*) FROM manifestations)+(SELECT count(*) FROM movie_versions)+(SELECT count(*) FROM tv_versions)",
};

function count(db: Database, expression: string) {
  return db.query<{ n: number }, []>("SELECT " + expression + " AS n").get()!.n;
}

export function verifyConversion(db: Database) {
  if (db.query("PRAGMA foreign_key_check").get() ||
      db.query<{ integrity_check: string }, []>("PRAGMA integrity_check").get()?.integrity_check !== "ok")
    throw new Error("Database integrity check failed");
  const counts: Record<string, number> = {};
  for (const [relation, source] of Object.entries(parity)) {
    counts[relation] = count(db, "(SELECT count(*) FROM lifecycle_" + relation + ")");
    if (counts[relation] !== count(db, source)) throw new Error("Lifecycle count mismatch: " + relation);
  }
  if (db.query(`SELECT 1 FROM lifecycle_publications p WHERE NOT EXISTS (
    SELECT 1 FROM lifecycle_version_files f WHERE f.item_id=p.item_id AND f.version_id=p.version_id
  ) LIMIT 1`).get()) throw new Error("Publication lacks files");

  if (db.query(`SELECT 1 FROM lifecycle_publication_intents f WHERE item_count<>(
    SELECT count(*) FROM lifecycle_publications p WHERE p.scope=f.scope AND p.version_id=f.version_id AND p.status='staged')
    UNION ALL SELECT 1 FROM lifecycle_publications WHERE status='staged' AND scope IS NULL LIMIT 1`).get())
    throw new Error("Publication batch mismatch");

  // An unmatched historical record is not evidence that bytes may be removed.
  // Surface unresolved identities separately from row-count parity.
  const unresolved = {
    openWithoutItems: count(db, `(SELECT count(*) FROM lifecycle_acquisitions a WHERE a.status='open'
      AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items WHERE acquisition_id=a.id))`),
    transfersWithoutFiles: count(db, `(SELECT count(*) FROM lifecycle_transfers t WHERE NOT EXISTS
      (SELECT 1 FROM lifecycle_transfer_files WHERE transfer_id=t.id))`),
    bookItemsWithAlternatives: count(db, `(SELECT count(*) FROM
      (SELECT book_id,kind FROM manifestations GROUP BY book_id,kind HAVING count(*)>1))`),
  };
  return { counts, unresolved };
}

/** Caller supplies an offline working copy, not the server connection. */
export function convertLifecycle(db: Database) {
  if (db.inTransaction) throw new Error("Expected a standalone copy");
  db.exec("PRAGMA foreign_keys=ON");
  return db.transaction(() => {
    db.exec("PRAGMA defer_foreign_keys=ON");
    installLifecycle(db);
    importCatalog(db);
    exportSuspensions(db);
    importAttempts(db);
    importTransfers(db);
    importReleases(db);
    importVersions(db);
    importTransferFiles(db);
    return verifyConversion(db);
  }).immediate();
}
