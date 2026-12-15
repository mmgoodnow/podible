import type { Database } from "bun:sqlite";
import { rebuildInventory } from "@podible/lifecycle/schema";
import { importCatalog } from "./catalog";
import { importAttempts, importTransfers, importReleases } from "./acquisitions";
import { importVersions } from "./versions";
import { migrateVideoVersions } from "./video-versions";
import { migrateBookVersions } from "./book-versions";
import { preparePublications, projectPublications } from "./publications";
import { migrateFiles } from "./files";
import { migrateTransfers } from "./transfers";
import { importTransferFiles } from "./file-proofs";
import { migrateBindings } from "./bindings";
import { migrateBookAttempts } from "./book-attempts";

// Numeric IDs referenced by Seerr, jobs and clients stay in the catalog.
// Only the shared store holds lifetimes, source and episode coverage.
const projections = `
  DROP TABLE tv_request_episodes;
  ALTER TABLE tv_requests RENAME TO tv_request_keys;
  ALTER TABLE movie_requests RENAME TO movie_request_keys;
  ALTER TABLE book_requests RENAME TO book_request_keys;
  ALTER TABLE book_request_keys DROP COLUMN source;
  ALTER TABLE book_request_keys DROP COLUMN created_at;
  ALTER TABLE movie_request_keys DROP COLUMN created_at;
  ALTER TABLE movie_request_keys DROP COLUMN withdrawn_at;
  ALTER TABLE tv_request_keys DROP COLUMN withdrawn_at;
  ALTER TABLE tv_request_keys DROP COLUMN created_at;
  CREATE UNIQUE INDEX tv_claim_key ON tv_request_keys('tv:' || id);
  CREATE TABLE lifecycle_tv_items(
    item_id TEXT PRIMARY KEY REFERENCES lifecycle_items,
    target_id INTEGER NOT NULL, entry_id INTEGER NOT NULL, episode_id INTEGER NOT NULL,
    UNIQUE(target_id,episode_id),
    FOREIGN KEY(target_id,entry_id) REFERENCES tv_targets(id,entry_id),
    FOREIGN KEY(entry_id,episode_id) REFERENCES tv_entry_episodes(entry_id,episode_id)
  ) STRICT;
  INSERT INTO lifecycle_tv_items
    SELECT 'tv:' || t.id || ':' || e.episode_id,t.id,t.entry_id,e.episode_id
    FROM tv_targets t JOIN tv_entry_episodes e ON e.entry_id=t.entry_id;
  CREATE INDEX lifecycle_tv_episode ON lifecycle_tv_items(episode_id);
  CREATE VIEW tv_request_episodes AS
    SELECT k.id AS request_id,i.entry_id,i.episode_id FROM tv_request_keys k
    JOIN lifecycle_request_items m ON m.id='tv:' || k.id
    JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=k.target_id;
  CREATE VIEW book_requests AS
    SELECT k.id,k.book_id,k.user_id,r.source,r.created_at FROM book_request_keys k
    JOIN lifecycle_requests r ON r.id='book:' || k.id AND r.user_id=k.user_id WHERE r.withdrawn_at IS NULL;
  CREATE VIEW movie_requests AS
    SELECT k.id,k.user_id,k.target_id,r.created_at,r.withdrawn_at FROM movie_request_keys k
    JOIN lifecycle_requests r ON r.id='movie:' || k.id AND r.user_id=k.user_id;
  CREATE VIEW tv_requests AS
    SELECT k.id,k.user_id,k.target_id,k.request_key,r.withdrawn_at,r.created_at FROM tv_request_keys k
    JOIN lifecycle_requests r ON r.id='tv:' || k.id AND r.user_id=k.user_id;
`;

/** Offline migration only. Compare both directions before committing a new
 * authority. Never dispatch this from application startup during rehearsal. */
export function convertApplication(db: Database) {
  rebuildInventory(db, () => {
    const relations = {
      book_requests: "*", movie_requests: "*", tv_requests: "*", tv_request_episodes: "*",
      releases: "id,book_id,provider,provider_guid,title,media_type,info_hash,size_bytes,url,snatched_at,status,error,updated_at",
      movie_acquisitions: "*", tv_acquisitions: "*",
      media_torrents: "*", movie_acquisition_downloads: "*", tv_acquisition_downloads: "*",
      book_torrent_bindings: "*", managed_content_files: "*",
      manifestations: "*", movie_targets: "*", movie_versions: "*", movie_version_files: "*",
      movie_publications: "*", tv_targets: "*", tv_versions: "*", tv_version_files: "*", tv_version_file_episodes: "*",
      tv_active_episodes: "*", tv_publications: "*",
      asset_files: "id,asset_id,path,source_path,size,start,end,duration_ms,title,updated_at,identity_path",
    };
    for (const [name, columns] of Object.entries(relations))
      db.exec(`CREATE TEMP TABLE original_${name} AS SELECT ${columns} FROM ${name}`);
    importCatalog(db);
    importAttempts(db);
    importTransfers(db);
    importReleases(db);
    importVersions(db);
    importTransferFiles(db);
    db.exec("CREATE UNIQUE INDEX lifecycle_managed_path ON lifecycle_files(path) WHERE id LIKE 'managed:%'");
    migrateTransfers(db);
    migrateFiles(db);
    db.exec(projections);
    migrateBookAttempts(db);
    for (const kind of ["movie", "tv"]) {
      // A terminal job may have supplied the missing completion timestamp.
      db.exec(`
        UPDATE original_${kind}_acquisitions AS o SET finished_at=a.finished_at
        FROM lifecycle_acquisitions a WHERE a.id='${kind}:' || o.id AND o.finished_at IS NULL;
        ALTER TABLE ${kind}_acquisitions RENAME TO ${kind}_attempt_keys;
        ALTER TABLE ${kind}_attempt_keys DROP COLUMN reason;
        ALTER TABLE ${kind}_attempt_keys DROP COLUMN created_at;
        ALTER TABLE ${kind}_attempt_keys DROP COLUMN finished_at;
        CREATE VIEW ${kind}_acquisitions AS
          SELECT k.id,k.target_id,${kind === "tv" ? "k.request_id," : ""}
            a.reason,k.job_id,k.decision_json,a.finished_at,a.created_at
          FROM ${kind}_attempt_keys k JOIN lifecycle_acquisitions a ON a.id='${kind}:' || k.id;
      `);
    }
    migrateBookVersions(db);
    preparePublications(db);
    migrateVideoVersions(db);
    projectPublications(db);
    migrateBindings(db);
    for (const [name, columns] of Object.entries(relations)) {
      const old = "original_" + name;
      if (db.query(`SELECT ${columns} FROM ${name} EXCEPT SELECT * FROM ${old} LIMIT 1`).get() ||
          db.query(`SELECT * FROM ${old} EXCEPT SELECT ${columns} FROM ${name} LIMIT 1`).get())
        throw new Error("Lifecycle conversion mismatch: " + name);
      db.exec(`DROP TABLE temp.${old}`);
    }
    db.exec("CREATE TABLE lifecycle_installation(revision INTEGER NOT NULL) STRICT; INSERT INTO lifecycle_installation VALUES(4)");
  });
}
