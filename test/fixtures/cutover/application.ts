import { migrateRegistrations, migratePublicationReviews } from "../../../src/db/lifecycle/installation";
import { importCatalog, migrateBookAttempts, migrateVideoVersions } from "./catalog";
import { migrateBookVersions, hidePendingEditions, importBookOutputs } from "./editions";
import { migrateVideoAttemptKeys } from "./jobs";
import { migrateFiles, migrateTransfers, migrateBindings } from "./files";
import { importTransferFiles } from "./origins";
import type { Database } from "bun:sqlite";
import { installLifecycle, migrateCheckpoints } from "@podible/lifecycle/schema";
import { installEvictions } from "@podible/lifecycle/evictions";
import { InventoryStore, migrateDecisions } from "@podible/lifecycle/store";
import { migrateEvictions } from "../../../src/db/lifecycle/evictions";
import { importAttempts, importTransfers, importReleases } from "./acquisitions";
import { importVersions } from "./versions";
import { versionHistory } from "../../../src/db/lifecycle/video-versions";
import { videoMembers } from "../../../src/db/lifecycle/video-members";
import { importParts, stagePendingSingles } from "./import-parts";
import { importRecovery } from "./import-recovery";
import { bindActivePublishers, preparePublications } from "./publishers";
import { pendingPublications } from "../../../src/db/lifecycle/publications";
import { publicationSql } from "../../../src/db/lifecycle/publication-reads";
import { torrentRecords } from "../../../src/db/lifecycle/transfers";
import { bookReleaseRows } from "../../../src/db/lifecycle/book-attempts";
import { dbSql } from "../../../src/db/typed";
import { markInstalled } from "../../../src/db/lifecycle/installation";
import { migrateRegistrationJournal } from "@podible/lifecycle/registration";
import { migrateMovieCheckpoints } from "../../../src/db/operations";
import { importSourcePairs, importDestinations, separateMovieRequests, mergeEvictions } from "../../../scripts/prepare-multipart";
import { videoHistory } from "../../../src/db/lifecycle/video-attempts";
import { bookEdges, sharedVideoTransfers } from "../../../src/db/lifecycle/transfer-links";
import { requestReads } from "../../../src/db/lifecycle/request-reads";

// SQLite requires FK enforcement off to rebuild referenced parent tables.
// Validate the entire graph before committing and restore enforcement on error.
export function rebuildInventory(db: Database, convert: () => void) {
  if (db.inTransaction) throw new Error("Expected a standalone backup");
  const legacy = db.query<{ legacy_alter_table: number }, []>("PRAGMA legacy_alter_table").get()!;
  try {
    // Older SQLite builds leave incoming references pointing at the original
    // name when FK checks are disabled and legacy ALTER behavior is enabled.
    db.exec("PRAGMA legacy_alter_table=OFF; PRAGMA foreign_keys=OFF");
    db.transaction(() => {
      installLifecycle(db);
      installEvictions(db);
      convert();
      if (db.query("PRAGMA foreign_key_check").get()) throw new Error("Lifecycle conversion broke a reference");
    }).immediate();
  } finally {
    db.exec(`PRAGMA foreign_keys=ON; PRAGMA legacy_alter_table=${legacy.legacy_alter_table}`);
  }
}

// Numeric IDs referenced by Seerr, jobs and clients stay in the catalog.
// Only the shared store holds lifetimes, source and episode coverage.
const requestKeys = `
  DROP TABLE tv_request_episodes;
  ALTER TABLE tv_requests RENAME TO tv_request_keys;
  ALTER TABLE movie_requests RENAME TO movie_request_keys;
  ALTER TABLE book_requests RENAME TO book_request_keys;
  ALTER TABLE book_request_keys DROP COLUMN source;
  ALTER TABLE book_request_keys DROP COLUMN created_at;
  ALTER TABLE book_request_keys DROP COLUMN withdrawn_at;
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
`;

/** Offline migration only. Compare both directions before committing a new
 * authority. Never dispatch this from application startup during rehearsal. */
export function convertApplication(db: Database) {
  rebuildInventory(db, () => {
    importCatalog(db);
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
    importAttempts(db);
    importTransfers(db);
    importReleases(db);
    importVersions(db);
    importTransferFiles(db);
    db.exec("DROP TABLE cross_seed_file_history");
    db.exec("CREATE UNIQUE INDEX lifecycle_managed_path ON lifecycle_files(path) WHERE id LIKE 'managed:%'");
    migrateTransfers(db);
    migrateFiles(db);
    db.exec(requestKeys);
    separateMovieRequests(db);
    migrateBookAttempts(db);
    for (const kind of ["movie", "tv"] as const) migrateVideoAttemptKeys(db,kind);
    migrateDecisions(db);
    const originalEditionShape = migrateBookVersions(db);
    preparePublications(db);
    migrateVideoVersions(db);
    migrateBindings(db);
    InventoryStore.migrateCustody(db);
    migrateRegistrations(db);
    mergeEvictions(db);
    migrateEvictions(db);
    migrateRegistrationJournal(db);
    markInstalled(db);
    importSourcePairs(db);
    importBookOutputs(db);
    importParts(db);
    importRecovery(db);
    migrateCheckpoints(db);
    InventoryStore.migrateLayouts(db);
    const history = requestReads;
    const selections = publicationSql();
    const offers = dbSql.selectFrom(bookReleaseRows(db)).selectAll().compile();
    if (offers.parameters.length) throw new Error("Conversion requires a complete book release inventory");
    const replacements = new Map<string,string>([
      ["media_torrents", torrentRecords],
      ["movie_targets",selections.movies], ["tv_targets",selections.tv], ["tv_active_episodes",selections.episodes],
      ["releases",`(${offers.sql})`],
      ["managed_content_files",`(SELECT k.id,f.path AS relative_path,f.size_bytes,k.probe_json,k.created_at
        FROM managed_content_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id)`],
      ["asset_files",`(SELECT k.id,k.asset_id,f.path,k.source_path,f.size_bytes AS size,k.start,k.end,
        k.duration_ms,k.title,k.updated_at,k.identity_path FROM asset_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id)`],
      ["movie_version_files",`(SELECT DISTINCT version_id,file_id,sequence FROM ${videoMembers(db,"movie")})`],
      ["tv_version_files",`(SELECT DISTINCT version_id,entry_id,file_id,sequence FROM ${videoMembers(db,"tv")})`],
      ["tv_version_file_episodes",`(SELECT version_id,file_id,entry_id,episode_id FROM ${videoMembers(db,"tv")})`],
      ["book_torrent_bindings",bookEdges],
      ["manifestations",originalEditionShape],
      ["book_requests",history.bookHistory], ["movie_requests",history.movie],
      ["tv_requests",history.tv], ["tv_request_episodes",history.episodes],
    ]);
    for (const kind of ["movie","tv"] as const) {
      const catalog = kind === "movie" ? "k.movie_id" : "k.entry_id,k.target_id";
      replacements.set(kind + "_versions", `(SELECT k.id,${catalog},h.acquisition_id,k.facts_json,h.created_at
        FROM ${kind}_version_keys k JOIN ${versionHistory(kind)} h ON h.version_id=k.id)`);
      replacements.set(kind + "_acquisitions", videoHistory(db,kind).attempts);
      replacements.set(kind + "_publications", pendingPublications(db,kind));
      replacements.set(kind + "_acquisition_downloads", `(SELECT acquisition_id,torrent_id FROM ${sharedVideoTransfers(kind)})`);
    }
    for (const [name, columns] of Object.entries(relations)) {
      const old = "original_" + name;
      const current = replacements.get(name);
      if (!current) throw new Error(`Missing lifecycle comparison for ${name}`);
      if (db.query("SELECT 1 FROM sqlite_schema WHERE name=?").get(name))
        throw new Error(`Obsolete lifecycle relation still installed: ${name}`);
      if (db.query(`SELECT 1 WHERE (SELECT count(*) FROM ${current})<>(SELECT count(*) FROM ${old})`).get() ||
          db.query(`SELECT ${columns} FROM ${current} EXCEPT SELECT * FROM ${old} LIMIT 1`).get() ||
          db.query(`SELECT * FROM ${old} EXCEPT SELECT ${columns} FROM ${current} LIMIT 1`).get())
        throw new Error("Lifecycle conversion mismatch: " + name);
      db.exec(`DROP TABLE temp.${old}`);
    }
    // Apply the new visibility policy only after proving lossless conversion.
    hidePendingEditions(db);
    stagePendingSingles(db);
    bindActivePublishers(db);
    importDestinations(db);
    migratePublicationReviews(db);
    migrateMovieCheckpoints(db);
  });
}
