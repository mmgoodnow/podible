import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { bindRelease } from "./releases";
import { usesLifecycle } from "./installation";
import { bindBookSources } from "./file-proofs";

/** The book owner survives withdrawal and even catalog deletion. It is not
 * itself an acquisition or evidence that any particular file was downloaded. */
export function migrateBindings(db: Database) {
  db.exec(`
    CREATE TABLE book_torrent_owners(
      torrent_id INTEGER PRIMARY KEY REFERENCES torrent_keys(id),
      book_id INTEGER NOT NULL, created_at TEXT NOT NULL
    );
    INSERT INTO book_torrent_owners SELECT torrent_id,book_id,created_at FROM book_torrent_bindings;
    DROP TABLE book_torrent_bindings;
    CREATE INDEX book_owner_by_book ON book_torrent_owners(book_id);
    CREATE UNIQUE INDEX book_transfer_per_attempt ON lifecycle_acquisition_transfers(acquisition_id)
      WHERE acquisition_id GLOB 'book:*';
    CREATE UNIQUE INDEX book_offer_by_attempt ON book_offers('book:' || id);
    DROP INDEX ux_releases_info_hash;
    CREATE UNIQUE INDEX book_format_hash ON book_offers(info_hash,media_type);
  `);
  for (const kind of ["movie", "tv"]) {
    db.exec(`
      DROP TABLE ${kind}_acquisition_downloads;
      CREATE UNIQUE INDEX ${kind}_key_by_attempt ON ${kind}_attempt_keys('${kind}:' || id);
    `);
  }
  // The normal source download is audited separately for independent seed
  // bytes. Any other registration may rely on the library file itself.
  db.exec(`
    CREATE VIEW lifecycle_seed_consumers AS
    SELECT DISTINCT k.id AS file_id, x.transfer_id
    FROM managed_content_file_keys k JOIN lifecycle_seed_files x ON x.file_id=k.inventory_id;
  `);
}

export function bookOwners(db: Database) {
  return usesLifecycle(db) ? "book_torrent_owners" : "book_torrent_bindings";
}

export function bindTransfer(db: Database, family: "movie" | "tv" | "book", attempt: number, torrent: number) {
  if (!db.inTransaction) throw new Error("Transfer binding requires a transaction");
  if (!usesLifecycle(db)) {
    if (family === "book") {
      db.run("UPDATE book_torrent_bindings SET release_id=? WHERE torrent_id=?", [attempt,torrent]);
    } else {
      db.run(`INSERT OR IGNORE INTO ${family}_acquisition_downloads(acquisition_id,torrent_id) VALUES(?,?)`,
        [attempt,torrent]);
    }
    return;
  }
  const acquisition = family + ":" + attempt, transfer = "torrent:" + torrent;
  // Recovery can bind a previously imported version after its files exist.
  const inventory = new InventoryStore(db);
  const added = inventory.attach(acquisition,transfer,new Date().toISOString());
  bindRelease(db, family, attempt, torrent);
  if (added && family === "book") bindBookSources(db,{ acquisition });
  else if (added) inventory.settleSources(acquisition,transfer);
}
