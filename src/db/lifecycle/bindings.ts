import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { bindRelease } from "./releases";
import { usesLifecycle } from "./installation";
import { refreshProofs } from "./file-proofs";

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
    CREATE UNIQUE INDEX book_attempt_per_transfer ON lifecycle_acquisition_transfers(transfer_id)
      WHERE acquisition_id GLOB 'book:*';
    CREATE UNIQUE INDEX book_offer_by_attempt ON book_offers('book:' || id);
    CREATE VIEW book_torrent_bindings AS
      SELECT b.torrent_id,b.book_id,o.id AS release_id,b.created_at
      FROM book_torrent_owners b
      LEFT JOIN lifecycle_acquisition_transfers x
        ON x.transfer_id='torrent:' || b.torrent_id AND x.acquisition_id GLOB 'book:*'
      LEFT JOIN book_offers o ON 'book:' || o.id=x.acquisition_id;
  `);
  for (const kind of ["movie", "tv"]) {
    db.exec(`
      DROP TABLE ${kind}_acquisition_downloads;
      CREATE UNIQUE INDEX ${kind}_key_by_attempt ON ${kind}_attempt_keys('${kind}:' || id);
      CREATE VIEW ${kind}_acquisition_downloads AS
        SELECT a.id AS acquisition_id,t.id AS torrent_id
        FROM lifecycle_acquisition_transfers x
        JOIN ${kind}_attempt_keys a ON '${kind}:' || a.id=x.acquisition_id
        JOIN torrent_keys t ON t.transfer_id=x.transfer_id;
    `);
  }
  // The normal source download is audited separately for independent seed
  // bytes. Any other registration may rely on the library file itself.
  db.exec(`
    CREATE VIEW lifecycle_seed_consumers AS
    SELECT k.id AS file_id, x.transfer_id
    FROM managed_content_file_keys k
    JOIN lifecycle_transfer_files x ON x.file_id=k.inventory_id
    WHERE NOT EXISTS (
      SELECT 1 FROM movie_version_files f JOIN movie_versions v ON v.id=f.version_id
      JOIN lifecycle_acquisition_transfers d ON d.acquisition_id='movie:' || v.acquisition_id
      WHERE f.file_id=k.id AND d.transfer_id=x.transfer_id
      UNION ALL
      SELECT 1 FROM tv_version_files f JOIN tv_versions v ON v.id=f.version_id
      JOIN lifecycle_acquisition_transfers d ON d.acquisition_id='tv:' || v.acquisition_id
      WHERE f.file_id=k.id AND d.transfer_id=x.transfer_id
    ) OR EXISTS (
      SELECT 1 FROM cross_seed_file_history h
      WHERE h.source_id=k.id AND 'torrent:' || h.torrent_id=x.transfer_id
    );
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
  if (new InventoryStore(db).attach(acquisition,transfer,new Date().toISOString()))
    refreshProofs(db, { torrentId: torrent });
  bindRelease(db, family, attempt, torrent);
}
