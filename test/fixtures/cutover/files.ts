import type { Database } from "bun:sqlite";

/** Only for the pre-cutover test fixture, after populating its inventory. */
export function migrateFiles(db: Database) {
  if (!db.inTransaction) throw new Error("File migration requires a transaction");

  // Keep the asset AUTOINCREMENT sequence, including deleted IDs referenced
  // by historical book-file receipts. The key allocates the ID before claim.
  db.exec(`
    ALTER TABLE asset_files RENAME TO asset_file_keys;
    ALTER TABLE asset_file_keys DROP COLUMN path;
    ALTER TABLE asset_file_keys DROP COLUMN size;
    ALTER TABLE asset_file_keys ADD COLUMN inventory_id TEXT AS ('asset:' || id)
      REFERENCES lifecycle_files(id) DEFERRABLE INITIALLY DEFERRED;
    CREATE UNIQUE INDEX asset_file_inventory ON asset_file_keys(inventory_id);
    CREATE TRIGGER delete_asset_file AFTER DELETE ON asset_file_keys BEGIN
      DELETE FROM lifecycle_files WHERE id=OLD.inventory_id;
    END;

    -- Rename first to retarget movie, TV and loss references, then rebuild
    -- without the inline UNIQUE constraint on the old relative_path.
    ALTER TABLE managed_content_files RENAME TO managed_content_file_keys;
    CREATE TABLE new_managed_content_file_keys(
      id TEXT PRIMARY KEY NOT NULL,
      probe_json TEXT NOT NULL,
      created_at TEXT NOT NULL,
      inventory_id TEXT AS ('managed:' || id) UNIQUE
        REFERENCES lifecycle_files(id) DEFERRABLE INITIALLY DEFERRED
    );
    INSERT INTO new_managed_content_file_keys(id,probe_json,created_at)
      SELECT id,probe_json,created_at FROM managed_content_file_keys;
    DROP TABLE managed_content_file_keys;
    ALTER TABLE new_managed_content_file_keys RENAME TO managed_content_file_keys;
    CREATE TRIGGER delete_managed_file AFTER DELETE ON managed_content_file_keys BEGIN
      DELETE FROM lifecycle_files WHERE id=OLD.inventory_id;
    END;
  `);
}

/** Inside the offline conversion, after importing transfer identities. */
export function migrateTransfers(db: Database) {
  if (!db.inTransaction) throw new Error("Transfer migration requires a transaction");
  if (db.query(`SELECT 1 FROM media_torrents m WHERE NOT EXISTS (
    SELECT 1 FROM lifecycle_transfers t WHERE t.id='torrent:' || m.id
      AND t.client_id=m.client_id AND t.native_id=m.native_id
  ) LIMIT 1`).get()) throw new Error("Transfer identity mismatch");

  // Retarget inbound numeric FKs before rebuilding away the inline identity UNIQUE.
  db.exec("ALTER TABLE media_torrents RENAME TO torrent_keys");
  const indexes = db.query<{ sql: string }, []>(`SELECT sql FROM sqlite_schema
    WHERE type='index' AND tbl_name='torrent_keys' AND sql IS NOT NULL`).all();
  // The key allocates the ID first; register() supplies its parent before commit.
  db.exec(`
    CREATE TABLE new_torrent_keys (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      transfer_id TEXT AS ('torrent:' || id) UNIQUE REFERENCES lifecycle_transfers(id) DEFERRABLE INITIALLY DEFERRED,
      location_json TEXT NOT NULL, offer_key TEXT NOT NULL, observation_json TEXT,
      backend TEXT, root_path TEXT, root_token TEXT, ownership_tag TEXT, stewardship_binding_json TEXT
    );
    INSERT INTO new_torrent_keys(id,location_json,offer_key,observation_json,backend,root_path,root_token,ownership_tag,stewardship_binding_json)
      SELECT id,location_json,offer_key,observation_json,backend,root_path,root_token,ownership_tag,stewardship_binding_json
      FROM torrent_keys;
    UPDATE sqlite_sequence SET seq=(SELECT seq FROM sqlite_sequence WHERE name='torrent_keys')
      WHERE name='new_torrent_keys' AND EXISTS(SELECT 1 FROM sqlite_sequence WHERE name='torrent_keys');
    DROP TABLE torrent_keys;
    ALTER TABLE new_torrent_keys RENAME TO torrent_keys;
    CREATE TRIGGER delete_torrent_transfer AFTER DELETE ON torrent_keys BEGIN
      DELETE FROM lifecycle_transfers WHERE id=OLD.transfer_id;
    END;
  `);
  for (const index of indexes) db.exec(index.sql);
}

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
  installSeedConsumers(db);
}

function installSeedConsumers(db: Database) {
  // The normal source download is audited separately for independent seed
  // bytes. Any other registration may rely on the library file itself.
  db.exec(`
    CREATE VIEW lifecycle_seed_consumers AS
    SELECT DISTINCT k.id AS file_id, x.transfer_id
    FROM managed_content_file_keys k JOIN lifecycle_seed_files x ON x.file_id=k.inventory_id;
  `);
}
