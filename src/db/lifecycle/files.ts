import type { Database } from "bun:sqlite";

/** The offline converter has populated inventory and disabled FK enforcement. */
export function migrateFiles(db: Database) {
  if (!db.inTransaction) throw new Error("File migration requires a transaction");

  // Older installations appended source_path instead of creating it after path.
  // Keep SELECT * in the original order on either schema.
  const assetColumns = db.query<{ name: string }, []>("PRAGMA table_info(asset_files)").all()
    .map(({ name }) => {
      if (name === "path") return "f.path";
      if (name === "size") return "f.size_bytes AS size";
      return `k."${name.replaceAll('"', '""')}"`;
    }).join(",");

  // Keep the asset AUTOINCREMENT sequence, including deleted IDs referenced
  // by historical book-file receipts. The key allocates the ID before claim.
  db.exec(`
    ALTER TABLE asset_files RENAME TO asset_file_keys;
    ALTER TABLE asset_file_keys DROP COLUMN path;
    ALTER TABLE asset_file_keys DROP COLUMN size;
    ALTER TABLE asset_file_keys ADD COLUMN inventory_id TEXT AS ('asset:' || id)
      REFERENCES lifecycle_files(id) DEFERRABLE INITIALLY DEFERRED;
    CREATE UNIQUE INDEX asset_file_inventory ON asset_file_keys(inventory_id);
    CREATE VIEW asset_files AS
      SELECT ${assetColumns} FROM asset_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id;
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
    CREATE VIEW managed_content_files AS
      SELECT k.id,f.path AS relative_path,f.size_bytes,k.probe_json,k.created_at
      FROM managed_content_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id;
    CREATE TRIGGER delete_managed_file AFTER DELETE ON managed_content_file_keys BEGIN
      DELETE FROM lifecycle_files WHERE id=OLD.inventory_id;
    END;
  `);
}
