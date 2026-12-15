import type { Database } from "bun:sqlite";
import { usesLifecycle } from "./installation";

export function torrentSql(shared: boolean) {
  return {
    shared,
    keys: shared ? "torrent_keys" : "media_torrents",
    records: shared ? `(SELECT k.id,t.client_id,t.native_id,k.location_json,k.offer_key,k.observation_json,
      k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json
      FROM torrent_keys k JOIN lifecycle_transfers t ON t.id=k.transfer_id)` : "media_torrents",
  };
}

export function torrentReads(db: Database) {
  return torrentSql(usesLifecycle(db));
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
