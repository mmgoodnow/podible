import type { Database } from "bun:sqlite";

// Install once on an isolated destination. IDs are opaque: family adapters
// assign stable IDs to catalog objects; no query parses an ID to route work.
export function installDemand(db: Database) {
  if (!(db.query("PRAGMA foreign_keys").get() as { foreign_keys: number }).foreign_keys)
    throw new Error("Lifecycle storage requires foreign keys");
  createDemand(db);
}

function createDemand(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_works(
      id TEXT PRIMARY KEY, family TEXT NOT NULL
    ) STRICT;
    CREATE TABLE lifecycle_items(
      id TEXT PRIMARY KEY, work_id TEXT NOT NULL REFERENCES lifecycle_works,
      format TEXT NOT NULL, policy_key TEXT NOT NULL,
      evicted INTEGER NOT NULL DEFAULT 0 CHECK(evicted IN (0,1))
    ) STRICT;
    CREATE INDEX lifecycle_work_items ON lifecycle_items(work_id);
    CREATE TABLE lifecycle_requests(
      id TEXT PRIMARY KEY, source TEXT NOT NULL, user_id INTEGER,
      created_at TEXT NOT NULL, withdrawn_at TEXT
    ) STRICT;
    CREATE TABLE lifecycle_request_items(
      id TEXT NOT NULL REFERENCES lifecycle_requests ON DELETE CASCADE,
      item_id TEXT NOT NULL REFERENCES lifecycle_items,
      PRIMARY KEY(id,item_id)
    ) STRICT;
    CREATE INDEX lifecycle_item_claims ON lifecycle_request_items(item_id,id);
    CREATE VIEW lifecycle_demands AS
      SELECT r.id,m.item_id,r.source,r.user_id,r.created_at,r.withdrawn_at
      FROM lifecycle_requests r JOIN lifecycle_request_items m ON m.id=r.id;
    CREATE TABLE lifecycle_events(
      sequence INTEGER PRIMARY KEY, item_id TEXT NOT NULL REFERENCES lifecycle_items,
      event TEXT NOT NULL, reference TEXT NOT NULL, occurred_at TEXT NOT NULL
    ) STRICT;
    CREATE INDEX lifecycle_history ON lifecycle_events(item_id,sequence);
  `);
}

export function installAttempts(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_acquisitions(
      id TEXT PRIMARY KEY, reason TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('open','finished','cancelled')),
      created_at TEXT NOT NULL, finished_at TEXT,
      phase TEXT, error TEXT, updated_at TEXT,
      CHECK ((status='open') = (finished_at IS NULL))
    ) STRICT;
    CREATE TABLE lifecycle_acquisition_items(
      acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions,
      item_id TEXT NOT NULL REFERENCES lifecycle_items,
      PRIMARY KEY(acquisition_id,item_id)
    ) STRICT;
    CREATE INDEX lifecycle_item_attempts ON lifecycle_acquisition_items(item_id);
  `);
}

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
      createDemand(db);
      installAttempts(db);
      installInventory(db);
      installVersions(db);
      convert();
      if (db.query("PRAGMA foreign_key_check").get()) throw new Error("Lifecycle conversion broke a reference");
    }).immediate();
  } finally {
    db.exec(`PRAGMA foreign_keys=ON; PRAGMA legacy_alter_table=${legacy.legacy_alter_table}`);
  }
}

function installInventory(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_transfers(
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, native_id TEXT NOT NULL
    ) STRICT;
    CREATE UNIQUE INDEX lifecycle_transfer_identity ON lifecycle_transfers(client_id,native_id);
    CREATE TABLE lifecycle_acquisition_transfers(
      acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions,
      transfer_id TEXT NOT NULL REFERENCES lifecycle_transfers,
      PRIMARY KEY(acquisition_id,transfer_id)
    ) STRICT;
    CREATE INDEX lifecycle_transfer_attempts ON lifecycle_acquisition_transfers(transfer_id);
    CREATE TABLE lifecycle_files(
      id TEXT PRIMARY KEY, path TEXT NOT NULL, size_bytes INTEGER NOT NULL CHECK(size_bytes>=0)
    ) STRICT;
    CREATE TABLE lifecycle_transfer_files(
      transfer_id TEXT NOT NULL REFERENCES lifecycle_transfers ON DELETE CASCADE,
      file_id TEXT NOT NULL REFERENCES lifecycle_files ON DELETE CASCADE,
      PRIMARY KEY(transfer_id,file_id)
    ) STRICT;
    CREATE INDEX lifecycle_file_transfers ON lifecycle_transfer_files(file_id);
  `);
}

export function installLifecycle(db: Database) {
  installDemand(db);
  installAttempts(db);
  installInventory(db);
  installVersions(db);
}

function installVersions(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_releases(
      id TEXT PRIMARY KEY, provider TEXT NOT NULL, external_id TEXT
    ) STRICT;
    CREATE TABLE lifecycle_acquisition_releases(
      acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions ON DELETE CASCADE,
      release_id TEXT NOT NULL REFERENCES lifecycle_releases,
      PRIMARY KEY(acquisition_id,release_id)
    ) STRICT;
    CREATE INDEX lifecycle_release_attempts ON lifecycle_acquisition_releases(release_id);
    CREATE TABLE lifecycle_versions(
      id TEXT PRIMARY KEY, acquisition_id TEXT REFERENCES lifecycle_acquisitions, created_at TEXT NOT NULL
    ) STRICT;
    CREATE TABLE lifecycle_version_items(
      version_id TEXT NOT NULL REFERENCES lifecycle_versions ON DELETE CASCADE,
      item_id TEXT NOT NULL REFERENCES lifecycle_items,
      PRIMARY KEY(version_id,item_id)
    ) STRICT;
    CREATE INDEX lifecycle_item_versions ON lifecycle_version_items(item_id);
    CREATE TABLE lifecycle_version_files(
      version_id TEXT NOT NULL, item_id TEXT NOT NULL,
      file_id TEXT NOT NULL REFERENCES lifecycle_files ON DELETE CASCADE, sequence INTEGER NOT NULL,
      PRIMARY KEY(version_id,item_id,file_id),
      FOREIGN KEY(version_id,item_id) REFERENCES lifecycle_version_items ON DELETE CASCADE
    ) STRICT;
    CREATE INDEX lifecycle_file_versions ON lifecycle_version_files(file_id);
    CREATE TABLE lifecycle_file_sources(
      version_id TEXT NOT NULL, item_id TEXT NOT NULL, file_id TEXT NOT NULL,
      acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions,
      PRIMARY KEY(version_id,item_id,file_id),
      FOREIGN KEY(version_id,item_id,file_id) REFERENCES lifecycle_version_files ON DELETE CASCADE
    ) STRICT;
    CREATE TABLE lifecycle_publications(
      item_id TEXT NOT NULL, version_id TEXT NOT NULL,
      status TEXT NOT NULL CHECK(status IN ('active','staged')),
      PRIMARY KEY(item_id,status),
      FOREIGN KEY(version_id,item_id) REFERENCES lifecycle_version_items ON DELETE CASCADE
    ) STRICT;
    CREATE INDEX lifecycle_version_publications ON lifecycle_publications(version_id,status);
    CREATE TABLE lifecycle_publication_scopes(
      id TEXT PRIMARY KEY, revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0)
    ) STRICT;
    CREATE TABLE lifecycle_publication_intents(
      scope TEXT PRIMARY KEY REFERENCES lifecycle_publication_scopes,
      expected_revision INTEGER NOT NULL CHECK(expected_revision>=0), created_at TEXT NOT NULL
    ) STRICT;
  `);
}
