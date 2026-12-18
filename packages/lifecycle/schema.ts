import { rankingsSchema, migrateRankingStore } from "./rankings";
import { recoveriesSchema, migrateRecoveryStore } from "./recoveries";
import { selectionsSchema, migrateSelectionStore } from "./selections";
import { reuseSchema, migrateReuse } from "./reuse";
import type { Database } from "bun:sqlite";
import { installRegistrationJournal } from "./registration";

export const retentionResources = `
CREATE TABLE IF NOT EXISTS retention_resources (
  namespace TEXT NOT NULL CHECK (length(namespace) BETWEEN 1 AND 64),
  resource_id TEXT NOT NULL CHECK (length(resource_id) BETWEEN 1 AND 256),
  desired_presence TEXT NOT NULL CHECK (desired_presence IN ('present','evicted')),
  actual_presence TEXT NOT NULL CHECK (actual_presence IN ('present','missing','unknown')),
  revision INTEGER NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
  updated_at TEXT NOT NULL,
  PRIMARY KEY(namespace,resource_id)
);`;

export const directSuspensions = `
  SELECT resource_id AS item_id FROM retention_resources
  WHERE namespace='item' AND desired_presence='evicted'`;

export const decisionEvents = "event IN ('candidate-selected','candidate-rejected')";
export const decisionOwner = "CASE WHEN json_valid(reference) THEN reference ->> '$.acquisitionId' END";

// Only decisions carry an acquisition reference. Do not parse other event
// payloads or scan every item in the library on an Activity poll or scrape.
export function indexDecisions(db: Database) {
  db.exec(`
    CREATE INDEX IF NOT EXISTS lifecycle_decisions_by_attempt
      ON lifecycle_events((${decisionOwner}),sequence) WHERE ${decisionEvents};
    CREATE INDEX IF NOT EXISTS lifecycle_recent_decisions
      ON lifecycle_events(occurred_at) WHERE ${decisionEvents};
  `);
}

function createDemand(db: Database) {
  // The admission journal can precede a transfer (e.g. an add whose
  // acknowledgement was lost). Keep existing registrations on conversion.
  db.exec(`CREATE TABLE IF NOT EXISTS app_state (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
)`);
  installRegistrationJournal(db);
  db.exec(`
    ${retentionResources}
    CREATE VIEW lifecycle_suspensions AS ${directSuspensions};
    CREATE TABLE lifecycle_works(
      id TEXT PRIMARY KEY, family TEXT NOT NULL
    ) STRICT;
    CREATE TABLE lifecycle_items(
      id TEXT PRIMARY KEY, work_id TEXT NOT NULL REFERENCES lifecycle_works,
      format TEXT NOT NULL, policy_key TEXT NOT NULL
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
  indexDecisions(db);
}

export const reservationColumn = "reserved INTEGER NOT NULL DEFAULT 1 CHECK(reserved IN (0,1))";
export const authorizationColumn = "required_request_id TEXT REFERENCES lifecycle_requests(id)";
export const authorityColumn = "authority TEXT NOT NULL DEFAULT 'unknown' CHECK (authority IN ('request','independent','both','unknown'))";
export const coverageColumn = "reservation_manifest TEXT CHECK(reservation_manifest IS NULL OR json_type(reservation_manifest)='array')";
export const authorizationIndex = "CREATE INDEX lifecycle_required_request ON lifecycle_acquisitions(required_request_id) WHERE required_request_id IS NOT NULL";

// Removing a catalog entry must not erase the authority needed to finish
// seeding its files. The work identifier therefore survives as a tombstone.
export const transferCustodySchema = `
  CREATE TABLE lifecycle_transfer_custody(
    transfer_id TEXT PRIMARY KEY REFERENCES lifecycle_transfers(id),
    work_id TEXT NOT NULL, created_at TEXT NOT NULL
  ) STRICT;
  CREATE INDEX lifecycle_custody_by_work ON lifecycle_transfer_custody(work_id);
`;

function installAttempts(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_acquisitions(
      id TEXT PRIMARY KEY, reason TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('open','finished','cancelled')),
      created_at TEXT NOT NULL, finished_at TEXT,
      phase TEXT, error TEXT, updated_at TEXT,
      decision_json TEXT,
      ${authorizationColumn},
      ${authorityColumn},
      ${coverageColumn},
      CHECK ((status='open') = (finished_at IS NULL))
    ) STRICT;
    ${authorizationIndex};
    CREATE TABLE lifecycle_acquisition_items(
      acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions,
      item_id TEXT NOT NULL REFERENCES lifecycle_items,
      ${reservationColumn},
      PRIMARY KEY(acquisition_id,item_id)
    ) STRICT;
    CREATE INDEX lifecycle_item_attempts ON lifecycle_acquisition_items(item_id);
  `);
}

const registrationColumns = [
  "location_json TEXT", "offer_key TEXT", "observation_json TEXT",
  `registration_id INTEGER CHECK(
    (registration_id IS NULL AND location_json IS NULL AND offer_key IS NULL AND observation_json IS NULL)
    OR (registration_id IS NOT NULL AND registration_id>0 AND id='torrent:'||registration_id
      AND location_json IS NOT NULL AND offer_key IS NOT NULL))`,
];
const registrationSchema = `
    CREATE UNIQUE INDEX lifecycle_registration ON lifecycle_transfers(registration_id);
    CREATE INDEX torrent_by_offer ON lifecycle_transfers(offer_key);
    CREATE TABLE lifecycle_transfer_sequence(issued INTEGER NOT NULL CHECK(issued>=0)) STRICT;
    CREATE UNIQUE INDEX lifecycle_single_sequence ON lifecycle_transfer_sequence((1));
  `;

export function installRegistrations(db: Database) {
  for (const column of registrationColumns)
    db.exec("ALTER TABLE lifecycle_transfers ADD COLUMN " + column);
  db.exec(registrationSchema);
}

function installInventory(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_transfers(
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, native_id TEXT NOT NULL, consumer_manifest TEXT,
      backend TEXT, root_path TEXT, root_token TEXT, ownership_tag TEXT, stewardship_binding_json TEXT,
      layout_json TEXT CHECK(layout_json IS NULL OR json_valid(layout_json)),
      ${registrationColumns.join(", ")}
    ) STRICT;
    ${registrationSchema}
    ${transferCustodySchema}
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
  `);
  installSeedFiles(db);
}

// A seed may precede adoption of a file. Preserve the historical order even
// for missing catalog keys, but never expose a pending claim as a file link.
export function installSeedFiles(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_seed_files(
      transfer_id TEXT REFERENCES lifecycle_transfers,
      file_id TEXT REFERENCES lifecycle_files ON DELETE SET NULL,
      acquisition_id TEXT,
      operation_id TEXT, seeded_at TEXT, source_key TEXT, registration_no INTEGER,
      pending_file TEXT,
      CHECK((operation_id IS NULL AND seeded_at IS NULL AND source_key IS NULL AND registration_no IS NULL
          AND transfer_id IS NOT NULL AND file_id IS NOT NULL AND pending_file IS NULL)
        OR (operation_id IS NOT NULL AND source_key IS NOT NULL AND registration_no IS NOT NULL)),
      CHECK(pending_file IS NULL OR (file_id IS NULL AND transfer_id IS NOT NULL)),
      CHECK(acquisition_id IS NULL OR (transfer_id IS NOT NULL AND file_id IS NOT NULL)),
      FOREIGN KEY(acquisition_id,transfer_id) REFERENCES lifecycle_acquisition_transfers,
      UNIQUE(source_key,registration_no),
      UNIQUE(transfer_id,file_id,acquisition_id)
    ) STRICT;
    CREATE UNIQUE INDEX lifecycle_imported_seeds ON lifecycle_seed_files(transfer_id,file_id)
      WHERE acquisition_id IS NULL;
    CREATE INDEX lifecycle_seed_consumers_by_file ON lifecycle_seed_files(file_id);
    CREATE INDEX lifecycle_seed_operations ON lifecycle_seed_files(operation_id);
    CREATE INDEX lifecycle_seed_order ON lifecycle_seed_files(source_key,seeded_at,registration_no);
    CREATE INDEX lifecycle_pending_seed_files ON lifecycle_seed_files(pending_file) WHERE pending_file IS NOT NULL;
  `);
}

export function installTransferFiles(db: Database) {
  db.exec(`
    CREATE VIEW lifecycle_transfer_files AS
      SELECT t.transfer_id,s.file_id FROM lifecycle_version_transfers t
      JOIN lifecycle_file_sources s USING(version_id,acquisition_id,part)
      UNION SELECT transfer_id,file_id FROM lifecycle_seed_files
        WHERE transfer_id IS NOT NULL AND file_id IS NOT NULL;
  `);
}

// Planned slots are reservations, not proof that files exist. The latter
// still requires inspection and the inventory's version/file sources.
export function installParts(db: Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_choices(
    id TEXT PRIMARY KEY, owner_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    version_id TEXT UNIQUE REFERENCES lifecycle_versions(id) ON DELETE CASCADE,
    parts INTEGER NOT NULL CHECK(parts>1)
  ) STRICT;
  CREATE TABLE IF NOT EXISTS lifecycle_choice_parts(
    choice_id TEXT NOT NULL REFERENCES lifecycle_choices(id) ON DELETE CASCADE,
    position INTEGER NOT NULL CHECK(position>=0), offer TEXT NOT NULL,
    writer_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    release_id TEXT, transfer_id TEXT, role TEXT CHECK(role IN ('inline','delegate','replaced')),
    PRIMARY KEY(choice_id,position), UNIQUE(choice_id,offer), UNIQUE(choice_id,transfer_id),
    CHECK((release_id IS NULL)=(transfer_id IS NULL)),
    CHECK((release_id IS NULL)=(role IS NULL)),
    CHECK(writer_job_id IS NULL OR release_id IS NOT NULL)
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_choice_writers ON lifecycle_choice_parts(writer_job_id);
  CREATE UNIQUE INDEX IF NOT EXISTS lifecycle_current_delegate ON lifecycle_choice_parts(release_id)
    WHERE role='delegate';`);
}

// A slot reserves a place in an ordered choice. A destination is the
// immutable grant to one writer, including after that slot is reassigned.
// Neither is proof of an output: that still requires the file inventory.
export const destinationSchema = `CREATE TABLE lifecycle_writer_destinations(
  job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
  acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions ON DELETE CASCADE,
  version_id TEXT REFERENCES lifecycle_versions ON DELETE CASCADE,
  position INTEGER CHECK(position>=0),
  transfer_id TEXT REFERENCES lifecycle_transfers ON DELETE CASCADE,
  purpose TEXT NOT NULL CHECK(purpose IN ('allocate','report','selection','specific','repair')),
  requested_by INTEGER REFERENCES jobs(id) ON DELETE CASCADE,
  review_first INTEGER NOT NULL CHECK(review_first IN (0,1)),
  CHECK((version_id IS NULL)=(position IS NULL)),
  CHECK((version_id IS NULL)=(purpose IN ('allocate','report'))),
  CHECK((requested_by IS NOT NULL)=(purpose IN ('specific','repair'))),
  CHECK(requested_by<job_id)
) STRICT;
CREATE INDEX lifecycle_destination_versions ON lifecycle_writer_destinations(version_id,position);`;

// Imports are inventory, not authority to write to an existing seed or
// promises of playback. File and transfer identities survive a later rescan.
export function installImports(db:Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS lifecycle_imports(
    id TEXT PRIMARY KEY, transfer_id TEXT REFERENCES lifecycle_transfers,
    file_id TEXT REFERENCES lifecycle_files, label TEXT NOT NULL,
    evidence TEXT NOT NULL, matched_file TEXT REFERENCES lifecycle_files ON DELETE SET NULL,
    confirmed_item TEXT REFERENCES lifecycle_items ON DELETE SET NULL
  ) STRICT;
  CREATE INDEX IF NOT EXISTS lifecycle_import_transfer ON lifecycle_imports(transfer_id);`);
}

export function installCheckpoints(db: Database) {
  db.exec(rankingsSchema + recoveriesSchema + selectionsSchema + reuseSchema);
}

export function migrateCheckpoints(db: Database) {
  if (!db.inTransaction) throw Error("Checkpoint conversion must be atomic");
  migrateRankingStore(db);
  migrateRecoveryStore(db);
  migrateSelectionStore(db);
  migrateReuse(db);
}

export function installLifecycle(db: Database) {
  installCheckpoints(db);
  installImports(db);
  createDemand(db);
  installAttempts(db);
  installInventory(db);
  installVersions(db);
}

// A registration can be advertised under different offers. Record which
// release actually supplied each contribution, not just which ones we tried.
export function installVersionOrigins(db: Database) {
  db.exec(`
    CREATE TABLE lifecycle_version_transfers(
      version_id TEXT NOT NULL REFERENCES lifecycle_versions ON DELETE CASCADE,
      acquisition_id TEXT NOT NULL, transfer_id TEXT NOT NULL,
      part INTEGER NOT NULL DEFAULT 0 CHECK(part>=0),
      PRIMARY KEY(version_id,acquisition_id,part),
      FOREIGN KEY(acquisition_id,transfer_id) REFERENCES lifecycle_acquisition_transfers
    ) STRICT;
    CREATE INDEX lifecycle_transfer_versions ON lifecycle_version_transfers(transfer_id,acquisition_id);
    CREATE TABLE lifecycle_version_releases(
      version_id TEXT NOT NULL, acquisition_id TEXT NOT NULL, release_id TEXT NOT NULL,
      part INTEGER NOT NULL DEFAULT 0 CHECK(part>=0),
      PRIMARY KEY(version_id,acquisition_id,part),
      FOREIGN KEY(version_id,acquisition_id,part) REFERENCES lifecycle_version_transfers ON DELETE CASCADE,
      FOREIGN KEY(acquisition_id,release_id) REFERENCES lifecycle_acquisition_releases ON DELETE CASCADE
    ) STRICT;
    CREATE INDEX lifecycle_release_versions ON lifecycle_version_releases(acquisition_id,release_id);
  `);
}

export const publicationScopeColumn = "scope TEXT REFERENCES lifecycle_publication_intents(scope) CHECK(scope IS NULL OR status='staged')";
export const publisherColumn = "publisher_id TEXT REFERENCES lifecycle_acquisitions";
export const coordinatorColumn = "coordinator_id TEXT REFERENCES lifecycle_acquisitions";
export const publicationBatches = `
    CREATE TABLE lifecycle_publication_intents(
      scope TEXT PRIMARY KEY REFERENCES lifecycle_publication_scopes,
      expected_revision INTEGER NOT NULL CHECK(expected_revision>=0), created_at TEXT NOT NULL,
      version_id TEXT NOT NULL REFERENCES lifecycle_versions,
      item_count INTEGER NOT NULL CHECK(item_count>0),
      ${publisherColumn}
    ) STRICT;
    CREATE INDEX lifecycle_staged_scope ON lifecycle_publications(scope) WHERE scope IS NOT NULL;`;

// Independent memberships do not say which release was registered on
// which transfer. A shared registration can serve several distinct offers.
export const sourcePairSchema = `
  CREATE TABLE lifecycle_source_pairs(
    acquisition_id TEXT NOT NULL, transfer_id TEXT NOT NULL, release_id TEXT NOT NULL,
    PRIMARY KEY(acquisition_id,transfer_id,release_id),
    FOREIGN KEY(acquisition_id,transfer_id) REFERENCES lifecycle_acquisition_transfers ON DELETE CASCADE,
    FOREIGN KEY(acquisition_id,release_id) REFERENCES lifecycle_acquisition_releases ON DELETE CASCADE
  ) STRICT;
  CREATE INDEX lifecycle_pairs_by_release ON lifecycle_source_pairs(release_id,acquisition_id);`;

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
      id TEXT PRIMARY KEY, acquisition_id TEXT REFERENCES lifecycle_acquisitions, created_at TEXT NOT NULL,
      file_manifest TEXT,
      ${coordinatorColumn}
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
      part INTEGER NOT NULL DEFAULT 0 CHECK(part>=0),
      PRIMARY KEY(version_id,item_id,file_id),
      FOREIGN KEY(version_id,item_id,file_id) REFERENCES lifecycle_version_files ON DELETE CASCADE
    ) STRICT;
    CREATE INDEX lifecycle_version_sources ON lifecycle_file_sources(version_id,acquisition_id,file_id);
    CREATE INDEX lifecycle_source_versions ON lifecycle_file_sources(acquisition_id,version_id);
    -- Contradictory or incomplete historical evidence blocks retirement but
    -- cannot establish ownership. NULL identity means the scope is unknown.
    CREATE TABLE lifecycle_origin_holds(
      version_id TEXT PRIMARY KEY REFERENCES lifecycle_versions ON DELETE CASCADE,
      client_id TEXT, native_id TEXT,
      expected_transfer TEXT REFERENCES lifecycle_transfers(id), expected_release TEXT
    ) STRICT;
    CREATE INDEX lifecycle_held_transfers ON lifecycle_origin_holds(client_id,native_id);
    CREATE TABLE lifecycle_publications(
      item_id TEXT NOT NULL, version_id TEXT NOT NULL,
      status TEXT NOT NULL CHECK(status IN ('active','staged')),
      ${publicationScopeColumn},
      ${publisherColumn},
      PRIMARY KEY(item_id,status),
      FOREIGN KEY(version_id,item_id) REFERENCES lifecycle_version_items ON DELETE CASCADE
    ) STRICT;
    CREATE INDEX lifecycle_version_publications ON lifecycle_publications(version_id,status);
    CREATE TABLE lifecycle_publication_scopes(
      id TEXT PRIMARY KEY, revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0)
    ) STRICT;
    ${publicationBatches}
  `);
  db.exec(sourcePairSchema);
  installVersionOrigins(db);
  installTransferFiles(db);
  installParts(db);
  db.exec(destinationSchema);
}
