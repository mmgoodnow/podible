import { mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { defaultVideoQualityPolicy } from "@podible/video/quality";

import { Database } from "bun:sqlite";
import { indexDecisions, installLifecycle } from "@podible/lifecycle/schema";
import { markInstalled, usesLifecycle } from "./db/lifecycle/installation";
import { installDestinations } from "./db/lifecycle/writer-destinations";
import { upgradeInstallation } from "./db/lifecycle/upgrade";
import { installHandoffs } from "./db/lifecycle/job-links";
import { indexReuseOffers } from "./db/reuse-offers";
import { MOVIES_SCHEMA_SQL } from "./movies/schema";
import { MOVIE_SHADOW_SCHEMA_SQL } from "./movies/shadow-repo";
import { MOVIE_SEERR_SCHEMA_SQL } from "./movies/seerr-repo";
import { RELEASE_INBOX_SCHEMA_SQL } from "./media/release-inbox-schema";
import { RELEASE_FEED_HISTORY_SQL } from "./media/release-feed-history";
import { BOOK_TORRENTS_SCHEMA_SQL } from "./media/book-torrents-schema";
import { consolidateBookTorrentRecords } from "./media/torrent-records-schema";
import { backfillStewardshipStatusIndex } from "./media/stewardship-status-index";
import { TV_SCHEMA_SQL } from "./tv/schema";
import { RETENTION_SCHEMA_SQL } from "./media/retention-schema";
import { RETENTION_EXECUTION_SCHEMA_SQL } from "./media/retention-execution-schema";
import { TV_SHADOW_SCHEMA_SQL } from "./tv/shadow-repo";
import { CONTENT_LOSS_SCHEMA_SQL } from "./media/content-loss";
import { TV_RETENTION_SCHEMA_SQL } from "./media/tv-retention-repo";
import { TRANSFER_METRICS_SCHEMA_SQL } from "./media/transfer-metrics-schema";
import { SCREEN_ISSUES_SCHEMA_SQL } from "./issues/schema";

const SCHEMA_MIGRATION_ID = 1;
const GUID_MIGRATION_ID = 2;
const JOB_TYPE_MIGRATION_ID = 3;
const ASSET_FILE_SOURCE_PATH_MIGRATION_ID = 4;
const TORRENT_CACHE_MIGRATION_ID = 5;
const REMOVE_TRANSCODE_JOB_TYPE_MIGRATION_ID = 6;
const CHAPTER_ANALYSIS_MIGRATION_ID = 7;
const ASSET_TRANSCRIPTS_MIGRATION_ID = 8;
const USERS_AND_SESSIONS_MIGRATION_ID = 9;
const LOCAL_USERS_PROVIDER_MIGRATION_ID = 10;
const PLEX_LOGIN_ATTEMPTS_MIGRATION_ID = 11;
const BOOK_WORD_COUNT_MIGRATION_ID = 12;
const APP_AUTH_MIGRATION_ID = 13;
const APP_STATE_MIGRATION_ID = 14;
const ASSET_TRANSCRIPT_PATH_MIGRATION_ID = 15;
const MANIFESTATIONS_MIGRATION_ID = 16;
const PRUNE_EMPTY_MANIFESTATIONS_MIGRATION_ID = 17;
const RELEASE_SEARCHES_MIGRATION_ID = 18;
const DOMAIN_DECISION_NOTES_MIGRATION_ID = 19;
const MANIFESTATION_CHAPTER_ANALYSIS_MIGRATION_ID = 20;
const DROP_TRANSCRIPT_FINGERPRINT_MIGRATION_ID = 21;
const MANIFESTATION_TRANSCRIPTS_MIGRATION_ID = 22;
const DROP_ASSET_EBOOK_KIND_MIGRATION_ID = 23;
const BOOK_ADDED_BY_USER_MIGRATION_ID = 24;
const MANIFESTATION_LANGUAGE_MIGRATION_ID = 25;
const COVER_GENERATION_JOB_TYPE_MIGRATION_ID = 26;
const BOOK_SERIES_MIGRATION_ID = 27;
const OPENLIBRARY_METADATA_HYDRATION_MIGRATION_ID = 28;
const DURABLE_SESSIONS_MIGRATION_ID = 29;
const DURABLE_MEDIA_EXECUTION_MIGRATION_ID = 30;
const CANCELLED_EXECUTION_RETRY_MIGRATION_ID = 31;
const GENERIC_EXECUTION_TYPES_MIGRATION_ID = 32;
const EXECUTION_COMMAND_OUTBOX_MIGRATION_ID = 33;

const BASE_SCHEMA_SQL = `
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS books (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  title TEXT NOT NULL,
  author TEXT NOT NULL,
  cover_path TEXT NULL,
  duration_ms INTEGER NULL,
  word_count INTEGER NULL,
  added_by_user_id INTEGER NULL,
  added_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  published_at TEXT NULL,
  description TEXT NULL,
  description_html TEXT NULL,
  language TEXT NULL,
  identifiers_json TEXT NULL,
  series_json TEXT NULL,
  openlibrary_metadata_version INTEGER NOT NULL DEFAULT 0,
  openlibrary_hydrated_at TEXT NULL
);

CREATE TABLE IF NOT EXISTS releases (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  book_id INTEGER NOT NULL,
  provider TEXT NOT NULL,
  provider_guid TEXT NULL,
  title TEXT NOT NULL,
  media_type TEXT NOT NULL CHECK (media_type IN ('audio', 'ebook')),
  info_hash TEXT NOT NULL,
  size_bytes INTEGER NULL,
  url TEXT NOT NULL,
  snatched_at TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('snatched', 'downloading', 'downloaded', 'imported', 'failed')),
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS assets (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  book_id INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('single', 'multi')),
  mime TEXT NOT NULL,
  total_size INTEGER NOT NULL,
  duration_ms INTEGER NULL,
  source_release_id INTEGER NULL,
  import_note TEXT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
  FOREIGN KEY (source_release_id) REFERENCES releases(id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS asset_files (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  asset_id INTEGER NOT NULL,
  path TEXT NOT NULL,
  source_path TEXT NULL,
  size INTEGER NOT NULL,
  start INTEGER NOT NULL,
  end INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL,
  title TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (asset_id) REFERENCES assets(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL CHECK (type IN ('full_library_refresh', 'acquire', 'download', 'import', 'reconcile', 'chapter_analysis', 'cover_generation', 'metadata_hydration')),
  status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  book_id INTEGER NULL,
  release_id INTEGER NULL,
  payload_json TEXT NULL,
  error TEXT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_run_at TEXT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
  FOREIGN KEY (release_id) REFERENCES releases(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS chapter_analysis (
  manifestation_id INTEGER PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
  source TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  chapters_json TEXT NULL,
  debug_json TEXT NULL,
  resolved_boundary_count INTEGER NOT NULL DEFAULT 0,
  total_boundary_count INTEGER NOT NULL DEFAULT 0,
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (manifestation_id) REFERENCES manifestations(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS manifestation_transcripts (
  manifestation_id INTEGER PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
  source TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  transcript_path TEXT NULL,
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (manifestation_id) REFERENCES manifestations(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS users (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  provider TEXT NOT NULL CHECK (provider IN ('plex', 'local')),
  provider_user_id TEXT NOT NULL,
  username TEXT NOT NULL,
  display_name TEXT NULL,
  thumb_url TEXT NULL,
  is_admin INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('browser', 'app')) DEFAULT 'browser',
  token_hash TEXT NOT NULL,
  expires_at TEXT NULL,
  created_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS plex_login_attempts (
  pin_id INTEGER PRIMARY KEY,
  client_identifier TEXT NOT NULL,
  public_jwk_json TEXT NOT NULL,
  private_key_pkcs8 TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  value_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS torrent_cache (
  key TEXT PRIMARY KEY,
  provider TEXT NULL,
  provider_guid TEXT NULL,
  url TEXT NOT NULL,
  info_hash TEXT NULL,
  torrent_bytes BLOB NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schema_migrations (
  id INTEGER PRIMARY KEY,
  applied_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_books_added_at ON books(added_at);
CREATE INDEX IF NOT EXISTS idx_releases_book_status ON releases(book_id, status);
CREATE INDEX IF NOT EXISTS idx_releases_book_media ON releases(book_id, media_type);
CREATE INDEX IF NOT EXISTS idx_releases_info_hash ON releases(info_hash);
CREATE INDEX IF NOT EXISTS idx_releases_provider_guid ON releases(provider, provider_guid);
CREATE INDEX IF NOT EXISTS idx_releases_url ON releases(url);
CREATE INDEX IF NOT EXISTS idx_assets_book_created ON assets(book_id, created_at);
CREATE INDEX IF NOT EXISTS idx_asset_files_asset_start ON asset_files(asset_id, start);
CREATE INDEX IF NOT EXISTS idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);
CREATE INDEX IF NOT EXISTS idx_torrent_cache_provider_guid ON torrent_cache(provider, provider_guid);
CREATE INDEX IF NOT EXISTS idx_torrent_cache_url ON torrent_cache(url);
CREATE UNIQUE INDEX IF NOT EXISTS ux_releases_info_hash ON releases(info_hash);
CREATE UNIQUE INDEX IF NOT EXISTS ux_releases_provider_guid ON releases(provider, provider_guid) WHERE provider_guid IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS ux_users_provider_user ON users(provider, provider_user_id);
CREATE UNIQUE INDEX IF NOT EXISTS ux_sessions_token_hash ON sessions(token_hash);
CREATE INDEX IF NOT EXISTS idx_sessions_user_id ON sessions(user_id);
CREATE INDEX IF NOT EXISTS idx_sessions_expires_at ON sessions(expires_at);
CREATE INDEX IF NOT EXISTS idx_plex_login_attempts_created_at ON plex_login_attempts(created_at);

CREATE TABLE IF NOT EXISTS app_login_attempts (
  id TEXT PRIMARY KEY,
  redirect_uri TEXT NOT NULL,
  state TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS auth_codes (
  code_hash TEXT PRIMARY KEY,
  user_id INTEGER NOT NULL,
  attempt_id TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  used_at TEXT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
  FOREIGN KEY (attempt_id) REFERENCES app_login_attempts(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_app_login_attempts_expires_at ON app_login_attempts(expires_at);
CREATE INDEX IF NOT EXISTS idx_auth_codes_attempt_id ON auth_codes(attempt_id);
CREATE INDEX IF NOT EXISTS idx_auth_codes_expires_at ON auth_codes(expires_at);

CREATE TABLE IF NOT EXISTS app_state (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
`;

function hasColumn(db: Database, table: string, column: string): boolean {
  const rows = db.query(`PRAGMA table_info(${table})`).all() as Array<{ name: string }>;
  return rows.some((row) => row.name === column);
}

function applyGuidMigration(db: Database): void {
  if (!hasColumn(db, "releases", "provider_guid")) {
    db.exec("ALTER TABLE releases ADD COLUMN provider_guid TEXT NULL");
  }
  db.exec("CREATE INDEX IF NOT EXISTS idx_releases_provider_guid ON releases(provider, provider_guid)");
  db.exec(
    "CREATE UNIQUE INDEX IF NOT EXISTS ux_releases_provider_guid ON releases(provider, provider_guid) WHERE provider_guid IS NOT NULL"
  );
}

function applyJobTypeMigration(db: Database): void {
  db.exec(`
CREATE TABLE jobs_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL CHECK (type IN ('full_library_refresh', 'acquire', 'download', 'import', 'reconcile')),
  status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  book_id INTEGER NULL,
  release_id INTEGER NULL,
  payload_json TEXT NULL,
  error TEXT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_run_at TEXT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
  FOREIGN KEY (release_id) REFERENCES releases(id) ON DELETE CASCADE
);

INSERT INTO jobs_new (
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
)
SELECT
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
FROM jobs;

DROP TABLE jobs;
ALTER TABLE jobs_new RENAME TO jobs;

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);
`);
}

function applyAssetFileSourcePathMigration(db: Database): void {
  if (!hasColumn(db, "asset_files", "source_path")) {
    db.exec("ALTER TABLE asset_files ADD COLUMN source_path TEXT NULL");
  }
}

function applyTorrentCacheMigration(db: Database): void {
  db.exec(`
CREATE TABLE IF NOT EXISTS torrent_cache (
  key TEXT PRIMARY KEY,
  provider TEXT NULL,
  provider_guid TEXT NULL,
  url TEXT NOT NULL,
  info_hash TEXT NULL,
  torrent_bytes BLOB NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_torrent_cache_provider_guid ON torrent_cache(provider, provider_guid);
CREATE INDEX IF NOT EXISTS idx_torrent_cache_url ON torrent_cache(url);
`);
}

function applyRemoveTranscodeJobTypeMigration(db: Database): void {
  db.exec(`
CREATE TABLE jobs_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL CHECK (type IN ('full_library_refresh', 'acquire', 'download', 'import', 'reconcile')),
  status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  book_id INTEGER NULL,
  release_id INTEGER NULL,
  payload_json TEXT NULL,
  error TEXT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_run_at TEXT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
  FOREIGN KEY (release_id) REFERENCES releases(id) ON DELETE CASCADE
);

INSERT INTO jobs_new (
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
)
SELECT
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
FROM jobs
WHERE type <> 'transcode';

DROP TABLE jobs;
ALTER TABLE jobs_new RENAME TO jobs;

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);
`);
}

function applyChapterAnalysisMigration(db: Database): void {
  db.exec(`
CREATE TABLE jobs_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL CHECK (type IN ('full_library_refresh', 'acquire', 'download', 'import', 'reconcile', 'chapter_analysis', 'cover_generation')),
  status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  book_id INTEGER NULL,
  release_id INTEGER NULL,
  payload_json TEXT NULL,
  error TEXT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_run_at TEXT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
  FOREIGN KEY (release_id) REFERENCES releases(id) ON DELETE CASCADE
);

INSERT INTO jobs_new (
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
)
SELECT
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
FROM jobs;

DROP TABLE jobs;
ALTER TABLE jobs_new RENAME TO jobs;

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);

CREATE TABLE IF NOT EXISTS chapter_analysis (
  manifestation_id INTEGER PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
  source TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  transcript_fingerprint TEXT NULL,
  chapters_json TEXT NULL,
  debug_json TEXT NULL,
  resolved_boundary_count INTEGER NOT NULL DEFAULT 0,
  total_boundary_count INTEGER NOT NULL DEFAULT 0,
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (manifestation_id) REFERENCES manifestations(id) ON DELETE CASCADE
);
`);
}

function applyAssetTranscriptsMigration(db: Database): void {
  if (!hasColumn(db, "chapter_analysis", "transcript_fingerprint")) {
    db.exec("ALTER TABLE chapter_analysis ADD COLUMN transcript_fingerprint TEXT NULL");
  }
  db.exec(`
CREATE TABLE IF NOT EXISTS asset_transcripts (
  asset_id INTEGER PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
  source TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  transcript_path TEXT NULL,
  transcript_json TEXT NULL,
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (asset_id) REFERENCES assets(id) ON DELETE CASCADE
);
`);
}

function applyAssetTranscriptPathMigration(db: Database): void {
  if (!hasColumn(db, "asset_transcripts", "transcript_path")) {
    db.exec("ALTER TABLE asset_transcripts ADD COLUMN transcript_path TEXT NULL");
  }
}

function applyUsersAndSessionsMigration(db: Database): void {
  db.exec(`
CREATE TABLE IF NOT EXISTS users (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  provider TEXT NOT NULL CHECK (provider IN ('plex', 'local')),
  provider_user_id TEXT NOT NULL,
  username TEXT NOT NULL,
  display_name TEXT NULL,
  thumb_url TEXT NULL,
  is_admin INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('browser', 'app')) DEFAULT 'browser',
  token_hash TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  created_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_users_provider_user ON users(provider, provider_user_id);
CREATE UNIQUE INDEX IF NOT EXISTS ux_sessions_token_hash ON sessions(token_hash);
CREATE INDEX IF NOT EXISTS idx_sessions_user_id ON sessions(user_id);
CREATE INDEX IF NOT EXISTS idx_sessions_expires_at ON sessions(expires_at);
`);
}

function applyLocalUsersProviderMigration(db: Database): void {
  db.exec("PRAGMA foreign_keys = OFF;");
  db.exec(`
CREATE TABLE users_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  provider TEXT NOT NULL CHECK (provider IN ('plex', 'local')),
  provider_user_id TEXT NOT NULL,
  username TEXT NOT NULL,
  display_name TEXT NULL,
  thumb_url TEXT NULL,
  is_admin INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

INSERT INTO users_new (
  id, provider, provider_user_id, username, display_name, thumb_url, is_admin, created_at, updated_at
)
SELECT
  id, provider, provider_user_id, username, display_name, thumb_url, is_admin, created_at, updated_at
FROM users;

DROP TABLE users;
ALTER TABLE users_new RENAME TO users;

CREATE UNIQUE INDEX IF NOT EXISTS ux_users_provider_user ON users(provider, provider_user_id);
`);
  db.exec("PRAGMA foreign_keys = ON;");
}

function applyPlexLoginAttemptsMigration(db: Database): void {
  db.exec(`
CREATE TABLE IF NOT EXISTS plex_login_attempts (
  pin_id INTEGER PRIMARY KEY,
  client_identifier TEXT NOT NULL,
  public_jwk_json TEXT NOT NULL,
  private_key_pkcs8 TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_plex_login_attempts_created_at ON plex_login_attempts(created_at);
`);
}

function applyBookWordCountMigration(db: Database): void {
  if (!hasColumn(db, "books", "word_count")) {
    db.exec("ALTER TABLE books ADD COLUMN word_count INTEGER NULL");
  }
}

function applyAppAuthMigration(db: Database): void {
  if (!hasColumn(db, "sessions", "kind")) {
    db.exec("ALTER TABLE sessions ADD COLUMN kind TEXT NOT NULL DEFAULT 'browser'");
  }
  db.exec(`
CREATE TABLE IF NOT EXISTS app_login_attempts (
  id TEXT PRIMARY KEY,
  redirect_uri TEXT NOT NULL,
  state TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS auth_codes (
  code_hash TEXT PRIMARY KEY,
  user_id INTEGER NOT NULL,
  attempt_id TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  used_at TEXT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
  FOREIGN KEY (attempt_id) REFERENCES app_login_attempts(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_app_login_attempts_expires_at ON app_login_attempts(expires_at);
CREATE INDEX IF NOT EXISTS idx_auth_codes_attempt_id ON auth_codes(attempt_id);
CREATE INDEX IF NOT EXISTS idx_auth_codes_expires_at ON auth_codes(expires_at);
`);
}

function applyAppStateMigration(db: Database): void {
  db.exec(`
CREATE TABLE IF NOT EXISTS app_state (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
`);
}

// Introduces a `manifestations` table to model "playable editions" of a book
// distinct from the "containers" (assets) that make them up. Every existing
// asset is wrapped in a one-container manifestation, so behavior is unchanged
// until later steps swap readers over to query manifestations directly.
function applyManifestationsMigration(db: Database): void {
  db.exec(`
CREATE TABLE IF NOT EXISTS manifestations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  book_id INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('audio', 'ebook')),
  label TEXT NULL,
  edition_note TEXT NULL,
  selection_note TEXT NULL,
  language TEXT NULL,
  duration_ms INTEGER NULL,
  total_size INTEGER NOT NULL,
  preferred_score INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_manifestations_book ON manifestations(book_id);
`);

  if (!hasColumn(db, "assets", "manifestation_id")) {
    db.exec(
      "ALTER TABLE assets ADD COLUMN manifestation_id INTEGER NULL REFERENCES manifestations(id) ON DELETE CASCADE"
    );
  }
  if (!hasColumn(db, "assets", "sequence_in_manifestation")) {
    db.exec("ALTER TABLE assets ADD COLUMN sequence_in_manifestation INTEGER NOT NULL DEFAULT 0");
  }
  db.exec(`
CREATE INDEX IF NOT EXISTS idx_assets_manifestation_seq
  ON assets(manifestation_id, sequence_in_manifestation);
`);

  // Backfill: every existing asset becomes a one-container manifestation.
  // We map the legacy asset.kind ('single' / 'multi' / 'ebook') to the new
  // manifestation.kind ('audio' / 'ebook'). Keeping it as a single statement
  // (per asset) so the asset's manifestation_id can be set in the same row.
  const orphanAssets = db
    .query(
      "SELECT id, book_id, kind, mime, total_size, duration_ms, created_at, updated_at FROM assets WHERE manifestation_id IS NULL"
    )
    .all() as Array<{
    id: number;
    book_id: number;
    kind: string;
    mime: string;
    total_size: number;
    duration_ms: number | null;
    created_at: string;
    updated_at: string;
  }>;
  const insertManifestation = db.prepare(
    `INSERT INTO manifestations (book_id, kind, label, edition_note, selection_note, language, duration_ms, total_size, preferred_score, created_at, updated_at)
     VALUES (?, ?, NULL, NULL, NULL, NULL, ?, ?, 0, ?, ?)
     RETURNING id`
  );
  const linkAsset = db.prepare("UPDATE assets SET manifestation_id = ?, sequence_in_manifestation = 0 WHERE id = ?");
  for (const asset of orphanAssets) {
    const manifestationKind = asset.kind === "ebook" ? "ebook" : "audio";
    const result = insertManifestation.get(
      asset.book_id,
      manifestationKind,
      asset.duration_ms,
      asset.total_size,
      asset.created_at,
      asset.updated_at
    ) as { id: number };
    linkAsset.run(result.id, asset.id);
  }
}

function applyPruneEmptyManifestationsMigration(db: Database): void {
  // Delete stale manifestation rows left behind by earlier asset deletion
  // paths, but keep empty rows that queued/running import jobs still intend
  // to attach containers to.
  db.exec(`
DELETE FROM manifestations
WHERE NOT EXISTS (
  SELECT 1 FROM assets WHERE assets.manifestation_id = manifestations.id
)
AND NOT EXISTS (
  SELECT 1 FROM jobs
  WHERE jobs.status IN ('queued', 'running')
    AND json_valid(jobs.payload_json)
    AND CAST(json_extract(jobs.payload_json, '$.manifestationId') AS INTEGER) = manifestations.id
);
`);
}

function applyReleaseSearchesMigration(db: Database): void {
  db.exec(`
CREATE TABLE IF NOT EXISTS release_searches (
  id TEXT PRIMARY KEY,
  user_id INTEGER NULL,
  book_id INTEGER NOT NULL,
  media_type TEXT NOT NULL CHECK (media_type IN ('audio', 'ebook')),
  query TEXT NOT NULL,
  results_json TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_release_searches_expires_at ON release_searches(expires_at);
CREATE INDEX IF NOT EXISTS idx_release_searches_book_user ON release_searches(book_id, user_id);
`);
}

function applyManifestationChapterAnalysisMigration(db: Database): void {
  // If chapter_analysis already has manifestation_id (fresh DB from updated base schema), nothing to do.
  if (hasColumn(db, "chapter_analysis", "manifestation_id")) return;

  db.exec(`
CREATE TABLE IF NOT EXISTS manifestation_chapter_analysis (
  manifestation_id INTEGER PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
  source TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  transcript_fingerprint TEXT NULL,
  chapters_json TEXT NULL,
  debug_json TEXT NULL,
  resolved_boundary_count INTEGER NOT NULL DEFAULT 0,
  total_boundary_count INTEGER NOT NULL DEFAULT 0,
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (manifestation_id) REFERENCES manifestations(id) ON DELETE CASCADE
);

-- Migrate existing chapter_analysis data: copy from first audio asset per manifestation.
INSERT OR IGNORE INTO manifestation_chapter_analysis (
  manifestation_id, status, source, algorithm_version, fingerprint,
  transcript_fingerprint, chapters_json, debug_json,
  resolved_boundary_count, total_boundary_count, error, updated_at
)
SELECT
  a.manifestation_id,
  ca.status,
  ca.source,
  ca.algorithm_version,
  ca.fingerprint,
  ca.transcript_fingerprint,
  ca.chapters_json,
  ca.debug_json,
  ca.resolved_boundary_count,
  ca.total_boundary_count,
  ca.error,
  ca.updated_at
FROM chapter_analysis ca
JOIN assets a ON a.id = ca.asset_id
WHERE a.manifestation_id IS NOT NULL
  AND a.sequence_in_manifestation = (
    SELECT MIN(a2.sequence_in_manifestation)
    FROM assets a2
    WHERE a2.manifestation_id = a.manifestation_id
      AND a2.kind != 'ebook'
  );

DROP TABLE IF EXISTS chapter_analysis;
ALTER TABLE manifestation_chapter_analysis RENAME TO chapter_analysis;
`);
}

function applyDropTranscriptFingerprintMigration(db: Database): void {
  if (hasColumn(db, "chapter_analysis", "transcript_fingerprint")) {
    db.exec("ALTER TABLE chapter_analysis DROP COLUMN transcript_fingerprint");
  }
}

function applyManifestationTranscriptsMigration(db: Database): void {
  db.exec(`
CREATE TABLE IF NOT EXISTS manifestation_transcripts (
  manifestation_id INTEGER PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
  source TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  transcript_path TEXT NULL,
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (manifestation_id) REFERENCES manifestations(id) ON DELETE CASCADE
);
-- Drop old per-asset transcript table; existing transcripts will be re-run at manifestation level.
DROP TABLE IF EXISTS asset_transcripts;
`);
}

function applyDropAssetEbookKindMigration(db: Database): void {
  // SQLite can't drop CHECK constraints in-place; recreate the assets table
  // with kind restricted to ('single', 'multi'). Ebook assets existed only
  // because kind was the sole way to distinguish audio from ebook containers;
  // now manifestation.kind carries that signal. Migrate existing ebook-kind
  // assets to 'single' (they always have exactly one file).
  // Disable foreign keys so that DROP TABLE assets doesn't cascade-delete
  // asset_files rows (which reference assets via ON DELETE CASCADE).
  db.exec("PRAGMA foreign_keys = OFF");
  db.exec(`
    CREATE TABLE assets_new (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      book_id INTEGER NOT NULL,
      kind TEXT NOT NULL CHECK (kind IN ('single', 'multi')),
      mime TEXT NOT NULL,
      total_size INTEGER NOT NULL,
      duration_ms INTEGER NULL,
      source_release_id INTEGER NULL,
      import_note TEXT NULL,
      manifestation_id INTEGER NULL REFERENCES manifestations(id) ON DELETE CASCADE,
      sequence_in_manifestation INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
      FOREIGN KEY (source_release_id) REFERENCES releases(id) ON DELETE SET NULL
    );
    INSERT INTO assets_new SELECT
      id, book_id,
      CASE WHEN kind = 'ebook' THEN 'single' ELSE kind END,
      mime, total_size, duration_ms, source_release_id, import_note,
      manifestation_id, sequence_in_manifestation, created_at, updated_at
    FROM assets;
    DROP TABLE assets;
    ALTER TABLE assets_new RENAME TO assets;
    CREATE INDEX IF NOT EXISTS idx_assets_book_created ON assets(book_id, created_at);
    CREATE INDEX IF NOT EXISTS idx_assets_manifestation ON assets(manifestation_id, sequence_in_manifestation);
  `);
  db.exec("PRAGMA foreign_keys = ON");
}

function applyBookAddedByUserMigration(db: Database): void {
  if (!hasColumn(db, "books", "added_by_user_id")) {
    db.exec("ALTER TABLE books ADD COLUMN added_by_user_id INTEGER NULL");
  }
  db.exec("CREATE INDEX IF NOT EXISTS idx_books_added_by_user ON books(added_by_user_id)");
}

function applyDomainDecisionNotesMigration(db: Database): void {
  if (!hasColumn(db, "manifestations", "selection_note")) {
    db.exec("ALTER TABLE manifestations ADD COLUMN selection_note TEXT NULL");
  }
  if (!hasColumn(db, "assets", "import_note")) {
    db.exec("ALTER TABLE assets ADD COLUMN import_note TEXT NULL");
  }
}

function applyManifestationLanguageMigration(db: Database): void {
  if (!hasColumn(db, "manifestations", "language")) {
    db.exec("ALTER TABLE manifestations ADD COLUMN language TEXT NULL");
  }
}

function applyCoverGenerationJobTypeMigration(db: Database): void {
  db.exec(`
CREATE TABLE jobs_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL CHECK (type IN ('full_library_refresh', 'acquire', 'download', 'import', 'reconcile', 'chapter_analysis', 'cover_generation')),
  status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  book_id INTEGER NULL,
  release_id INTEGER NULL,
  payload_json TEXT NULL,
  error TEXT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_run_at TEXT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
  FOREIGN KEY (release_id) REFERENCES releases(id) ON DELETE CASCADE
);

INSERT INTO jobs_new (
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
)
SELECT
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
FROM jobs;

DROP TABLE jobs;
ALTER TABLE jobs_new RENAME TO jobs;

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);
`);
}

function applyBookSeriesMigration(db: Database): void {
  if (!hasColumn(db, "books", "series_json")) {
    db.exec("ALTER TABLE books ADD COLUMN series_json TEXT NULL");
  }
}

function applyOpenLibraryMetadataHydrationMigration(db: Database): void {
  if (!hasColumn(db, "books", "openlibrary_metadata_version")) {
    db.exec("ALTER TABLE books ADD COLUMN openlibrary_metadata_version INTEGER NOT NULL DEFAULT 0");
  }
  if (!hasColumn(db, "books", "openlibrary_hydrated_at")) {
    db.exec("ALTER TABLE books ADD COLUMN openlibrary_hydrated_at TEXT NULL");
  }

  db.exec(`
CREATE TABLE jobs_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  type TEXT NOT NULL CHECK (type IN ('full_library_refresh', 'acquire', 'download', 'import', 'reconcile', 'chapter_analysis', 'cover_generation', 'metadata_hydration')),
  status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
  book_id INTEGER NULL,
  release_id INTEGER NULL,
  payload_json TEXT NULL,
  error TEXT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_run_at TEXT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
  FOREIGN KEY (release_id) REFERENCES releases(id) ON DELETE CASCADE
);

INSERT INTO jobs_new (
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
)
SELECT
  id, type, status, book_id, release_id, payload_json, error,
  attempt_count, max_attempts, next_run_at, created_at, updated_at
FROM jobs;

DROP TABLE jobs;
ALTER TABLE jobs_new RENAME TO jobs;

CREATE INDEX IF NOT EXISTS idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);
CREATE INDEX IF NOT EXISTS idx_books_openlibrary_metadata_version ON books(openlibrary_metadata_version, id);
`);
}

function applyDurableSessionsMigration(db: Database): void {
  if (!hasColumn(db, "sessions", "expires_at")) return;
  const now = nowIso();
  db.exec(`
CREATE TABLE sessions_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('browser', 'app')) DEFAULT 'browser',
  token_hash TEXT NOT NULL,
  expires_at TEXT NULL,
  created_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);
`);
  db.query(
    `INSERT INTO sessions_new (id, user_id, kind, token_hash, expires_at, created_at, last_seen_at)
     SELECT id, user_id, kind, token_hash,
            CASE WHEN expires_at > ? THEN NULL ELSE expires_at END,
            created_at, last_seen_at
     FROM sessions`
  ).run(now);
  db.exec(`
DROP TABLE sessions;
ALTER TABLE sessions_new RENAME TO sessions;
CREATE UNIQUE INDEX ux_sessions_token_hash ON sessions(token_hash);
CREATE INDEX idx_sessions_user_id ON sessions(user_id);
CREATE INDEX idx_sessions_expires_at ON sessions(expires_at);
`);
}

export function nowIso(): string {
  return new Date().toISOString();
}

export function openDatabase(dbPath: string): Database {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new Database(dbPath, { create: true });
  try {
    db.exec("PRAGMA busy_timeout = 2000;");
    db.exec("PRAGMA journal_mode = WAL;");
    db.exec("PRAGMA foreign_keys = ON;");
    initializeApplication(db);
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

// The web server and worker can race on first boot. Never infer a fresh
// install from an empty catalog, an absent marker, or a partial conversion.
function initializeApplication(db: Database) {
  const empty = () => !db.query("SELECT 1 FROM sqlite_schema LIMIT 1").get();
  if (empty()) {
    const schema = readFileSync(new URL("./db/catalog.sql", import.meta.url), "utf8");
    db.transaction(() => {
      if (!empty()) return;
      installLifecycle(db);
      db.exec(schema);
      // This baseline already includes the finalized job journal and the
      // complete historical migration series through the last legacy release.
      db.run(`WITH RECURSIVE ids(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM ids WHERE n<74)
        INSERT INTO schema_migrations(id,applied_at) SELECT n,? FROM ids`, [nowIso()]);
      markInstalled(db);
      installDestinations(db);
    }).immediate();
  }
  if (db.query("SELECT 1 FROM sqlite_schema WHERE name GLOB 'lifecycle_*' LIMIT 1").get()) {
    upgradeInstallation(db);
    if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
    indexDecisions(db);
    installHandoffs(db);
    indexReuseOffers(db);
    return;
  }
  // Only existing pre-cutover installations take this path. Online startup
  // must never run the offline conversion against an existing library.
  runMigrations(db);
}

export function runMigrations(db: Database): void {
  db.exec("CREATE TABLE IF NOT EXISTS schema_migrations (id INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)");

  const apply = (id: number, fn: () => void) => {
    const existing = db.query("SELECT id FROM schema_migrations WHERE id = ?").get(id) as { id: number } | null;
    if (existing) return;
    db.transaction(() => {
      fn();
      db.query("INSERT INTO schema_migrations (id, applied_at) VALUES (?, ?)").run(id, nowIso());
    })();
  };

  apply(SCHEMA_MIGRATION_ID, () => {
    db.exec(BASE_SCHEMA_SQL);
  });

  apply(GUID_MIGRATION_ID, () => {
    applyGuidMigration(db);
  });

  apply(JOB_TYPE_MIGRATION_ID, () => {
    applyJobTypeMigration(db);
  });

  apply(ASSET_FILE_SOURCE_PATH_MIGRATION_ID, () => {
    applyAssetFileSourcePathMigration(db);
  });

  apply(TORRENT_CACHE_MIGRATION_ID, () => {
    applyTorrentCacheMigration(db);
  });

  apply(REMOVE_TRANSCODE_JOB_TYPE_MIGRATION_ID, () => {
    applyRemoveTranscodeJobTypeMigration(db);
  });
  apply(CHAPTER_ANALYSIS_MIGRATION_ID, () => {
    applyChapterAnalysisMigration(db);
  });
  apply(ASSET_TRANSCRIPTS_MIGRATION_ID, () => {
    applyAssetTranscriptsMigration(db);
  });
  apply(USERS_AND_SESSIONS_MIGRATION_ID, () => {
    applyUsersAndSessionsMigration(db);
  });
  apply(LOCAL_USERS_PROVIDER_MIGRATION_ID, () => {
    applyLocalUsersProviderMigration(db);
  });
  apply(PLEX_LOGIN_ATTEMPTS_MIGRATION_ID, () => {
    applyPlexLoginAttemptsMigration(db);
  });
  apply(BOOK_WORD_COUNT_MIGRATION_ID, () => {
    applyBookWordCountMigration(db);
  });
  apply(APP_AUTH_MIGRATION_ID, () => {
    applyAppAuthMigration(db);
  });
  apply(APP_STATE_MIGRATION_ID, () => {
    applyAppStateMigration(db);
  });
  apply(ASSET_TRANSCRIPT_PATH_MIGRATION_ID, () => {
    applyAssetTranscriptPathMigration(db);
  });
  apply(MANIFESTATIONS_MIGRATION_ID, () => {
    applyManifestationsMigration(db);
  });
  apply(PRUNE_EMPTY_MANIFESTATIONS_MIGRATION_ID, () => {
    applyPruneEmptyManifestationsMigration(db);
  });
  apply(RELEASE_SEARCHES_MIGRATION_ID, () => {
    applyReleaseSearchesMigration(db);
  });
  apply(DOMAIN_DECISION_NOTES_MIGRATION_ID, () => {
    applyDomainDecisionNotesMigration(db);
  });
  apply(MANIFESTATION_CHAPTER_ANALYSIS_MIGRATION_ID, () => {
    applyManifestationChapterAnalysisMigration(db);
  });
  apply(DROP_TRANSCRIPT_FINGERPRINT_MIGRATION_ID, () => {
    applyDropTranscriptFingerprintMigration(db);
  });
  apply(MANIFESTATION_TRANSCRIPTS_MIGRATION_ID, () => {
    applyManifestationTranscriptsMigration(db);
  });
  apply(DROP_ASSET_EBOOK_KIND_MIGRATION_ID, () => {
    applyDropAssetEbookKindMigration(db);
  });
  apply(BOOK_ADDED_BY_USER_MIGRATION_ID, () => {
    applyBookAddedByUserMigration(db);
  });
  apply(MANIFESTATION_LANGUAGE_MIGRATION_ID, () => {
    applyManifestationLanguageMigration(db);
  });
  apply(COVER_GENERATION_JOB_TYPE_MIGRATION_ID, () => {
    applyCoverGenerationJobTypeMigration(db);
  });
  apply(BOOK_SERIES_MIGRATION_ID, () => {
    applyBookSeriesMigration(db);
  });
  apply(OPENLIBRARY_METADATA_HYDRATION_MIGRATION_ID, () => {
    applyOpenLibraryMetadataHydrationMigration(db);
  });
  apply(DURABLE_SESSIONS_MIGRATION_ID, () => {
    applyDurableSessionsMigration(db);
  });
  apply(DURABLE_MEDIA_EXECUTION_MIGRATION_ID, () => {
    db.exec(`
      ALTER TABLE jobs ADD COLUMN dedupe_key TEXT NULL;
      CREATE UNIQUE INDEX idx_jobs_dedupe_key ON jobs(dedupe_key);
      ALTER TABLE manifestations ADD COLUMN acquisition_key TEXT NULL;
      CREATE UNIQUE INDEX idx_manifestations_acquisition_key ON manifestations(acquisition_key);
      ALTER TABLE assets ADD COLUMN import_key TEXT NULL;
      CREATE UNIQUE INDEX idx_assets_import_key ON assets(import_key);
      CREATE TABLE job_executions (
        job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
        run_id TEXT NOT NULL UNIQUE,
        owner_token TEXT NULL
      );
    `);
  });
  apply(CANCELLED_EXECUTION_RETRY_MIGRATION_ID, () => {
    db.exec("ALTER TABLE jobs ADD COLUMN execution_generation INTEGER NOT NULL DEFAULT 0");
  });
  apply(GENERIC_EXECUTION_TYPES_MIGRATION_ID, () => {
    // Rebuild the projection and its sole dependent table atomically. Dropping
    // jobs with the live FK attached would cascade away execution identities.
    db.exec(`
      CREATE TEMP TABLE saved_job_executions AS SELECT * FROM job_executions;
      CREATE TEMP TABLE saved_jobs_sequence AS SELECT seq FROM sqlite_sequence WHERE name = 'jobs';
      DROP TABLE job_executions;
      CREATE TABLE jobs_generic (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        type TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
        release_id INTEGER REFERENCES releases(id) ON DELETE CASCADE,
        payload_json TEXT, error TEXT,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 5,
        next_run_at TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
        dedupe_key TEXT, execution_generation INTEGER NOT NULL DEFAULT 0
      );
      INSERT INTO jobs_generic SELECT * FROM jobs;
      DROP TABLE jobs;
      ALTER TABLE jobs_generic RENAME TO jobs;
      UPDATE sqlite_sequence SET seq = MAX(seq, COALESCE((SELECT seq FROM saved_jobs_sequence), 0)) WHERE name = 'jobs';
      INSERT INTO sqlite_sequence(name, seq) SELECT 'jobs', seq FROM saved_jobs_sequence
        WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'jobs');
      DROP TABLE saved_jobs_sequence;
      CREATE INDEX idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);
      CREATE UNIQUE INDEX idx_jobs_dedupe_key ON jobs(dedupe_key);
      CREATE TABLE job_executions (
        job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
        run_id TEXT NOT NULL UNIQUE, owner_token TEXT
      );
      INSERT INTO job_executions SELECT * FROM saved_job_executions;
      DROP TABLE saved_job_executions;
    `);
  });
  apply(EXECUTION_COMMAND_OUTBOX_MIGRATION_ID, () => {
    db.exec(`CREATE TABLE job_commands (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
      kind TEXT NOT NULL CHECK (kind IN ('enqueue', 'cancel', 'retry')),
      generation INTEGER NOT NULL,
      run_id TEXT,
      payload_json TEXT,
      created_at TEXT NOT NULL
    ); CREATE INDEX idx_job_commands_job ON job_commands(job_id, id);`);
  });
  apply(35, () => db.exec(MOVIES_SCHEMA_SQL));
  apply(36, () => db.exec(`CREATE TABLE movie_publications (
    target_id INTEGER PRIMARY KEY REFERENCES movie_targets(id),
    version_id INTEGER NOT NULL REFERENCES movie_versions(id),
    expected_revision INTEGER NOT NULL,
    created_at TEXT NOT NULL
  );`));
  apply(37, () => db.exec(`
    ALTER TABLE movie_requests ADD COLUMN withdrawn_at TEXT;
    CREATE TABLE movie_release_searches (
      id TEXT PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
      target_id INTEGER NOT NULL REFERENCES movie_targets(id),
      offers_json TEXT NOT NULL, expires_at TEXT NOT NULL
    );
    CREATE TABLE media_torrents (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, native_id TEXT NOT NULL,
      location_json TEXT NOT NULL, offer_key TEXT NOT NULL, observation_json TEXT,
      UNIQUE(client_id,native_id)
    );
    CREATE TABLE movie_acquisition_downloads (
      acquisition_id INTEGER NOT NULL REFERENCES movie_acquisitions(id),
      torrent_id INTEGER NOT NULL REFERENCES media_torrents(id),
      PRIMARY KEY(acquisition_id,torrent_id)
    );
  `));
  apply(38, () => db.exec(MOVIE_SHADOW_SCHEMA_SQL));
  apply(39, () => db.exec("UPDATE settings SET value_json = json_remove(value_json, '$.movies.enabled')"));
  apply(40, () => {
    const row = db.query("SELECT value_json FROM settings WHERE id=1").get() as { value_json: string } | null;
    if (!row) return;
    const settings = JSON.parse(row.value_json);
    const legacyDefault = { ...defaultVideoQualityPolicy, cut: "theatrical", audioLanguages: ["en"], allowHdr: false };
    // Only replace our own untouched stock policy, never a customized preference.
    if (isDeepStrictEqual(settings.movies?.qualityPolicy, legacyDefault)) {
      settings.movies.qualityPolicy = defaultVideoQualityPolicy;
      db.query("UPDATE settings SET value_json=? WHERE id=1").run(JSON.stringify(settings));
    }
  });
  apply(41, () => db.exec(MOVIE_SEERR_SCHEMA_SQL));
  apply(42, () => {
    db.exec(RELEASE_INBOX_SCHEMA_SQL);
    db.exec("UPDATE settings SET value_json = json_remove(value_json, '$.movies.searchIntervalHours')");
  });
  apply(43, () => db.exec(BOOK_TORRENTS_SCHEMA_SQL));
  apply(44, () => db.exec("DROP INDEX IF EXISTS ux_releases_provider_guid"));
  apply(45, () => db.exec("ALTER TABLE asset_files ADD COLUMN identity_path TEXT NULL"));
  apply(46, () => db.exec(TV_SCHEMA_SQL));
  apply(47, () => db.exec(RETENTION_SCHEMA_SQL));
  apply(48, () => db.exec(TV_SHADOW_SCHEMA_SQL));
  apply(49, () => db.exec("ALTER TABLE indexer_feeds ADD COLUMN boundary_json TEXT NULL"));
  apply(50, () => db.exec(RETENTION_EXECUTION_SCHEMA_SQL));
  apply(51, () => db.exec(CONTENT_LOSS_SCHEMA_SQL));
  apply(52, () => db.exec(TV_RETENTION_SCHEMA_SQL));
  apply(53, () => consolidateBookTorrentRecords(db));
  apply(54, () => db.exec("ALTER TABLE indexer_feeds ADD COLUMN gap_diagnostics_json TEXT NULL"));
  apply(55, () => {
    db.exec("ALTER TABLE media_torrents ADD COLUMN stewardship_binding_json TEXT NULL");
    backfillStewardshipStatusIndex(db);
  });
  apply(56, () => db.exec(TRANSFER_METRICS_SCHEMA_SQL));
  apply(57, () => {
    for (const media of ["movies", "tv"]) {
      const key = `$.${media}.maximumReleaseBytes`;
      db.query("UPDATE settings SET value_json=json_set(value_json, ?, NULL) WHERE json_extract(value_json, ?)=?")
        .run(key, key, 40 * 1024 ** 3);
    }
  });
  apply(58, () => db.exec(`
    CREATE TABLE tv_acquisition_rejections (
      acquisition_id INTEGER NOT NULL REFERENCES tv_acquisitions(id),
      attempt_key TEXT NOT NULL,
      torrent_id INTEGER NOT NULL REFERENCES media_torrents(id),
      offer_key TEXT NOT NULL,
      episode_ids_json TEXT NOT NULL,
      PRIMARY KEY(acquisition_id,attempt_key)
    );
    CREATE TABLE tv_acquisition_pack_evidence (
      torrent_id INTEGER PRIMARY KEY REFERENCES media_torrents(id),
      source_json TEXT NOT NULL
    );
  `));
  apply(59, () => db.exec(`
    CREATE INDEX tv_active_episodes_by_episode ON tv_active_episodes(episode_id);
    CREATE INDEX tv_request_episodes_by_episode ON tv_request_episodes(episode_id);
    CREATE INDEX tv_entries_by_tmdb ON tv_entries(json_extract(metadata_json,'$.tmdbId'));
    CREATE INDEX tv_acquisitions_by_request ON tv_acquisitions(request_id,id DESC);
    CREATE INDEX cross_seed_operations_by_show ON app_state(
      json_extract(value_json,'$.command.scope.targetId'),updated_at DESC,key
    ) WHERE key>='cross-seed:operation:' AND key<'cross-seed:operation:~'
      AND json_extract(value_json,'$.command.scope.media')='tv';
  `));
  apply(60, () => db.exec(`
    CREATE INDEX jobs_book_activity ON jobs(book_id,id DESC) WHERE type IN ('acquire','download','import');
    CREATE INDEX jobs_book_acquire ON jobs(book_id) WHERE type='acquire';
    CREATE INDEX jobs_release_download ON jobs(release_id,id DESC) WHERE type='download';
  `));
  apply(61, () => db.exec(`
    CREATE TABLE acquisition_latency_receipts (
      media TEXT NOT NULL CHECK(media IN ('movie','tv')),
      acquisition_id INTEGER NOT NULL,
      PRIMARY KEY(media,acquisition_id)
    ) WITHOUT ROWID;
  `));
  apply(62, () => db.exec(SCREEN_ISSUES_SCHEMA_SQL));
  apply(63, () => db.exec(`UPDATE settings SET value_json = json_remove(value_json,
    '$.retention.protectedMovieTargetIds', '$.retention.protectedTvTargetIds')
    WHERE json_type(value_json, '$.retention.protectedMovieTargetIds') IS NOT NULL
       OR json_type(value_json, '$.retention.protectedTvTargetIds') IS NOT NULL`));
  apply(64, () => db.exec(`
    CREATE TABLE device_login_grants (
      id TEXT PRIMARY KEY,
      verifier_hash TEXT NOT NULL,
      confirmation_code TEXT NOT NULL,
      expires_at TEXT NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0,
      user_id INTEGER REFERENCES users(id) ON DELETE CASCADE
    ) WITHOUT ROWID;
    CREATE INDEX device_login_grants_expiry ON device_login_grants(expires_at);
  `));
  apply(65, () => db.exec(`
    CREATE TABLE device_login_plex_access (
      grant_id TEXT PRIMARY KEY REFERENCES device_login_grants(id) ON DELETE CASCADE,
      browser_session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
      machine_id TEXT NOT NULL,
      access_token TEXT NOT NULL
    ) WITHOUT ROWID;
    CREATE INDEX device_login_plex_browser_session ON device_login_plex_access(browser_session_id);
    CREATE TABLE session_plex_access (
      session_id INTEGER PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
      machine_id TEXT NOT NULL,
      access_token TEXT NOT NULL
    );
  `));
  apply(66, () => {
    db.exec("DELETE FROM app_state WHERE key >= 'notifications:inbox:v1:' AND key < 'notifications:inbox:v1:~'");
    db.query(`UPDATE app_state
      SET value_json = json_set(value_json, '$.message.message',
        substr(json_extract(value_json, '$.message.message'), 1, length(json_extract(value_json, '$.message.message')) - length($footer)))
      WHERE key >= 'notifications:delivery:v1:pending:' AND key < 'notifications:delivery:v1:pending:~'
        AND json_extract(value_json, '$.channel') = 'email'
        AND substr(json_extract(value_json, '$.message.message'), -length($footer)) = $footer
    `).run({ $footer: "\n\nOpen Podible to view your notification." });
  });
  apply(67, () => db.exec("ALTER TABLE device_login_grants ADD COLUMN approval_hash TEXT"));
  apply(68, () => db.exec(RELEASE_FEED_HISTORY_SQL));
  // Only paired TV sessions had viewer credentials. Other app sessions include Kindling.
  apply(69, () => db.exec(`
    DELETE FROM sessions WHERE kind='app' AND id IN (SELECT session_id FROM session_plex_access);
    DROP TABLE session_plex_access;
    DROP TABLE device_login_plex_access;
    DROP TABLE device_login_grants;
  `));
  apply(70, () => db.exec(`
    CREATE TABLE operations (
      id TEXT PRIMARY KEY NOT NULL,
      kind TEXT NOT NULL,
      stage TEXT NOT NULL,
      input_json TEXT NOT NULL CHECK(json_valid(input_json)),
      status TEXT NOT NULL CHECK(status IN ('ready','running','waiting','failed','cancelled','done')),
      due_ms INTEGER NOT NULL,
      updated_ms INTEGER NOT NULL,
      failures INTEGER NOT NULL DEFAULT 0,
      failure TEXT,
      wake_seq INTEGER NOT NULL DEFAULT 0,
      lease TEXT,
      CHECK ((status='running') = (lease IS NOT NULL))
    ) WITHOUT ROWID;
    CREATE INDEX operations_due ON operations(kind, status, due_ms);
    CREATE INDEX operations_history ON operations(status, updated_ms);
  `));
  apply(71, () => db.exec(`
    ALTER TABLE operations ADD COLUMN state_json TEXT
      CHECK(state_json IS NULL OR json_valid(state_json));
  `));
  apply(72, () => db.exec(`
    CREATE INDEX jobs_by_release ON jobs(release_id, type) WHERE release_id IS NOT NULL;
  `));
  apply(73, () => db.exec(`
    CREATE TABLE tv_episode_absences (
      target_id INTEGER NOT NULL REFERENCES tv_targets(id),
      episode_id INTEGER NOT NULL REFERENCES tv_episodes(id),
      eviction_id TEXT NOT NULL REFERENCES tv_retention_evictions(id),
      PRIMARY KEY(target_id,episode_id)
    ) WITHOUT ROWID;
    CREATE INDEX tv_absences_by_eviction ON tv_episode_absences(eviction_id);

    CREATE TABLE book_requests (
      id INTEGER PRIMARY KEY,
      book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
      user_id INTEGER NOT NULL REFERENCES users(id),
      source TEXT NOT NULL CHECK(source IN ('direct','adopted')),
      created_at TEXT NOT NULL,
      UNIQUE(book_id,user_id)
    );
    INSERT INTO book_requests(book_id,user_id,source,created_at)
      SELECT b.id,u.id,'direct',b.added_at FROM books b JOIN users u ON u.id=b.added_by_user_id;
    -- Only an unambiguous owner can adopt unattributed library entries.
    -- Preserve the date of library intake; this is not a fresh download request.
    INSERT INTO book_requests(book_id,user_id,source,created_at)
      SELECT b.id,owner.id,'adopted',b.added_at FROM books b
      CROSS JOIN (SELECT MIN(id) AS id FROM users WHERE is_admin=1 HAVING COUNT(*)=1) owner
      WHERE NOT EXISTS (SELECT 1 FROM users u WHERE u.id=b.added_by_user_id);
  `));
  apply(74, () => db.exec("ALTER TABLE book_requests ADD COLUMN withdrawn_at TEXT"));
  indexReuseOffers(db);
}

/** Finalize an empty schema, or the schema of a staged historical database. */
export function finalizeJobJournalMigration(db: Database): void {
  if (db.query("SELECT id FROM schema_migrations WHERE id = 34").get()) return;
  db.transaction(() => {
    const missing = db.query("SELECT id FROM jobs WHERE id NOT IN (SELECT job_id FROM job_executions) LIMIT 1").get();
    if (missing) throw new Error("Cannot drop job lifecycle before journal migration completes");
    db.exec(`DROP INDEX IF EXISTS idx_jobs_status_next_created;
      ALTER TABLE jobs DROP COLUMN status;
      ALTER TABLE jobs DROP COLUMN error;
      ALTER TABLE jobs DROP COLUMN attempt_count;
      ALTER TABLE jobs DROP COLUMN next_run_at;
      ALTER TABLE jobs DROP COLUMN updated_at;
      INSERT INTO schema_migrations VALUES (34, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));`);
  })();
}
