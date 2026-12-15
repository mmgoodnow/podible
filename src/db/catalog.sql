-- Fresh application schema alongside @podible/lifecycle/schema.
-- Keep in sync with the result of offline conversion. The structural
-- comparison in lifecycle-startup.test.ts also checks indexes and triggers.

CREATE TABLE acquisition_latency_receipts (
      media TEXT NOT NULL CHECK(media IN ('movie','tv')),
      acquisition_id INTEGER NOT NULL,
      PRIMARY KEY(media,acquisition_id)
    ) WITHOUT ROWID;

CREATE TABLE app_login_attempts (
  id TEXT PRIMARY KEY,
  redirect_uri TEXT NOT NULL,
  state TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE app_state (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE "asset_file_keys" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  asset_id INTEGER NOT NULL,
  source_path TEXT NULL,
  start INTEGER NOT NULL,
  end INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL,
  title TEXT NULL,
  updated_at TEXT NOT NULL, identity_path TEXT NULL, inventory_id TEXT AS ('asset:' || id)
      REFERENCES lifecycle_files(id) DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY (asset_id) REFERENCES assets(id) ON DELETE CASCADE
);

CREATE TABLE "assets" (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      book_id INTEGER NOT NULL,
      kind TEXT NOT NULL CHECK (kind IN ('single', 'multi')),
      mime TEXT NOT NULL,
      total_size INTEGER NOT NULL,
      duration_ms INTEGER NULL,
      source_release_id INTEGER NULL,
      import_note TEXT NULL,
      manifestation_id INTEGER NULL REFERENCES "manifestation_keys"(id) ON DELETE CASCADE,
      sequence_in_manifestation INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL, import_key TEXT NULL,
      FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
      FOREIGN KEY (source_release_id) REFERENCES "book_offers"(id) ON DELETE SET NULL
    );

CREATE TABLE auth_codes (
  code_hash TEXT PRIMARY KEY,
  user_id INTEGER NOT NULL,
  attempt_id TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  used_at TEXT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
  FOREIGN KEY (attempt_id) REFERENCES app_login_attempts(id) ON DELETE CASCADE
);

CREATE TABLE "book_offers" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  book_id INTEGER NOT NULL,
  title TEXT NOT NULL,
  media_type TEXT NOT NULL CHECK (media_type IN ('audio', 'ebook')),
  info_hash TEXT NOT NULL,
  size_bytes INTEGER NULL,
  url TEXT NOT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE
);

CREATE TABLE "book_request_keys" (
      id INTEGER PRIMARY KEY,
      book_id INTEGER NOT NULL REFERENCES books(id) ON DELETE CASCADE,
      user_id INTEGER NOT NULL REFERENCES users(id),
      UNIQUE(book_id,user_id)
    );

CREATE TABLE book_torrent_owners(
      torrent_id INTEGER PRIMARY KEY REFERENCES torrent_keys(id),
      book_id INTEGER NOT NULL, created_at TEXT NOT NULL
    );

CREATE TABLE books (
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

CREATE TABLE chapter_analysis (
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
  FOREIGN KEY (manifestation_id) REFERENCES "manifestation_keys"(id) ON DELETE CASCADE
);

CREATE TABLE cross_seed_file_history (
  source_id TEXT NOT NULL,
  torrent_id INTEGER NOT NULL,
  operation_id TEXT NOT NULL,
  seeded_at TEXT NOT NULL,
  PRIMARY KEY(source_id,torrent_id)
) WITHOUT ROWID;

CREATE TABLE indexer_feeds (
  id TEXT PRIMARY KEY NOT NULL,
  provider TEXT NOT NULL,
  media_type TEXT NOT NULL,
  head_key TEXT,
  last_polled_at TEXT,
  last_success_at TEXT,
  last_error TEXT,
  retry_at TEXT,
  gap_since TEXT,
  gap_note TEXT,
  updated_at TEXT NOT NULL
, boundary_json TEXT NULL, gap_diagnostics_json TEXT NULL);

CREATE TABLE job_commands (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
      kind TEXT NOT NULL CHECK (kind IN ('enqueue', 'cancel', 'retry')),
      generation INTEGER NOT NULL,
      run_id TEXT,
      payload_json TEXT,
      created_at TEXT NOT NULL
    );

CREATE TABLE job_executions (
        job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
        run_id TEXT NOT NULL UNIQUE, owner_token TEXT
      );

CREATE TABLE "jobs" (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        type TEXT NOT NULL,
        book_id INTEGER REFERENCES books(id) ON DELETE CASCADE,
        release_id INTEGER REFERENCES "book_offers"(id) ON DELETE CASCADE,
        payload_json TEXT, max_attempts INTEGER NOT NULL DEFAULT 5,
        created_at TEXT NOT NULL, dedupe_key TEXT, execution_generation INTEGER NOT NULL DEFAULT 0
      , acquisition_id TEXT REFERENCES lifecycle_acquisitions(id) ON DELETE SET NULL);

CREATE TABLE lifecycle_tv_items(
    item_id TEXT PRIMARY KEY REFERENCES lifecycle_items,
    target_id INTEGER NOT NULL, entry_id INTEGER NOT NULL, episode_id INTEGER NOT NULL,
    UNIQUE(target_id,episode_id),
    FOREIGN KEY(target_id,entry_id) REFERENCES "tv_target_keys"(id,entry_id),
    FOREIGN KEY(entry_id,episode_id) REFERENCES tv_entry_episodes(entry_id,episode_id)
  ) STRICT;

CREATE TABLE "managed_content_file_keys"(
      id TEXT PRIMARY KEY NOT NULL,
      probe_json TEXT NOT NULL,
      created_at TEXT NOT NULL,
      inventory_id TEXT AS ('managed:' || id) UNIQUE
        REFERENCES lifecycle_files(id) DEFERRABLE INITIALLY DEFERRED
    );

CREATE TABLE "manifestation_keys" (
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
  updated_at TEXT NOT NULL, acquisition_key TEXT NULL, version_id TEXT AS ('book:' || id)
      REFERENCES lifecycle_versions(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE
);

CREATE TABLE manifestation_transcripts (
  manifestation_id INTEGER PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
  source TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  transcript_path TEXT NULL,
  error TEXT NULL,
  updated_at TEXT NOT NULL,
  FOREIGN KEY (manifestation_id) REFERENCES "manifestation_keys"(id) ON DELETE CASCADE
);

CREATE TABLE media_content_losses (
  file_id TEXT PRIMARY KEY NOT NULL REFERENCES "managed_content_file_keys"(id),
  namespace TEXT NOT NULL CHECK(namespace IN ('movie-target','tv-target')),
  target_id INTEGER NOT NULL,
  operation_id TEXT NOT NULL,
  observed_at TEXT NOT NULL
);

CREATE TABLE "movie_attempt_keys" (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      target_id INTEGER NOT NULL REFERENCES "movie_target_keys"(id),
      decision_json TEXT

    );

CREATE TABLE movie_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_id INTEGER NOT NULL REFERENCES "movie_target_keys"(id),
  acquisition_id INTEGER REFERENCES "movie_attempt_keys"(id),
  event_key TEXT NOT NULL UNIQUE,
  stage TEXT NOT NULL,
  message TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE movie_release_searches (
      id TEXT PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
      target_id INTEGER NOT NULL REFERENCES "movie_target_keys"(id),
      offers_json TEXT NOT NULL, expires_at TEXT NOT NULL
    );

CREATE TABLE movie_request_feeds(instance TEXT PRIMARY KEY, baseline_id INTEGER NOT NULL, cursor TEXT NOT NULL, created_at TEXT NOT NULL);

CREATE TABLE "movie_request_keys" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL REFERENCES users(id),
  target_id INTEGER NOT NULL REFERENCES "movie_target_keys"(id),
  UNIQUE(user_id, target_id)
);

CREATE TABLE movie_request_origins(
  instance TEXT NOT NULL REFERENCES movie_request_feeds(instance), external_request_id INTEGER NOT NULL,
  request_id INTEGER NOT NULL REFERENCES "movie_request_keys"(id), source_json TEXT NOT NULL, created_at TEXT NOT NULL,
  PRIMARY KEY(instance,external_request_id)
);

CREATE TABLE movie_shadow_cases (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  input_hash TEXT NOT NULL UNIQUE, input_json TEXT NOT NULL,
  job_id INTEGER REFERENCES jobs(id), result_json TEXT, review_json TEXT,
  created_at TEXT NOT NULL
);

CREATE TABLE "movie_target_keys" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  movie_id INTEGER NOT NULL REFERENCES movies(id),
  policy_key TEXT NOT NULL,
  policy_json TEXT NOT NULL,
  created_at TEXT NOT NULL, scope TEXT AS ('movie:' || id)
        REFERENCES lifecycle_publication_scopes(id) DEFERRABLE INITIALLY DEFERRED,
  UNIQUE(movie_id, policy_key)
);

CREATE TABLE "movie_version_keys"(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        movie_id INTEGER NOT NULL REFERENCES movies(id),
        facts_json TEXT NOT NULL,
        version_id TEXT AS ('movie:' || id) UNIQUE
          REFERENCES lifecycle_versions(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED

      );

CREATE TABLE movies (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  tmdb_id INTEGER NOT NULL UNIQUE,
  metadata_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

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
      lease TEXT, state_json TEXT
      CHECK(state_json IS NULL OR json_valid(state_json)),
      CHECK ((status='running') = (lease IS NOT NULL))
    ) WITHOUT ROWID;

CREATE TABLE plex_login_attempts (
  pin_id INTEGER PRIMARY KEY,
  client_identifier TEXT NOT NULL,
  public_jwk_json TEXT NOT NULL,
  private_key_pkcs8 TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE release_considerations (
  release_id INTEGER NOT NULL REFERENCES release_inbox(id),
  target_kind TEXT NOT NULL,
  target_id INTEGER NOT NULL,
  target_revision TEXT NOT NULL,
  job_id INTEGER NOT NULL REFERENCES jobs(id),
  source_job_id INTEGER NOT NULL REFERENCES jobs(id),
  decision_note TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY(release_id,target_kind,target_id,target_revision),
  UNIQUE(release_id,target_kind,target_id,source_job_id)
);

CREATE TABLE release_feed_picks (
  release_id INTEGER NOT NULL REFERENCES release_inbox(id),
  target_kind TEXT NOT NULL,
  target_id INTEGER NOT NULL,
  purpose TEXT NOT NULL CHECK(purpose IN ('initial','upgrade','recovery')),
  PRIMARY KEY(release_id,target_kind,target_id,purpose)
) WITHOUT ROWID;

CREATE TABLE release_inbox (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  feed_id TEXT NOT NULL REFERENCES indexer_feeds(id),
  release_key TEXT NOT NULL,
  content_key TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  first_seen_at TEXT NOT NULL,
  UNIQUE(feed_id,release_key,content_key)
);

CREATE TABLE release_searches (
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

CREATE TABLE retention_events (
  namespace TEXT NOT NULL,
  resource_id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
  action TEXT NOT NULL CHECK (action IN ('requested','evicted','observed','withdrawn')),
  reason TEXT NOT NULL CHECK (length(trim(reason)) BETWEEN 1 AND 1000),
  desired_presence TEXT NOT NULL CHECK (desired_presence IN ('present','evicted')),
  actual_presence TEXT NOT NULL CHECK (actual_presence IN ('present','missing','unknown')),
  created_at TEXT NOT NULL,
  PRIMARY KEY(namespace,resource_id,revision),
  FOREIGN KEY(namespace,resource_id) REFERENCES retention_resources(namespace,resource_id)
    ON DELETE RESTRICT
);

CREATE TABLE retention_evictions (
  id TEXT PRIMARY KEY,
  namespace TEXT NOT NULL,
  resource_id TEXT NOT NULL,
  plan_json TEXT NOT NULL,
  job_id INTEGER NOT NULL REFERENCES jobs(id),
  created_at TEXT NOT NULL,
  finished_at TEXT,
  result_json TEXT,
  FOREIGN KEY(namespace,resource_id) REFERENCES retention_resources(namespace,resource_id) ON DELETE RESTRICT
);

CREATE TABLE retention_resources (
  namespace TEXT NOT NULL CHECK (length(namespace) BETWEEN 1 AND 64),
  resource_id TEXT NOT NULL CHECK (length(resource_id) BETWEEN 1 AND 256),
  desired_presence TEXT NOT NULL CHECK (desired_presence IN ('present','evicted')),
  actual_presence TEXT NOT NULL CHECK (actual_presence IN ('present','missing','unknown')),
  revision INTEGER NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
  updated_at TEXT NOT NULL,
  PRIMARY KEY(namespace,resource_id)
);

CREATE TABLE schema_migrations (id INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);

CREATE TABLE screen_issues (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  movie_id INTEGER REFERENCES movies(id),
  tv_entry_id INTEGER REFERENCES tv_entries(id),
  tv_episode_id INTEGER,
  title TEXT NOT NULL,
  episode_title TEXT,
  category TEXT NOT NULL CHECK(category IN ('playback','audio-subtitles','wrong-content','missing','other')),
  description TEXT NOT NULL CHECK(length(description) BETWEEN 1 AND 1000),
  triage_finding TEXT NOT NULL CHECK(triage_finding IN ('content-loss-recorded','publication-recorded','no-publication-recorded')),
  created_at TEXT NOT NULL,
  FOREIGN KEY(tv_entry_id,tv_episode_id) REFERENCES tv_entry_episodes(entry_id,episode_id),
  CHECK((movie_id IS NOT NULL AND tv_entry_id IS NULL AND tv_episode_id IS NULL)
    OR (movie_id IS NULL AND tv_entry_id IS NOT NULL)),
  CHECK((tv_episode_id IS NULL) = (episode_title IS NULL))
);

CREATE TABLE "sessions" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('browser', 'app')) DEFAULT 'browser',
  token_hash TEXT NOT NULL,
  expires_at TEXT NULL,
  created_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL,
  FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE settings (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  value_json TEXT NOT NULL
);

CREATE TABLE torrent_cache (
  key TEXT PRIMARY KEY,
  provider TEXT NULL,
  provider_guid TEXT NULL,
  url TEXT NOT NULL,
  info_hash TEXT NULL,
  torrent_bytes BLOB NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE "torrent_keys" (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      transfer_id TEXT AS ('torrent:' || id) UNIQUE REFERENCES lifecycle_transfers(id) DEFERRABLE INITIALLY DEFERRED,
      location_json TEXT NOT NULL, offer_key TEXT NOT NULL, observation_json TEXT,
      backend TEXT, root_path TEXT, root_token TEXT, ownership_tag TEXT, stewardship_binding_json TEXT
    );

CREATE TABLE transfer_metric_records (
  torrent_id INTEGER PRIMARY KEY, binding_digest TEXT NOT NULL,
  observed_at TEXT NOT NULL, snapshot_json TEXT NOT NULL
);

CREATE TABLE transfer_metric_samples (
  resolution TEXT NOT NULL CHECK(resolution IN ('raw','hourly')),
  bucket TEXT NOT NULL, observed_at TEXT NOT NULL, snapshot_json TEXT NOT NULL,
  PRIMARY KEY(resolution,bucket)
);

CREATE TABLE transfer_tracker_mappings (
  hostname TEXT PRIMARY KEY NOT NULL, inferred_name TEXT, manual_name TEXT,
  updated_at TEXT NOT NULL
);

CREATE TABLE tv_acquisition_pack_evidence (
      torrent_id INTEGER PRIMARY KEY REFERENCES "torrent_keys"(id),
      source_json TEXT NOT NULL
    );

CREATE TABLE tv_acquisition_rejections (
      acquisition_id INTEGER NOT NULL REFERENCES "tv_attempt_keys"(id),
      attempt_key TEXT NOT NULL,
      torrent_id INTEGER NOT NULL REFERENCES "torrent_keys"(id),
      offer_key TEXT NOT NULL,
      episode_ids_json TEXT NOT NULL,
      PRIMARY KEY(acquisition_id,attempt_key)
    );

CREATE TABLE "tv_attempt_keys" (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      target_id INTEGER NOT NULL REFERENCES "tv_target_keys"(id),
      decision_json TEXT
      , request_id INTEGER, UNIQUE(id,target_id),
        FOREIGN KEY(request_id,target_id) REFERENCES tv_request_keys(id,target_id)
    );

CREATE TABLE tv_entries (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  catalog_key TEXT NOT NULL UNIQUE,
  metadata_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE tv_entry_episodes (
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  episode_id INTEGER NOT NULL REFERENCES tv_episodes(id),
  PRIMARY KEY(entry_id,episode_id)
);

CREATE TABLE tv_entry_refs (
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  provider TEXT NOT NULL,
  instance TEXT NOT NULL,
  external_id TEXT NOT NULL,
  source TEXT NOT NULL,
  PRIMARY KEY(entry_id,provider,instance,external_id)
);

CREATE TABLE tv_entry_relations (
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  related_key TEXT NOT NULL,
  title TEXT NOT NULL,
  relation TEXT NOT NULL,
  source TEXT NOT NULL,
  PRIMARY KEY(entry_id,related_key,relation,source)
);

CREATE TABLE tv_episode_absences (
      target_id INTEGER NOT NULL REFERENCES "tv_target_keys"(id),
      episode_id INTEGER NOT NULL REFERENCES tv_episodes(id),
      eviction_id TEXT NOT NULL REFERENCES tv_retention_evictions(id),
      PRIMARY KEY(target_id,episode_id)
    ) WITHOUT ROWID;

CREATE TABLE tv_episode_numbering (
  entry_id INTEGER NOT NULL,
  episode_id INTEGER NOT NULL,
  scheme TEXT NOT NULL,
  season INTEGER CHECK(season >= 0),
  episode INTEGER CHECK(episode >= 0),
  absolute INTEGER CHECK(absolute > 0),
  source TEXT NOT NULL,
  PRIMARY KEY(entry_id,episode_id,scheme),
  FOREIGN KEY(entry_id,episode_id) REFERENCES tv_entry_episodes(entry_id,episode_id),
  CHECK(season IS NOT NULL OR episode IS NOT NULL OR absolute IS NOT NULL)
);

CREATE TABLE tv_episode_refs (
  episode_id INTEGER NOT NULL REFERENCES tv_episodes(id),
  provider TEXT NOT NULL,
  instance TEXT NOT NULL,
  external_id TEXT NOT NULL,
  source TEXT NOT NULL,
  PRIMARY KEY(episode_id,provider,instance,external_id)
);

CREATE TABLE tv_episodes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  episode_key TEXT NOT NULL UNIQUE,
  metadata_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE tv_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_id INTEGER NOT NULL REFERENCES "tv_target_keys"(id),
  acquisition_id INTEGER,
  event_key TEXT NOT NULL UNIQUE,
  stage TEXT NOT NULL,
  message TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(acquisition_id,target_id) REFERENCES "tv_attempt_keys"(id,target_id)
);

CREATE TABLE "tv_request_keys" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL REFERENCES users(id),
  target_id INTEGER NOT NULL REFERENCES "tv_target_keys"(id),
  request_key TEXT NOT NULL,
  UNIQUE(user_id,target_id,request_key), UNIQUE(id,target_id)
);

CREATE TABLE tv_request_origins (
  instance TEXT NOT NULL,
  external_request_id INTEGER NOT NULL,
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  request_id INTEGER NOT NULL UNIQUE REFERENCES "tv_request_keys"(id),
  source_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY(instance,external_request_id,entry_id)
);

CREATE TABLE tv_retention_evictions (
  id TEXT PRIMARY KEY NOT NULL,
  target_id INTEGER NOT NULL REFERENCES "tv_target_keys"(id),
  command_hash TEXT NOT NULL,
  plan_json TEXT NOT NULL,
  job_id INTEGER NOT NULL UNIQUE REFERENCES jobs(id),
  created_at TEXT NOT NULL,
  finished_at TEXT,
  result_json TEXT
);

CREATE TABLE tv_shadow_cases (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  input_hash TEXT NOT NULL UNIQUE, input_json TEXT NOT NULL,
  job_id INTEGER REFERENCES jobs(id), result_json TEXT, created_at TEXT NOT NULL
);

CREATE TABLE "tv_target_keys" (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  policy_key TEXT NOT NULL,
  policy_json TEXT NOT NULL,
  created_at TEXT NOT NULL, scope TEXT AS ('tv:' || id)
        REFERENCES lifecycle_publication_scopes(id) DEFERRABLE INITIALLY DEFERRED,
  UNIQUE(entry_id,policy_key), UNIQUE(id,entry_id)
);

CREATE TABLE "tv_version_keys"(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        target_id INTEGER NOT NULL, entry_id INTEGER NOT NULL,
        facts_json TEXT NOT NULL,
        version_id TEXT AS ('tv:' || id) UNIQUE
          REFERENCES lifecycle_versions(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
        , UNIQUE(id,entry_id), UNIQUE(id,target_id),
          FOREIGN KEY(target_id,entry_id) REFERENCES tv_target_keys(id,entry_id)
      );

CREATE TABLE "users" (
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

CREATE UNIQUE INDEX asset_file_inventory ON asset_file_keys(inventory_id);

CREATE UNIQUE INDEX book_attempt_per_transfer ON lifecycle_acquisition_transfers(transfer_id)
      WHERE acquisition_id GLOB 'book:*';

CREATE UNIQUE INDEX book_offer_by_attempt ON book_offers('book:' || id);

CREATE INDEX book_owner_by_book ON book_torrent_owners(book_id);

CREATE UNIQUE INDEX book_release_owner ON lifecycle_acquisition_releases(release_id)
      WHERE release_id GLOB 'book:*';

CREATE UNIQUE INDEX book_transfer_per_attempt ON lifecycle_acquisition_transfers(acquisition_id)
      WHERE acquisition_id GLOB 'book:*';

CREATE INDEX cross_seed_file_by_operation ON cross_seed_file_history(operation_id);

CREATE INDEX cross_seed_file_by_time ON cross_seed_file_history(source_id,seeded_at,torrent_id);

CREATE INDEX cross_seed_files_by_torrent ON cross_seed_file_history(torrent_id,source_id);

CREATE INDEX cross_seed_operations_by_show ON app_state(
      json_extract(value_json,'$.command.scope.targetId'),updated_at DESC,key
    ) WHERE key>='cross-seed:operation:' AND key<'cross-seed:operation:~'
      AND json_extract(value_json,'$.command.scope.media')='tv';

CREATE INDEX idx_app_login_attempts_expires_at ON app_login_attempts(expires_at);

CREATE INDEX idx_asset_files_asset_start ON "asset_file_keys"(asset_id, start);

CREATE INDEX idx_assets_book_created ON assets(book_id, created_at);

CREATE UNIQUE INDEX idx_assets_import_key ON assets(import_key);

CREATE INDEX idx_assets_manifestation ON assets(manifestation_id, sequence_in_manifestation);

CREATE INDEX idx_auth_codes_attempt_id ON auth_codes(attempt_id);

CREATE INDEX idx_auth_codes_expires_at ON auth_codes(expires_at);

CREATE INDEX idx_books_added_at ON books(added_at);

CREATE INDEX idx_books_added_by_user ON books(added_by_user_id);

CREATE INDEX idx_books_openlibrary_metadata_version ON books(openlibrary_metadata_version, id);

CREATE INDEX idx_job_commands_job ON job_commands(job_id, id);

CREATE UNIQUE INDEX idx_jobs_dedupe_key ON jobs(dedupe_key);

CREATE UNIQUE INDEX idx_manifestations_acquisition_key ON "manifestation_keys"(acquisition_key);

CREATE INDEX idx_manifestations_book ON "manifestation_keys"(book_id);

CREATE INDEX idx_plex_login_attempts_created_at ON plex_login_attempts(created_at);

CREATE INDEX idx_release_searches_book_user ON release_searches(book_id, user_id);

CREATE INDEX idx_release_searches_expires_at ON release_searches(expires_at);

CREATE INDEX idx_releases_book_media ON "book_offers"(book_id, media_type);

CREATE INDEX idx_releases_info_hash ON "book_offers"(info_hash);

CREATE INDEX idx_releases_provider_guid ON lifecycle_releases(provider,external_id);

CREATE INDEX idx_releases_url ON "book_offers"(url);

CREATE INDEX idx_sessions_expires_at ON sessions(expires_at);

CREATE INDEX idx_sessions_user_id ON sessions(user_id);

CREATE INDEX idx_torrent_cache_provider_guid ON torrent_cache(provider, provider_guid);

CREATE INDEX idx_torrent_cache_url ON torrent_cache(url);

CREATE INDEX idx_transfer_metric_samples_time ON transfer_metric_samples(resolution,observed_at);

CREATE INDEX jobs_book_acquire ON jobs(book_id) WHERE type='acquire';

CREATE INDEX jobs_book_activity ON jobs(book_id,id DESC) WHERE type IN ('acquire','download','import');

CREATE INDEX jobs_by_acquisition ON jobs(acquisition_id,id) WHERE acquisition_id IS NOT NULL;

CREATE INDEX jobs_by_release ON jobs(release_id, type) WHERE release_id IS NOT NULL;

CREATE INDEX jobs_release_download ON jobs(release_id,id DESC) WHERE type='download';

CREATE UNIQUE INDEX lifecycle_managed_path ON lifecycle_files(path) WHERE id LIKE 'managed:%';

CREATE INDEX lifecycle_tv_episode ON lifecycle_tv_items(episode_id);

CREATE UNIQUE INDEX lifecycle_video_version_attempt ON lifecycle_versions(acquisition_id)
      WHERE acquisition_id GLOB 'movie:*' OR acquisition_id GLOB 'tv:*';

CREATE UNIQUE INDEX manifestation_version ON manifestation_keys(version_id);

CREATE INDEX movie_acquisitions_target ON movie_attempt_keys(target_id,id);

CREATE INDEX movie_events_target ON movie_events(target_id, id);

CREATE UNIQUE INDEX movie_key_by_attempt ON movie_attempt_keys('movie:' || id);

CREATE INDEX operations_due ON operations(kind, status, due_ms);

CREATE INDEX operations_history ON operations(status, updated_ms);

CREATE INDEX release_feed_picked_seeds ON app_state(coalesce(json_extract(value_json,'$.command.releaseId'),json_extract(value_json,'$.feedReleaseId')))
  WHERE key >= 'cross-seed:operation:' AND key < 'cross-seed:operation:~'
    AND json_extract(value_json,'$.outcome.kind')='seeding';

CREATE INDEX release_feed_seed_operations ON app_state(coalesce(json_extract(value_json,'$.command.releaseId'),json_extract(value_json,'$.feedReleaseId')))
  WHERE key >= 'cross-seed:operation:' AND key < 'cross-seed:operation:~';

CREATE INDEX release_inbox_feed ON release_inbox(feed_id,id);

CREATE INDEX retention_evictions_job ON retention_evictions(job_id,id);

CREATE INDEX retention_evictions_resource ON retention_evictions(namespace,resource_id,finished_at);

CREATE INDEX screen_issues_by_movie ON screen_issues(user_id,movie_id,id DESC) WHERE movie_id IS NOT NULL;

CREATE INDEX screen_issues_by_tv ON screen_issues(user_id,tv_entry_id,id DESC) WHERE tv_entry_id IS NOT NULL;

CREATE INDEX screen_issues_by_user ON screen_issues(user_id,id DESC);

CREATE INDEX tv_absences_by_eviction ON tv_episode_absences(eviction_id);

CREATE INDEX tv_acquisitions_by_request ON tv_attempt_keys(request_id,id DESC);

CREATE INDEX tv_acquisitions_target ON tv_attempt_keys(target_id,id);

CREATE UNIQUE INDEX tv_claim_key ON tv_request_keys('tv:' || id);

CREATE INDEX tv_entries_by_tmdb ON tv_entries(json_extract(metadata_json,'$.tmdbId'));

CREATE INDEX tv_entry_refs_provider ON tv_entry_refs(provider,instance,external_id);

CREATE INDEX tv_events_target ON tv_events(target_id,id);

CREATE UNIQUE INDEX tv_key_by_attempt ON tv_attempt_keys('tv:' || id);

CREATE UNIQUE INDEX ux_releases_info_hash ON "book_offers"(info_hash);

CREATE UNIQUE INDEX ux_sessions_token_hash ON sessions(token_hash);

CREATE UNIQUE INDEX ux_users_provider_user ON users(provider, provider_user_id);

CREATE TRIGGER delete_asset_file AFTER DELETE ON asset_file_keys BEGIN
      DELETE FROM lifecycle_files WHERE id=OLD.inventory_id;
    END;

CREATE TRIGGER delete_managed_file AFTER DELETE ON managed_content_file_keys BEGIN
      DELETE FROM lifecycle_files WHERE id=OLD.inventory_id;
    END;

CREATE TRIGGER delete_torrent_transfer AFTER DELETE ON torrent_keys BEGIN
      DELETE FROM lifecycle_transfers WHERE id=OLD.transfer_id;
    END;

CREATE TRIGGER retention_eviction_plan_immutable BEFORE UPDATE OF namespace,resource_id,plan_json,job_id,created_at ON retention_evictions
BEGIN SELECT RAISE(ABORT,'Retention eviction plan is immutable'); END;

CREATE TRIGGER tv_shadow_input_immutable BEFORE UPDATE OF input_hash,input_json,created_at ON tv_shadow_cases
BEGIN SELECT RAISE(ABORT, 'TV shadow evidence is immutable'); END;

CREATE VIEW asset_files AS
      SELECT k."id",k."asset_id",f.path,k."source_path",f.size_bytes AS size,k."start",k."end",k."duration_ms",k."title",k."updated_at",k."identity_path" FROM asset_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id;

CREATE VIEW book_requests AS
    SELECT k.id,k.book_id,k.user_id,r.source,r.created_at FROM book_request_keys k
    JOIN lifecycle_requests r ON r.id='book:' || k.id AND r.user_id=k.user_id WHERE r.withdrawn_at IS NULL;

CREATE VIEW book_torrent_bindings AS
      SELECT b.torrent_id,b.book_id,o.id AS release_id,b.created_at
      FROM book_torrent_owners b
      LEFT JOIN lifecycle_acquisition_transfers x
        ON x.transfer_id='torrent:' || b.torrent_id AND x.acquisition_id GLOB 'book:*'
      LEFT JOIN book_offers o ON 'book:' || o.id=x.acquisition_id;

CREATE VIEW lifecycle_seed_consumers AS
    SELECT DISTINCT k.id AS file_id, x.transfer_id
    FROM managed_content_file_keys k JOIN lifecycle_seed_files x ON x.file_id=k.inventory_id;

CREATE VIEW managed_content_files AS
      SELECT k.id,f.path AS relative_path,f.size_bytes,k.probe_json,k.created_at
      FROM managed_content_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id;

CREATE VIEW manifestations AS
      SELECT k."id",k."book_id",k."kind",k."label",k."edition_note",k."selection_note",k."language",k."duration_ms",k."total_size",k."preferred_score",v.created_at,k."updated_at",k."acquisition_key" FROM manifestation_keys k JOIN lifecycle_versions v ON v.id=k.version_id;

CREATE VIEW media_torrents AS
      SELECT k.id,t.client_id,t.native_id,k.location_json,k.offer_key,k.observation_json,
        k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json
      FROM torrent_keys k JOIN lifecycle_transfers t ON t.id=k.transfer_id;

CREATE VIEW movie_acquisition_downloads AS
        SELECT a.id AS acquisition_id,t.id AS torrent_id
        FROM lifecycle_acquisition_transfers x
        JOIN movie_attempt_keys a ON 'movie:' || a.id=x.acquisition_id
        JOIN torrent_keys t ON t.transfer_id=x.transfer_id;

CREATE VIEW movie_acquisitions AS
      SELECT k.id,k.target_id,
        a.reason,j.id AS job_id,k.decision_json,a.finished_at,a.created_at
      FROM movie_attempt_keys k JOIN lifecycle_acquisitions a ON a.id='movie:' || k.id
      LEFT JOIN jobs j ON j.acquisition_id=a.id;

CREATE VIEW movie_publications AS
      SELECT k.id AS target_id,v.id AS version_id,f.expected_revision,f.created_at
      FROM movie_target_keys k JOIN lifecycle_publications p ON p.item_id='movie:' || k.id AND p.status='staged'
      JOIN movie_version_keys v ON v.version_id=p.version_id
      JOIN lifecycle_publication_intents f ON f.scope=p.item_id;

CREATE VIEW movie_requests AS
    SELECT k.id,k.user_id,k.target_id,r.created_at,r.withdrawn_at FROM movie_request_keys k
    JOIN lifecycle_requests r ON r.id='movie:' || k.id AND r.user_id=k.user_id;

CREATE VIEW movie_targets AS
      SELECT k.id,k.movie_id,k.policy_key,k.policy_json,v.id AS active_version_id,s.revision,k.created_at
      FROM movie_target_keys k JOIN lifecycle_publication_scopes s ON s.id=k.scope
      LEFT JOIN lifecycle_publications p ON p.item_id='movie:' || k.id AND p.status='active'
      LEFT JOIN movie_version_keys v ON v.version_id=p.version_id;

CREATE VIEW movie_version_files AS
        SELECT DISTINCT k.id AS version_id,m.id AS file_id,f.sequence
        FROM movie_version_keys k JOIN lifecycle_version_files f ON f.version_id=k.version_id
        JOIN managed_content_file_keys m ON m.inventory_id=f.file_id;

CREATE VIEW movie_versions AS
        SELECT k.id,k.movie_id,a.id AS acquisition_id,k.facts_json,v.created_at
        FROM movie_version_keys k JOIN lifecycle_versions v ON v.id=k.version_id
        -- Remove TEXT affinity to use the attempt key expression index.
        JOIN movie_attempt_keys a ON 'movie:' || a.id=+v.acquisition_id
        WHERE v.acquisition_id GLOB 'movie:*';

CREATE VIEW releases AS
      SELECT o.id,o.book_id,r.provider,r.external_id AS provider_guid,o.title,o.media_type,o.info_hash,o.size_bytes,o.url,
        a.created_at AS snatched_at,a.phase AS status,a.error,a.updated_at
      FROM book_offers o JOIN lifecycle_acquisitions a ON a.id='book:' || o.id
      JOIN lifecycle_acquisition_releases x ON x.acquisition_id=a.id
      -- Match the affinity of book_offer_by_attempt for provider/GUID lookups.
      JOIN lifecycle_releases r ON r.id=x.release_id AND +r.id='book:' || o.id;

CREATE VIEW tv_acquisition_downloads AS
        SELECT a.id AS acquisition_id,t.id AS torrent_id
        FROM lifecycle_acquisition_transfers x
        JOIN tv_attempt_keys a ON 'tv:' || a.id=x.acquisition_id
        JOIN torrent_keys t ON t.transfer_id=x.transfer_id;

CREATE VIEW tv_acquisitions AS
      SELECT k.id,k.target_id,k.request_id,
        a.reason,j.id AS job_id,k.decision_json,a.finished_at,a.created_at
      FROM tv_attempt_keys k JOIN lifecycle_acquisitions a ON a.id='tv:' || k.id
      LEFT JOIN jobs j ON j.acquisition_id=a.id;

CREATE VIEW tv_active_episodes AS
      SELECT i.target_id,i.entry_id,i.episode_id,v.id AS version_id
      FROM lifecycle_tv_items i JOIN lifecycle_publications p ON p.item_id=i.item_id AND p.status='active'
      JOIN tv_version_keys v ON v.version_id=p.version_id AND v.target_id=i.target_id;

CREATE VIEW tv_publications AS
      SELECT v.target_id,v.id AS version_id,f.expected_revision,f.created_at FROM tv_version_keys v
      JOIN lifecycle_publication_intents f ON f.scope='tv:' || v.target_id
      WHERE EXISTS(SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.version_id AND p.status='staged');

CREATE VIEW tv_request_episodes AS
    SELECT k.id AS request_id,i.entry_id,i.episode_id FROM tv_request_keys k
    JOIN lifecycle_request_items m ON m.id='tv:' || k.id
    JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=k.target_id;

CREATE VIEW tv_requests AS
    SELECT k.id,k.user_id,k.target_id,k.request_key,r.withdrawn_at,r.created_at FROM tv_request_keys k
    JOIN lifecycle_requests r ON r.id='tv:' || k.id AND r.user_id=k.user_id;

CREATE VIEW tv_targets AS
      SELECT k.id,k.entry_id,k.policy_key,k.policy_json,s.revision,k.created_at
      FROM tv_target_keys k JOIN lifecycle_publication_scopes s ON s.id=k.scope;

CREATE VIEW tv_version_file_episodes AS
      SELECT k.id AS version_id,m.id AS file_id,k.entry_id,i.episode_id
      FROM tv_version_keys k JOIN lifecycle_version_files f ON f.version_id=k.version_id
      JOIN managed_content_file_keys m ON m.inventory_id=f.file_id
      JOIN lifecycle_tv_items i ON i.item_id=f.item_id AND i.target_id=k.target_id AND i.entry_id=k.entry_id;

CREATE VIEW tv_version_files AS
        SELECT DISTINCT k.id AS version_id,k.entry_id,m.id AS file_id,f.sequence
        FROM tv_version_keys k JOIN lifecycle_version_files f ON f.version_id=k.version_id
        JOIN managed_content_file_keys m ON m.inventory_id=f.file_id;

CREATE VIEW tv_versions AS
        SELECT k.id,k.entry_id,k.target_id,a.id AS acquisition_id,k.facts_json,v.created_at
        FROM tv_version_keys k JOIN lifecycle_versions v ON v.id=k.version_id
        -- Remove TEXT affinity to use the attempt key expression index.
        JOIN tv_attempt_keys a ON 'tv:' || a.id=+v.acquisition_id
        WHERE v.acquisition_id GLOB 'tv:*';
