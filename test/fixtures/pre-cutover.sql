-- Empty schema 74 before journal finalization. From sqlite_schema in 2571d50a, in creation order.
CREATE TABLE schema_migrations (id INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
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
CREATE TABLE releases (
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
CREATE TABLE asset_files (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  asset_id INTEGER NOT NULL,
  path TEXT NOT NULL,
  source_path TEXT NULL,
  size INTEGER NOT NULL,
  start INTEGER NOT NULL,
  end INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL,
  title TEXT NULL,
  updated_at TEXT NOT NULL, identity_path TEXT NULL,
  FOREIGN KEY (asset_id) REFERENCES assets(id) ON DELETE CASCADE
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
  FOREIGN KEY (manifestation_id) REFERENCES manifestations(id) ON DELETE CASCADE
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
  FOREIGN KEY (manifestation_id) REFERENCES manifestations(id) ON DELETE CASCADE
);
CREATE TABLE plex_login_attempts (
  pin_id INTEGER PRIMARY KEY,
  client_identifier TEXT NOT NULL,
  public_jwk_json TEXT NOT NULL,
  private_key_pkcs8 TEXT NOT NULL,
  created_at TEXT NOT NULL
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
CREATE INDEX idx_books_added_at ON books(added_at);
CREATE INDEX idx_releases_book_status ON releases(book_id, status);
CREATE INDEX idx_releases_book_media ON releases(book_id, media_type);
CREATE INDEX idx_releases_info_hash ON releases(info_hash);
CREATE INDEX idx_releases_provider_guid ON releases(provider, provider_guid);
CREATE INDEX idx_releases_url ON releases(url);
CREATE INDEX idx_asset_files_asset_start ON asset_files(asset_id, start);
CREATE INDEX idx_torrent_cache_provider_guid ON torrent_cache(provider, provider_guid);
CREATE INDEX idx_torrent_cache_url ON torrent_cache(url);
CREATE UNIQUE INDEX ux_releases_info_hash ON releases(info_hash);
CREATE INDEX idx_plex_login_attempts_created_at ON plex_login_attempts(created_at);
CREATE TABLE app_login_attempts (
  id TEXT PRIMARY KEY,
  redirect_uri TEXT NOT NULL,
  state TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  created_at TEXT NOT NULL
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
CREATE INDEX idx_app_login_attempts_expires_at ON app_login_attempts(expires_at);
CREATE INDEX idx_auth_codes_attempt_id ON auth_codes(attempt_id);
CREATE INDEX idx_auth_codes_expires_at ON auth_codes(expires_at);
CREATE TABLE app_state (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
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
CREATE UNIQUE INDEX ux_users_provider_user ON users(provider, provider_user_id);
CREATE TABLE manifestations (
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
  updated_at TEXT NOT NULL, acquisition_key TEXT NULL,
  FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE
);
CREATE INDEX idx_manifestations_book ON manifestations(book_id);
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
CREATE INDEX idx_release_searches_expires_at ON release_searches(expires_at);
CREATE INDEX idx_release_searches_book_user ON release_searches(book_id, user_id);
CREATE TABLE "assets" (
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
      updated_at TEXT NOT NULL, import_key TEXT NULL,
      FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE,
      FOREIGN KEY (source_release_id) REFERENCES releases(id) ON DELETE SET NULL
    );
CREATE INDEX idx_assets_book_created ON assets(book_id, created_at);
CREATE INDEX idx_assets_manifestation ON assets(manifestation_id, sequence_in_manifestation);
CREATE INDEX idx_books_added_by_user ON books(added_by_user_id);
CREATE INDEX idx_books_openlibrary_metadata_version ON books(openlibrary_metadata_version, id);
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
CREATE UNIQUE INDEX ux_sessions_token_hash ON sessions(token_hash);
CREATE INDEX idx_sessions_user_id ON sessions(user_id);
CREATE INDEX idx_sessions_expires_at ON sessions(expires_at);
CREATE UNIQUE INDEX idx_manifestations_acquisition_key ON manifestations(acquisition_key);
CREATE UNIQUE INDEX idx_assets_import_key ON assets(import_key);
CREATE TABLE "jobs" (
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
CREATE INDEX idx_jobs_status_next_created ON jobs(status, next_run_at, created_at);
CREATE UNIQUE INDEX idx_jobs_dedupe_key ON jobs(dedupe_key);
CREATE TABLE job_executions (
        job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
        run_id TEXT NOT NULL UNIQUE, owner_token TEXT
      );
CREATE TABLE job_commands (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
      kind TEXT NOT NULL CHECK (kind IN ('enqueue', 'cancel', 'retry')),
      generation INTEGER NOT NULL,
      run_id TEXT,
      payload_json TEXT,
      created_at TEXT NOT NULL
    );
CREATE INDEX idx_job_commands_job ON job_commands(job_id, id);
CREATE TABLE movies (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  tmdb_id INTEGER NOT NULL UNIQUE,
  metadata_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE movie_targets (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  movie_id INTEGER NOT NULL REFERENCES movies(id),
  policy_key TEXT NOT NULL,
  policy_json TEXT NOT NULL,
  active_version_id INTEGER REFERENCES movie_versions(id),
  revision INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  UNIQUE(movie_id, policy_key)
);
CREATE TABLE movie_requests (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL REFERENCES users(id),
  target_id INTEGER NOT NULL REFERENCES movie_targets(id),
  created_at TEXT NOT NULL, withdrawn_at TEXT,
  UNIQUE(user_id, target_id)
);
CREATE TABLE movie_acquisitions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_id INTEGER NOT NULL REFERENCES movie_targets(id),
  reason TEXT NOT NULL CHECK(reason IN ('initial', 'upgrade', 'recovery')),
  job_id INTEGER UNIQUE REFERENCES jobs(id),
  decision_json TEXT,
  finished_at TEXT,
  created_at TEXT NOT NULL
);
CREATE INDEX movie_acquisitions_target ON movie_acquisitions(target_id, id);
CREATE TABLE movie_versions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  movie_id INTEGER NOT NULL REFERENCES movies(id),
  acquisition_id INTEGER NOT NULL UNIQUE REFERENCES movie_acquisitions(id),
  facts_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE managed_content_files (
  id TEXT PRIMARY KEY,
  relative_path TEXT NOT NULL UNIQUE,
  size_bytes INTEGER NOT NULL,
  probe_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE movie_version_files (
  version_id INTEGER NOT NULL REFERENCES movie_versions(id),
  file_id TEXT NOT NULL REFERENCES managed_content_files(id),
  sequence INTEGER NOT NULL,
  PRIMARY KEY(version_id, file_id), UNIQUE(version_id, sequence)
);
CREATE TABLE movie_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_id INTEGER NOT NULL REFERENCES movie_targets(id),
  acquisition_id INTEGER REFERENCES movie_acquisitions(id),
  event_key TEXT NOT NULL UNIQUE,
  stage TEXT NOT NULL,
  message TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX movie_events_target ON movie_events(target_id, id);
CREATE TABLE movie_publications (
    target_id INTEGER PRIMARY KEY REFERENCES movie_targets(id),
    version_id INTEGER NOT NULL REFERENCES movie_versions(id),
    expected_revision INTEGER NOT NULL,
    created_at TEXT NOT NULL
  );
CREATE TABLE movie_release_searches (
      id TEXT PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id),
      target_id INTEGER NOT NULL REFERENCES movie_targets(id),
      offers_json TEXT NOT NULL, expires_at TEXT NOT NULL
    );
CREATE TABLE media_torrents (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, native_id TEXT NOT NULL,
      location_json TEXT NOT NULL, offer_key TEXT NOT NULL, observation_json TEXT, backend TEXT, root_path TEXT, root_token TEXT, ownership_tag TEXT, stewardship_binding_json TEXT NULL,
      UNIQUE(client_id,native_id)
    );
CREATE TABLE movie_acquisition_downloads (
      acquisition_id INTEGER NOT NULL REFERENCES movie_acquisitions(id),
      torrent_id INTEGER NOT NULL REFERENCES media_torrents(id),
      PRIMARY KEY(acquisition_id,torrent_id)
    );
CREATE TABLE movie_shadow_cases (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  input_hash TEXT NOT NULL UNIQUE, input_json TEXT NOT NULL,
  job_id INTEGER REFERENCES jobs(id), result_json TEXT, review_json TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE movie_request_feeds(instance TEXT PRIMARY KEY, baseline_id INTEGER NOT NULL, cursor TEXT NOT NULL, created_at TEXT NOT NULL);
CREATE TABLE movie_request_origins(
  instance TEXT NOT NULL REFERENCES movie_request_feeds(instance), external_request_id INTEGER NOT NULL,
  request_id INTEGER NOT NULL REFERENCES movie_requests(id), source_json TEXT NOT NULL, created_at TEXT NOT NULL,
  PRIMARY KEY(instance,external_request_id)
);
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
CREATE TABLE release_inbox (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  feed_id TEXT NOT NULL REFERENCES indexer_feeds(id),
  release_key TEXT NOT NULL,
  content_key TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  first_seen_at TEXT NOT NULL,
  UNIQUE(feed_id,release_key,content_key)
);
CREATE INDEX release_inbox_feed ON release_inbox(feed_id,id);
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
CREATE TABLE tv_entries (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  catalog_key TEXT NOT NULL UNIQUE,
  metadata_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE tv_entry_refs (
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  provider TEXT NOT NULL,
  instance TEXT NOT NULL,
  external_id TEXT NOT NULL,
  source TEXT NOT NULL,
  PRIMARY KEY(entry_id,provider,instance,external_id)
);
CREATE INDEX tv_entry_refs_provider ON tv_entry_refs(provider,instance,external_id);
CREATE TABLE tv_episodes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  episode_key TEXT NOT NULL UNIQUE,
  metadata_json TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE tv_entry_episodes (
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  episode_id INTEGER NOT NULL REFERENCES tv_episodes(id),
  PRIMARY KEY(entry_id,episode_id)
);
CREATE TABLE tv_episode_refs (
  episode_id INTEGER NOT NULL REFERENCES tv_episodes(id),
  provider TEXT NOT NULL,
  instance TEXT NOT NULL,
  external_id TEXT NOT NULL,
  source TEXT NOT NULL,
  PRIMARY KEY(episode_id,provider,instance,external_id)
);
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
CREATE TABLE tv_entry_relations (
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  related_key TEXT NOT NULL,
  title TEXT NOT NULL,
  relation TEXT NOT NULL,
  source TEXT NOT NULL,
  PRIMARY KEY(entry_id,related_key,relation,source)
);
CREATE TABLE tv_targets (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  policy_key TEXT NOT NULL,
  policy_json TEXT NOT NULL,
  revision INTEGER NOT NULL DEFAULT 0 CHECK(revision >= 0),
  created_at TEXT NOT NULL,
  UNIQUE(entry_id,policy_key), UNIQUE(id,entry_id)
);
CREATE TABLE tv_requests (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL REFERENCES users(id),
  target_id INTEGER NOT NULL REFERENCES tv_targets(id),
  request_key TEXT NOT NULL,
  withdrawn_at TEXT,
  created_at TEXT NOT NULL,
  UNIQUE(user_id,target_id,request_key), UNIQUE(id,target_id)
);
CREATE TABLE tv_request_episodes (
  request_id INTEGER NOT NULL REFERENCES tv_requests(id),
  entry_id INTEGER NOT NULL,
  episode_id INTEGER NOT NULL,
  PRIMARY KEY(request_id,episode_id),
  FOREIGN KEY(entry_id,episode_id) REFERENCES tv_entry_episodes(entry_id,episode_id)
);
CREATE TABLE tv_request_origins (
  instance TEXT NOT NULL,
  external_request_id INTEGER NOT NULL,
  entry_id INTEGER NOT NULL REFERENCES tv_entries(id),
  request_id INTEGER NOT NULL UNIQUE REFERENCES tv_requests(id),
  source_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY(instance,external_request_id,entry_id)
);
CREATE TABLE tv_acquisitions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_id INTEGER NOT NULL REFERENCES tv_targets(id),
  request_id INTEGER,
  reason TEXT NOT NULL CHECK(reason IN ('initial','upgrade','recovery')),
  job_id INTEGER UNIQUE REFERENCES jobs(id),
  decision_json TEXT,
  finished_at TEXT,
  created_at TEXT NOT NULL,
  UNIQUE(id,target_id),
  FOREIGN KEY(request_id,target_id) REFERENCES tv_requests(id,target_id)
);
CREATE INDEX tv_acquisitions_target ON tv_acquisitions(target_id,id);
CREATE TABLE tv_acquisition_downloads (
  acquisition_id INTEGER NOT NULL REFERENCES tv_acquisitions(id),
  torrent_id INTEGER NOT NULL REFERENCES media_torrents(id),
  PRIMARY KEY(acquisition_id,torrent_id)
);
CREATE TABLE tv_versions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  entry_id INTEGER NOT NULL,
  target_id INTEGER NOT NULL,
  acquisition_id INTEGER NOT NULL UNIQUE,
  facts_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  UNIQUE(id,entry_id), UNIQUE(id,target_id),
  FOREIGN KEY(target_id,entry_id) REFERENCES tv_targets(id,entry_id),
  FOREIGN KEY(acquisition_id,target_id) REFERENCES tv_acquisitions(id,target_id)
);
CREATE TABLE tv_version_files (
  version_id INTEGER NOT NULL,
  entry_id INTEGER NOT NULL,
  file_id TEXT NOT NULL REFERENCES managed_content_files(id),
  sequence INTEGER NOT NULL CHECK(sequence >= 0),
  PRIMARY KEY(version_id,file_id), UNIQUE(version_id,sequence),
  UNIQUE(version_id,file_id,entry_id),
  FOREIGN KEY(version_id,entry_id) REFERENCES tv_versions(id,entry_id)
);
CREATE TABLE tv_version_file_episodes (
  version_id INTEGER NOT NULL,
  file_id TEXT NOT NULL,
  entry_id INTEGER NOT NULL,
  episode_id INTEGER NOT NULL,
  PRIMARY KEY(version_id,file_id,episode_id),
  FOREIGN KEY(version_id,file_id,entry_id) REFERENCES tv_version_files(version_id,file_id,entry_id),
  FOREIGN KEY(entry_id,episode_id) REFERENCES tv_entry_episodes(entry_id,episode_id)
);
CREATE TABLE tv_publications (
  target_id INTEGER PRIMARY KEY,
  version_id INTEGER NOT NULL,
  expected_revision INTEGER NOT NULL CHECK(expected_revision >= 0),
  created_at TEXT NOT NULL,
  FOREIGN KEY(version_id,target_id) REFERENCES tv_versions(id,target_id)
);
CREATE TABLE tv_active_episodes (
  target_id INTEGER NOT NULL,
  entry_id INTEGER NOT NULL,
  episode_id INTEGER NOT NULL,
  version_id INTEGER NOT NULL,
  PRIMARY KEY(target_id,episode_id),
  FOREIGN KEY(target_id,entry_id) REFERENCES tv_targets(id,entry_id),
  FOREIGN KEY(entry_id,episode_id) REFERENCES tv_entry_episodes(entry_id,episode_id),
  FOREIGN KEY(version_id,target_id) REFERENCES tv_versions(id,target_id)
);
CREATE TABLE tv_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  target_id INTEGER NOT NULL REFERENCES tv_targets(id),
  acquisition_id INTEGER,
  event_key TEXT NOT NULL UNIQUE,
  stage TEXT NOT NULL,
  message TEXT NOT NULL,
  created_at TEXT NOT NULL,
  FOREIGN KEY(acquisition_id,target_id) REFERENCES tv_acquisitions(id,target_id)
);
CREATE INDEX tv_events_target ON tv_events(target_id,id);
CREATE TABLE retention_resources (
  namespace TEXT NOT NULL CHECK (length(namespace) BETWEEN 1 AND 64),
  resource_id TEXT NOT NULL CHECK (length(resource_id) BETWEEN 1 AND 256),
  desired_presence TEXT NOT NULL CHECK (desired_presence IN ('present','evicted')),
  actual_presence TEXT NOT NULL CHECK (actual_presence IN ('present','missing','unknown')),
  revision INTEGER NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
  updated_at TEXT NOT NULL,
  PRIMARY KEY(namespace,resource_id)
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
CREATE TABLE tv_shadow_cases (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  input_hash TEXT NOT NULL UNIQUE, input_json TEXT NOT NULL,
  job_id INTEGER REFERENCES jobs(id), result_json TEXT, created_at TEXT NOT NULL
);
CREATE TRIGGER tv_shadow_input_immutable BEFORE UPDATE OF input_hash,input_json,created_at ON tv_shadow_cases
BEGIN SELECT RAISE(ABORT, 'TV shadow evidence is immutable'); END;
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
CREATE INDEX retention_evictions_job ON retention_evictions(job_id,id);
CREATE INDEX retention_evictions_resource ON retention_evictions(namespace,resource_id,finished_at);
CREATE TRIGGER retention_eviction_plan_immutable BEFORE UPDATE OF namespace,resource_id,plan_json,job_id,created_at ON retention_evictions
BEGIN SELECT RAISE(ABORT,'Retention eviction plan is immutable'); END;
CREATE TABLE media_content_losses (
  file_id TEXT PRIMARY KEY NOT NULL REFERENCES managed_content_files(id),
  namespace TEXT NOT NULL CHECK(namespace IN ('movie-target','tv-target')),
  target_id INTEGER NOT NULL,
  operation_id TEXT NOT NULL,
  observed_at TEXT NOT NULL
);
CREATE TABLE tv_retention_evictions (
  id TEXT PRIMARY KEY NOT NULL,
  target_id INTEGER NOT NULL REFERENCES tv_targets(id),
  command_hash TEXT NOT NULL,
  plan_json TEXT NOT NULL,
  job_id INTEGER NOT NULL UNIQUE REFERENCES jobs(id),
  created_at TEXT NOT NULL,
  finished_at TEXT,
  result_json TEXT
);
CREATE TABLE book_torrent_bindings (
  torrent_id INTEGER PRIMARY KEY REFERENCES media_torrents(id),
  -- No book FK: ownership tombstones must survive deletion of the domain object.
  book_id INTEGER NOT NULL,
  release_id INTEGER UNIQUE REFERENCES releases(id) ON DELETE SET NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX idx_book_torrent_bindings_book ON book_torrent_bindings(book_id);
CREATE TABLE transfer_metric_records (
  torrent_id INTEGER PRIMARY KEY, binding_digest TEXT NOT NULL,
  observed_at TEXT NOT NULL, snapshot_json TEXT NOT NULL
);
CREATE TABLE transfer_metric_samples (
  resolution TEXT NOT NULL CHECK(resolution IN ('raw','hourly')),
  bucket TEXT NOT NULL, observed_at TEXT NOT NULL, snapshot_json TEXT NOT NULL,
  PRIMARY KEY(resolution,bucket)
);
CREATE INDEX idx_transfer_metric_samples_time ON transfer_metric_samples(resolution,observed_at);
CREATE TABLE transfer_tracker_mappings (
  hostname TEXT PRIMARY KEY NOT NULL, inferred_name TEXT, manual_name TEXT,
  updated_at TEXT NOT NULL
);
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
CREATE INDEX tv_active_episodes_by_episode ON tv_active_episodes(episode_id);
CREATE INDEX tv_request_episodes_by_episode ON tv_request_episodes(episode_id);
CREATE INDEX tv_entries_by_tmdb ON tv_entries(json_extract(metadata_json,'$.tmdbId'));
CREATE INDEX tv_acquisitions_by_request ON tv_acquisitions(request_id,id DESC);
CREATE INDEX cross_seed_operations_by_show ON app_state(
      json_extract(value_json,'$.command.scope.targetId'),updated_at DESC,key
    ) WHERE key>='cross-seed:operation:' AND key<'cross-seed:operation:~'
      AND json_extract(value_json,'$.command.scope.media')='tv';
CREATE INDEX jobs_book_activity ON jobs(book_id,id DESC) WHERE type IN ('acquire','download','import');
CREATE INDEX jobs_book_acquire ON jobs(book_id) WHERE type='acquire';
CREATE INDEX jobs_release_download ON jobs(release_id,id DESC) WHERE type='download';
CREATE TABLE acquisition_latency_receipts (
      media TEXT NOT NULL CHECK(media IN ('movie','tv')),
      acquisition_id INTEGER NOT NULL,
      PRIMARY KEY(media,acquisition_id)
    ) WITHOUT ROWID;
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
CREATE INDEX screen_issues_by_user ON screen_issues(user_id,id DESC);
CREATE INDEX screen_issues_by_movie ON screen_issues(user_id,movie_id,id DESC) WHERE movie_id IS NOT NULL;
CREATE INDEX screen_issues_by_tv ON screen_issues(user_id,tv_entry_id,id DESC) WHERE tv_entry_id IS NOT NULL;
CREATE TABLE release_feed_picks (
  release_id INTEGER NOT NULL REFERENCES release_inbox(id),
  target_kind TEXT NOT NULL,
  target_id INTEGER NOT NULL,
  purpose TEXT NOT NULL CHECK(purpose IN ('initial','upgrade','recovery')),
  PRIMARY KEY(release_id,target_kind,target_id,purpose)
) WITHOUT ROWID;
CREATE INDEX release_feed_seed_operations ON app_state(coalesce(json_extract(value_json,'$.command.releaseId'),json_extract(value_json,'$.feedReleaseId')))
  WHERE key >= 'cross-seed:operation:' AND key < 'cross-seed:operation:~';
CREATE INDEX release_feed_picked_seeds ON app_state(coalesce(json_extract(value_json,'$.command.releaseId'),json_extract(value_json,'$.feedReleaseId')))
  WHERE key >= 'cross-seed:operation:' AND key < 'cross-seed:operation:~'
    AND json_extract(value_json,'$.outcome.kind')='seeding';
CREATE TABLE cross_seed_file_history (
  source_id TEXT NOT NULL,
  torrent_id INTEGER NOT NULL,
  operation_id TEXT NOT NULL,
  seeded_at TEXT NOT NULL,
  PRIMARY KEY(source_id,torrent_id)
) WITHOUT ROWID;
CREATE INDEX cross_seed_file_by_operation ON cross_seed_file_history(operation_id);
CREATE INDEX cross_seed_file_by_time ON cross_seed_file_history(source_id,seeded_at,torrent_id);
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
CREATE INDEX operations_due ON operations(kind, status, due_ms);
CREATE INDEX operations_history ON operations(status, updated_ms);
CREATE INDEX jobs_by_release ON jobs(release_id, type) WHERE release_id IS NOT NULL;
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
      created_at TEXT NOT NULL, withdrawn_at TEXT,
      UNIQUE(book_id,user_id)
    );
CREATE INDEX reuse_by_offer ON app_state(
    json_extract(value_json,'$.offerKey'),json_extract(value_json,'$.command.scope.media'),
    json_extract(value_json,'$.command.scope.targetId')
  ) WHERE key>='cross-seed:operation:' AND key<'cross-seed:operation:~';
