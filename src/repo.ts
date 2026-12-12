import { Database } from "bun:sqlite";
import { readHomeRecent, type HomeRecentInput } from "./media/home-recent";
import { readMigrationCoverage } from "./media/library-migration";
import path from "node:path";
import { MovieRepo } from "./movies/repo";
import { ScreenIssuesRepo } from "./issues/repo";
import { MovieShadowRepo } from "./movies/shadow-repo";
import { MovieSeerrRepo } from "./movies/seerr-repo";
import { ReleaseInboxRepo } from "./media/release-inbox";
import { CrossSeedRepo, crossSeedRegistrationKey } from "./media/cross-seed-state";
import { TransferMetricsRepo } from "./media/transfer-metrics";
import { TrackerAnnounceState } from "./media/tracker-announce-state";
import { ReleaseHealthRepo } from "./media/release-health";
import { TorrentRecordsRepo } from "./media/torrent-records";
import type { TorrentRef, DownloadLocation } from "./media/torrent-client";
import type { CrossSeedScope } from "./media/cross-seed-state";
import { BookTorrentsRepo } from "./media/book-torrents";
import { TvRepo } from "./tv/repo";
import { RetentionRepo } from "./media/retention-repo";
import { readRecoveryInventory, type RecoveryReadInput } from "./media/recovery-query";
import { readStewardshipInventory, type StewardshipInventoryInput } from "./media/stewardship-inventory";
import { readStewardshipTitles, type StewardshipTitleInput } from "./media/stewardship-titles";
import { ContentLossRepo } from "./media/content-loss";
import { TvRetentionRepo } from "./media/tv-retention-repo";
import { assertNoPendingTorrentRetirements } from "./media/torrent-retirement-admission";
import { readConsumerCount } from "./media/torrent-retirement-query";
import type { RetirementBinding } from "./media/torrent-retirement-types";
import { TvShadowRepo } from "./tv/shadow-repo";
import { ActivityReads } from "./activity-reads";
import { NotificationsRepo } from "./notifications/repo";

import { nowIso, finalizeJobJournalMigration } from "./db";
import { immediateTransaction, type SyncTransactionCallback } from "./db-transaction";
import { randomUUID } from "node:crypto";
import { jobJournalReader, type JobJournalReader, type JobCommand } from "./worker/job-journal";
import { pseudoProgressForBook } from "./library/progress";
import { deriveBookStatus, deriveMediaStatus, MediaStatus, ReleaseStatus } from "./library/status";
import { defaultSettings, parseSettings } from "./settings";
import { selectPreferredAudioManifestation, selectPreferredDownloadableEbookAsset } from "./library/asset-selection";
import type {
  AppSettings,
  AppLoginAttemptRow,
  AuthProvider,
  AuthCodeRow,
  AssetFileRow,
  ManifestationTranscriptRow,
  AssetTranscriptStatus,
  AssetRow,
  BookRow,
  BookSeriesMembership,
  ManifestationKind,
  ManifestationRow,
  ChapterAnalysisRow,
  ChapterAnalysisStatus,
  DownloadView,
  JobRow,
  JobStatus,
  JobType,
  LibraryBook,
  MediaType,
  ReleaseSearchRow,
  ReleaseRow,
  SessionWithUserRow,
  SessionKind,
  UserRow,
  TorrentCacheRow,
  PlexLoginAttemptRow
} from "./app-types";

type CreateBookInput = {
  title: string;
  author: string;
  addedByUserId?: number | null;
};

type CreateReleaseInput = {
  bookId: number;
  provider: string;
  providerGuid?: string | null;
  title: string;
  mediaType: MediaType;
  infoHash: string;
  sizeBytes?: number | null;
  url: string;
  status?: ReleaseStatus;
};

type CreateReleaseSearchInput = {
  id: string;
  userId?: number | null;
  bookId: number;
  mediaType: MediaType;
  query: string;
  resultsJson: string;
  expiresAt: string;
};

type CreateJobInput = {
  type: JobType;
  status?: JobStatus;
  bookId?: number | null;
  releaseId?: number | null;
  payload?: unknown;
  maxAttempts?: number;
  nextRunAt?: string | null;
  idempotencyKey?: string;
};

type UpsertChapterAnalysisInput = {
  manifestationId: number;
  status: ChapterAnalysisStatus;
  source: string;
  algorithmVersion: string;
  fingerprint: string;
  chaptersJson?: string | null;
  debugJson?: string | null;
  resolvedBoundaryCount?: number;
  totalBoundaryCount?: number;
  error?: string | null;
};

type UpsertManifestationTranscriptInput = {
  manifestationId: number;
  status: AssetTranscriptStatus;
  source: string;
  algorithmVersion: string;
  fingerprint: string;
  transcriptPath?: string | null;
  error?: string | null;
};

type AddAssetInput = {
  bookId: number;
  kind: "single" | "multi";
  mime: string;
  totalSize: number;
  durationMs?: number | null;
  sourceReleaseId?: number | null;
  // Assets are containers inside a manifestation. Callers must create or
  // choose the manifestation explicitly before inserting an asset; otherwise
  // a lost handoff silently creates poisoned edition state.
  manifestationId: number;
  sequenceInManifestation?: number;
  importNote?: string | null;
  importKey?: string;
  files: Array<{
    path: string;
    sourcePath?: string | null;
    identityPath?: string | null;
    size: number;
    start: number;
    end: number;
    durationMs: number;
    title?: string | null;
  }>;
};

type AddManifestationInput = {
  bookId: number;
  kind: ManifestationKind;
  label?: string | null;
  editionNote?: string | null;
  selectionNote?: string | null;
  language?: string | null;
  durationMs?: number | null;
  totalSize?: number;
  preferredScore?: number;
};

type UpsertUserInput = {
  provider: AuthProvider;
  providerUserId: string;
  username: string;
  displayName?: string | null;
  thumbUrl?: string | null;
  isAdmin?: boolean;
};

function parseIdentifiers(value: string | null): Record<string, string> {
  if (!value) return {};
  try {
    const parsed = JSON.parse(value) as Record<string, string>;
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function parseSeries(value: string | null): BookSeriesMembership[] {
  if (!value) return [];
  try {
    const parsed = JSON.parse(value) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed
      .map((item): BookSeriesMembership | null => {
        if (!item || typeof item !== "object") return null;
        const raw = item as Record<string, unknown>;
        const name = typeof raw.name === "string" ? raw.name.trim() : "";
        if (!name) return null;
        const key = typeof raw.key === "string" && raw.key.trim() ? raw.key.trim() : null;
        const position = typeof raw.position === "string" && raw.position.trim() ? raw.position.trim() : null;
        return { key, name, position };
      })
      .filter((item): item is BookSeriesMembership => item !== null);
  } catch {
    return [];
  }
}

function normalizeSeries(series: BookSeriesMembership[] | undefined): BookSeriesMembership[] {
  if (!series) return [];
  const seen = new Set<string>();
  const out: BookSeriesMembership[] = [];
  for (const item of series) {
    const name = item.name.trim();
    if (!name) continue;
    const key = item.key?.trim() || null;
    const position = item.position?.trim() || null;
    const dedupeKey = key ? `key:${key}` : `name:${name.toLowerCase()}`;
    if (seen.has(dedupeKey)) continue;
    seen.add(dedupeKey);
    out.push({ key, name, position });
  }
  return out;
}

function seriesMatches(
  bookSeries: BookSeriesMembership[],
  target: { seriesKey?: string | null; seriesName?: string | null }
): boolean {
  const key = target.seriesKey?.trim() || null;
  const name = target.seriesName?.trim().toLowerCase() || null;
  return bookSeries.some((series) => {
    if (key && series.key === key) return true;
    return Boolean(!key && name && series.name.toLowerCase() === name);
  });
}

function seriesPositionSortKey(
  book: LibraryBook,
  target: { seriesKey?: string | null; seriesName?: string | null }
): number {
  const key = target.seriesKey?.trim() || null;
  const name = target.seriesName?.trim().toLowerCase() || null;
  const series = book.series.find((candidate) => {
    if (key && candidate.key === key) return true;
    return Boolean(!key && name && candidate.name.toLowerCase() === name);
  });
  const numeric = series?.position ? Number(series.position) : NaN;
  return Number.isFinite(numeric) ? numeric : Number.POSITIVE_INFINITY;
}

function stringifySettings(value: AppSettings): string {
  return JSON.stringify(value, null, 2);
}

function normalizeHash(hash: string): string {
  return hash.trim().toLowerCase();
}

function assertPositiveInt(value: number): void {
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error("Expected positive integer id");
  }
}

export const PLEX_OWNER_DEVICE_STATE = "plex-owner-device";

export class BooksRepo {
  get notifications() { return new NotificationsRepo(this.db, this.beforeWrite); }
  get trackerAnnounces() { return new TrackerAnnounceState(this.db, this.beforeWrite); }
  get activityReads() { return new ActivityReads(this.db); }
  get transferMetrics() {
    return new TransferMetricsRepo(this.db, this.beforeWrite, id => this.getJob(id), () => this.readSettings()?.prowlarr.url ?? null);
  }
  get crossSeed() { return new CrossSeedRepo(this.db, this.beforeWrite); }
  get releaseHealth() { return new ReleaseHealthRepo(this.db, this.beforeWrite); }
  reuseTorrent(ref: TorrentRef) { return new TorrentRecordsRepo(this.db, this.beforeWrite).get(ref.clientId, ref.nativeId); }
  reserveReuseTorrent(ref: TorrentRef, location: DownloadLocation, offerKey: string, scope: CrossSeedScope, operationId: string) {
    return this.transaction(() => {
      const owner = this.crossSeed.registrationOwner(ref);
      if (owner && owner !== operationId && this.reuseTorrent(ref)) throw new Error("Reuse registration belongs to another operation");
      const record = new TorrentRecordsRepo(this.db, this.beforeWrite).reserve(ref, location, offerKey,
        { ownership_tag: scope.media === "tv" ? "Podible TV" : scope.media === "movie" ? "Podible Movies" : "Podible Books" });
      this.setJsonState(crossSeedRegistrationKey(ref), { operationId });
      return record;
    });
  }
  get movieSeerr() { return new MovieSeerrRepo(this.db, this.beforeWrite); }
  get screenIssues() { return new ScreenIssuesRepo(this.db, this.beforeWrite); }
  get releaseInbox() { return new ReleaseInboxRepo(this.db, this.beforeWrite); }
  get bookTorrents() { return new BookTorrentsRepo(this.db, this.beforeWrite); }
  get movieShadow() {
    return new MovieShadowRepo(this.db, this.beforeWrite, (id) => this.getJob(id));
  }
  get movies() {
    return new MovieRepo(this.db, this.beforeWrite, (id) => this.getJob(id));
  }
  get tv() { return new TvRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  get tvShadow() { return new TvShadowRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  get retention() { return new RetentionRepo(this.db, this.beforeWrite); }
  get contentLoss() { return new ContentLossRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  get tvRetention() { return new TvRetentionRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  readTorrentRetirementConsumers(binding: RetirementBinding) { return readConsumerCount(this.db, binding); }
  readHomeRecent(input: HomeRecentInput) { return readHomeRecent(this.db, input); }
  readMigrationCoverage(source: Parameters<typeof readMigrationCoverage>[1], ids: readonly number[]) {
    return readMigrationCoverage(this.db, source, ids);
  }
  readStewardshipInventory(input: StewardshipInventoryInput) { return readStewardshipInventory(this.db, input); }
  readStewardshipTitles(input: StewardshipTitleInput) { return readStewardshipTitles(this.db, input); }
  setStewardshipBindingProof(clientId: string, hash: string, proof: { key: string; bindingDigest: string; contextJson: string }) {
    this.beforeWrite();
    this.db.query("UPDATE media_torrents SET stewardship_binding_json=? WHERE client_id=? AND native_id=?")
      .run(JSON.stringify(proof), clientId, hash);
  }
  constructor(
    private readonly db: Database,
    private readonly beforeWrite: () => void = () => {},
    private readonly journalState: { reader?: JobJournalReader; legacy?: boolean } = {}
  ) {
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.journalState.legacy ??= (this.db.query("PRAGMA table_info(jobs)").all() as Array<{ name: string }>).some(
      (column) => column.name === "status"
    );
    if (!this.journalState.legacy && !this.journalState.reader && this.db.filename !== ":memory:") {
      this.journalState.reader = jobJournalReader(this.executionDatabasePath());
    }
  }

  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }

  forExecution(beforeWrite: () => void): BooksRepo {
    const scoped = new BooksRepo(this.db, beforeWrite, this.journalState);
    return new Proxy(scoped, {
      get(target, property, receiver) {
        const value = Reflect.get(target, property, receiver);
        if (typeof value !== "function") return value;
        return (...args: unknown[]) => target.transaction(() => value.apply(target, args));
      }
    });
  }

  bindJobJournalReader(reader: JobJournalReader): void {
    this.journalState.reader = reader;
  }
  private refreshJobSchema(): void {
    if (!this.journalState.legacy) return;
    const columns = this.db.query("PRAGMA table_info(jobs)").all() as Array<{ name: string }>;
    if (!columns.some((column) => column.name === "status")) {
      this.journalState.legacy = false;
      this.journalState.reader ??= jobJournalReader(this.executionDatabasePath());
    }
  }
  legacyJobRows(): JobRow[] {
    this.refreshJobSchema();
    return this.journalState.legacy ? (this.db.query("SELECT * FROM jobs ORDER BY id").all() as JobRow[]) : [];
  }
  finishJobJournalMigration(): void {
    finalizeJobJournalMigration(this.db);
    this.journalState.legacy = false;
  }
  jobJournalNamespace(): string {
    this.db
      .query("INSERT OR IGNORE INTO app_state (key, value_json, updated_at) VALUES ('job-journal-namespace', ?, ?)")
      .run(JSON.stringify(randomUUID()), nowIso());
    return this.getJsonState<string>("job-journal-namespace")!;
  }
  listJobCommands(): JobCommand[] {
    return this.db.query("SELECT * FROM job_commands ORDER BY id").all() as JobCommand[];
  }
  acknowledgeJobCommand(id: number): void {
    this.db.query("DELETE FROM job_commands WHERE id = ?").run(id);
  }
  isJobCancellationRequested(jobId: number): boolean {
    return Boolean(
      this.db
        .query(
          `SELECT 1 FROM job_commands c JOIN jobs j ON j.id=c.job_id
      WHERE c.job_id = ? AND c.kind = 'cancel' AND c.generation=j.execution_generation LIMIT 1`
        )
        .get(jobId)
    );
  }
  private command(jobId: number, kind: JobCommand["kind"], payload: unknown = null): void {
    const generation = this.jobExecutionGeneration(jobId);
    if (generation === null) throw new Error(`Job ${jobId} not found`);
    this.db
      .query(
        "INSERT INTO job_commands(job_id, kind, generation, run_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?)"
      )
      .run(jobId, kind, generation, this.getJobExecution(jobId)?.run_id ?? null, JSON.stringify(payload), nowIso());
  }
  getJobExecution(jobId: number): { run_id: string; owner_token: string | null } | null {
    return this.db.query("SELECT run_id, owner_token FROM job_executions WHERE job_id = ?").get(jobId) as {
      run_id: string;
      owner_token: string | null;
    } | null;
  }
  jobWaits(jobIds: number[]) {
    const result = new Map<number, import("./worker/job-journal").JobWait[]>();
    if (!jobIds.length || !this.journalState.reader?.waits) return result;
    if (jobIds.length > 100 || jobIds.some(id => !Number.isSafeInteger(id) || id < 1)) throw new Error("Invalid job wait observation request");
    const rows = this.db.query(`SELECT job_id,run_id FROM job_executions WHERE job_id IN (${jobIds.map(() => "?").join(",")})`)
      .all(...jobIds) as { job_id: number; run_id: string }[];
    const observed = this.journalState.reader.waits(rows.map(row => row.run_id));
    for (const row of rows) if (observed.has(row.run_id)) result.set(row.job_id, observed.get(row.run_id)!);
    return result;
  }
  jobExecutionGeneration(jobId: number): number | null {
    const row = this.db.query("SELECT execution_generation FROM jobs WHERE id = ?").get(jobId) as {
      execution_generation: number;
    } | null;
    return row?.execution_generation ?? null;
  }
  attachJobExecution(jobId: number, runId: string, generation = 0): void {
    this.db
      .query(
        `INSERT OR IGNORE INTO job_executions (job_id, run_id)
      SELECT id, ? FROM jobs WHERE id = ? AND execution_generation = ?`
      )
      .run(runId, jobId, generation);
  }
  ownJobExecution(jobId: number, runId: string, token: string): boolean {
    return this.transaction(() => {
      const job = this.getJob(jobId);
      if (!job || this.isJobCancellationRequested(jobId) || !["queued", "running", "succeeded"].includes(job.status))
        return false;
      return Boolean(
        this.db
          .query("UPDATE job_executions SET owner_token = ? WHERE job_id = ? AND run_id = ?")
          .run(token, jobId, runId).changes
      );
    });
  }
  listExecutionJobs(): JobRow[] {
    return this.jobRows("ORDER BY j.id").filter((job) => job.status !== "succeeded");
  }
  listActivityJobs(): JobRow[] {
    this.refreshJobSchema();
    const reader = this.journalState.reader;
    const relevant = (job: JobRow) => job.status !== "succeeded" && job.status !== "cancelled";
    if (this.journalState.legacy || this.db.filename === ":memory:" || !reader?.activityJobIds)
      return this.listExecutionJobs().filter(relevant);
    const ids = reader.activityJobIds(this.db.filename);
    const jobs: JobRow[] = [];
    for (let offset = 0; offset < ids.length; offset += 500) {
      const batch = ids.slice(offset, offset + 500);
      jobs.push(...this.jobRows(`WHERE j.id IN (${batch.map(() => "?").join(",")}) ORDER BY j.id`, batch).filter(relevant));
    }
    return jobs;
  }
  activityReuseFailure(jobId: number) {
    const link = this.getJobExecution(jobId);
    return link ? this.journalState.reader?.activityReuseFailure?.(link.run_id) ?? null : null;
  }
  getJobStatuses(ids: number[]): Map<number, JobStatus> {
    if (!ids.length) return new Map();
    this.refreshJobSchema();
    const encoded = JSON.stringify(ids);
    if (this.journalState.legacy) return new Map(this.jobRows(
      "WHERE j.id IN (SELECT value FROM json_each(?))", [encoded]).map(job => [job.id, job.status]));
    const reader = this.journalState.reader;
    if (!reader) throw new Error("Job journal is not initialized");
    const rows = this.db.query<{ id: number; run_id: string | null }, [string]>(`SELECT j.id,e.run_id
      FROM json_each(?) ids JOIN jobs j ON j.id=ids.value LEFT JOIN job_executions e ON e.job_id=j.id`).all(encoded);
    const runs = rows.flatMap(row => row.run_id ? [row.run_id] : []);
    const statuses = reader.readStatuses?.(runs) ?? new Map([...reader.read(runs)].map(([run, job]) => [run, job.status]));
    return new Map(rows.map(row => {
      const status = row.run_id ? statuses.get(row.run_id) : "queued";
      if (!status) throw new Error(`Missing execution ${row.run_id} for job ${row.id}`);
      return [row.id, status];
    }));
  }
  assertJobExecutionLinks(): void {
    this.refreshJobSchema();
    if (this.journalState.legacy) { this.listExecutionJobs(); return; }
    const reader = this.journalState.reader;
    if (!reader) throw new Error("Job journal is not initialized");
    if (reader.assertLinks && this.db.filename !== ":memory:") { reader.assertLinks(this.db.filename); return; }
    const links = this.db.query(`SELECT e.job_id,e.run_id FROM job_executions e JOIN jobs j ON j.id=e.job_id`)
      .all() as { job_id: number; run_id: string }[];
    const ids = links.map(link => link.run_id);
    const existing = new Set(reader.read(ids).keys());
    for (const link of links)
      if (!existing.has(link.run_id)) throw new Error(`Missing execution ${link.run_id} for job ${link.job_id}`);
  }

  executionDatabasePath(): string {
    return this.db.filename === ":memory:" ? ":memory:" : path.join(path.dirname(this.db.filename), "execution.sqlite");
  }
  ensureSettings(): AppSettings {
    const existing = this.db.query("SELECT value_json FROM settings WHERE id = 1").get() as {
      value_json: string;
    } | null;
    if (existing) {
      return parseSettings(existing.value_json);
    }

    const defaults = defaultSettings();
    this.db.query("INSERT INTO settings (id, value_json) VALUES (1, ?)").run(stringifySettings(defaults));
    return defaults;
  }

  getSettings(): AppSettings {
    return this.ensureSettings();
  }

  readSettings(): AppSettings | null {
    const row = this.db.query<{ value_json: string }, []>("SELECT value_json FROM settings WHERE id = 1").get();
    return row ? parseSettings(row.value_json) : null;
  }

  /** Bounded, read-only recovery joins; never initializes settings or lifecycle intent. */
  readRecoveryInventory(input: RecoveryReadInput) {
    return readRecoveryInventory(this.db, input);
  }

  getJsonState<T>(key: string): T | null {
    const row = this.db.query("SELECT value_json FROM app_state WHERE key = ?").get(key) as {
      value_json: string;
    } | null;
    if (!row) return null;
    try {
      return JSON.parse(row.value_json) as T;
    } catch {
      return null;
    }
  }

  claimAcquisitionLatency(media: "movie" | "tv", acquisitionId: number): boolean {
    return this.db.query("INSERT OR IGNORE INTO acquisition_latency_receipts VALUES (?,?)").run(media, acquisitionId).changes === 1;
  }

  readAcquisitionEventTime(media: "movie" | "tv", key: string, stage: "available" | "publishing"): string | null {
    const table = media === "movie" ? "movie_events" : "tv_events";
    return this.db.query<{ created_at: string }, [string, string]>(
      `SELECT created_at FROM ${table} WHERE event_key=? AND stage=?`,
    ).get(key, stage)?.created_at ?? null;
  }

  setJsonState(key: string, value: unknown): void {
    this.db
      .query(
        `INSERT INTO app_state (key, value_json, updated_at)
         VALUES (?, ?, ?)
         ON CONFLICT(key) DO UPDATE SET
           value_json = excluded.value_json,
           updated_at = excluded.updated_at`
      )
      .run(key, JSON.stringify(value), nowIso());
  }

  updateSettings(next: AppSettings): AppSettings {
    return this.transaction(() => {
      assertNoPendingTorrentRetirements(this);
      const previous = this.getJsonState<{ clientIdentifier: string }>(PLEX_OWNER_DEVICE_STATE);
      if (previous) {
        const current = this.readSettings()?.auth.plex;
        if (current?.ownerToken !== next.auth.plex.ownerToken || previous.clientIdentifier !== next.auth.plex.ownerClientIdentifier) {
          this.db.query("DELETE FROM app_state WHERE key = ?").run(PLEX_OWNER_DEVICE_STATE);
        }
      }
      this.db
        .query(
          "INSERT INTO settings (id, value_json) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET value_json = excluded.value_json"
        )
        .run(stringifySettings(next));
      return next;
    });
  }

  hasLibraryStorageHistory(): boolean {
    const history = this.db.query<{ present: number }, []>(`
      SELECT EXISTS(SELECT 1 FROM books)
          OR EXISTS(SELECT 1 FROM movie_targets)
          OR EXISTS(SELECT 1 FROM tv_targets)
          OR EXISTS(SELECT 1 FROM managed_content_files)
          OR EXISTS(SELECT 1 FROM media_torrents) AS present
    `).get();
    return history?.present === 1;
  }

  upsertUser(input: UpsertUserInput): UserRow {
    const now = nowIso();
    return this.db
      .query(
        `INSERT INTO users (
           provider, provider_user_id, username, display_name, thumb_url, is_admin, created_at, updated_at
         )
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(provider, provider_user_id) DO UPDATE SET
           username = excluded.username,
           display_name = excluded.display_name,
           thumb_url = excluded.thumb_url,
           is_admin = excluded.is_admin,
           updated_at = excluded.updated_at
         RETURNING *`
      )
      .get(
        input.provider,
        input.providerUserId,
        input.username,
        input.displayName ?? null,
        input.thumbUrl ?? null,
        input.isAdmin ? 1 : 0,
        now,
        now
      ) as UserRow;
  }

  getUserById(userId: number): UserRow | null {
    assertPositiveInt(userId);
    return (this.db.query("SELECT * FROM users WHERE id = ?").get(userId) as UserRow | null) ?? null;
  }

  listUsers(provider?: AuthProvider): UserRow[] {
    if (provider) {
      return this.db
        .query("SELECT * FROM users WHERE provider = ? ORDER BY username COLLATE NOCASE ASC, id ASC")
        .all(provider) as UserRow[];
    }
    return this.db.query("SELECT * FROM users ORDER BY username COLLATE NOCASE ASC, id ASC").all() as UserRow[];
  }

  createDeviceLoginGrant(id: string, verifierHash: string, code: string, expiresAt: string, approvalHash: string | null = null): boolean {
    return this.transaction(() => {
      this.db.query("DELETE FROM device_login_grants WHERE expires_at<=?").run(nowIso());
      return this.db.query(`INSERT INTO device_login_grants(id,verifier_hash,confirmation_code,expires_at,approval_hash)
        SELECT ?,?,?,?,? WHERE (SELECT count(*) FROM device_login_grants)<256`)
        .run(id, verifierHash, code, expiresAt, approvalHash).changes === 1;
    });
  }

  deviceLoginNeedsApproval(id: string): boolean {
    return this.getPendingDeviceLogin(id) !== null;
  }

  getPendingDeviceLogin(id: string): { qrOnly: boolean } | null {
    const row = this.db.query<{ qr_only: number }, [string, string]>(`SELECT approval_hash IS NOT NULL AS qr_only FROM device_login_grants
      WHERE id=? AND expires_at>? AND user_id IS NULL AND attempts<5`).get(id, nowIso());
    return row && { qrOnly: Boolean(row.qr_only) };
  }

  deviceLoginAcceptsQr(id: string, approvalHash: string): boolean {
    return Boolean(this.db.query(`SELECT 1 FROM device_login_grants
      WHERE id=? AND approval_hash=? AND expires_at>? AND user_id IS NULL`).get(id, approvalHash, nowIso()));
  }

  deviceLoginHasPlexAccess(grantId: string, browserSessionId: number, machineId?: string): boolean {
    return Boolean(this.db.query(`SELECT 1 FROM device_login_plex_access
      WHERE grant_id=? AND browser_session_id=? AND (? IS NULL OR machine_id=?)`)
      .get(grantId, browserSessionId, machineId ?? null, machineId ?? null));
  }

  stageDeviceLoginPlexAccess(grantId: string, browserSessionId: number, machineId: string, token: string): void {
    this.db.query(`INSERT INTO device_login_plex_access(grant_id,browser_session_id,machine_id,access_token)
      SELECT id,?,?,? FROM device_login_grants WHERE id=? AND expires_at>? AND user_id IS NULL AND attempts<5
      ON CONFLICT(grant_id) DO UPDATE SET browser_session_id=excluded.browser_session_id,
        machine_id=excluded.machine_id,access_token=excluded.access_token`).run(browserSessionId, machineId, token, grantId, nowIso());
  }

  getViewerPlexTokenForSession(sessionId: number, machineId: string): string | null {
    return this.db.query<{ access_token: string }, [number, string]>(`SELECT access_token FROM session_plex_access
      WHERE session_id=? AND machine_id=?`).get(sessionId, machineId)?.access_token ?? null;
  }

  approveDeviceLogin(id: string, code: string, userId: number, browserSessionId: number): boolean {
    return this.transaction(() => {
      const row = this.db.query<{ user_id: number | null }, [string, number, string, string]>(
        `UPDATE device_login_grants SET attempts=attempts+1,
          user_id=CASE WHEN confirmation_code=? THEN ? ELSE NULL END
          WHERE id=? AND expires_at>? AND user_id IS NULL AND attempts<5 AND approval_hash IS NULL RETURNING user_id`);
      const approved = row.get(code, userId, id, nowIso())?.user_id === userId;
      if (approved) this.db.query("DELETE FROM device_login_plex_access WHERE grant_id=? AND browser_session_id<>?").run(id, browserSessionId);
      return approved;
    });
  }

  approveDeviceLoginQr(id: string, approvalHash: string, userId: number, browserSessionId: number, machineId: string | null): boolean {
    return this.transaction(() => {
      const approved = this.db.query(`UPDATE device_login_grants SET user_id=?
        WHERE id=? AND approval_hash=? AND expires_at>? AND user_id IS NULL
          AND (? IS NULL OR EXISTS(SELECT 1 FROM device_login_plex_access
            WHERE grant_id=? AND browser_session_id=? AND machine_id=?))`)
        .run(userId, id, approvalHash, nowIso(), machineId, id, browserSessionId, machineId).changes === 1;
      if (approved) this.db.query("DELETE FROM device_login_plex_access WHERE grant_id=? AND browser_session_id<>?").run(id, browserSessionId);
      return approved;
    });
  }

  exchangeDeviceLogin(id: string, verifierHash: string, tokenHash: string): "pending" | "unavailable" | "approved" {
    const lookup = () => this.db.query<{ user_id: number | null }, [string, string, string]>(
      `SELECT user_id FROM device_login_grants
       WHERE id=? AND verifier_hash=? AND expires_at>? AND (attempts<5 OR user_id IS NOT NULL)`).get(id, verifierHash, nowIso());
    const row = lookup();
    if (!row) return "unavailable";
    if (row.user_id === null) return "pending";
    return this.transaction(() => {
      const confirmed = lookup();
      if (confirmed?.user_id == null) return "unavailable";
      const session = this.createSession(confirmed.user_id, tokenHash, null, "app");
      this.db.query(`INSERT INTO session_plex_access(session_id,machine_id,access_token)
        SELECT ?,p.machine_id,p.access_token FROM device_login_plex_access p
        JOIN sessions s ON s.id=p.browser_session_id WHERE p.grant_id=? AND s.user_id=?`).run(session.id, id, confirmed.user_id);
      this.db.query("DELETE FROM device_login_grants WHERE id=?").run(id);
      return "approved";
    });
  }

  createSession(
    userId: number,
    tokenHash: string,
    expiresAt: string | null = null,
    kind: SessionKind = "browser"
  ): SessionWithUserRow {
    assertPositiveInt(userId);
    const now = nowIso();
    const row = this.db
      .query(
        `INSERT INTO sessions (user_id, kind, token_hash, expires_at, created_at, last_seen_at)
         VALUES (?, ?, ?, ?, ?, ?)
         RETURNING id`
      )
      .get(userId, kind, tokenHash, expiresAt, now, now) as { id: number } | null;
    if (!row) {
      throw new Error("Failed to create session");
    }
    const session = this.getSessionByTokenHash(tokenHash);
    if (!session) {
      throw new Error("Failed to load created session");
    }
    return session;
  }

  getSessionByTokenHash(tokenHash: string): SessionWithUserRow | null {
    return (
      (this.db
        .query(
          `SELECT
             s.id, s.user_id, s.kind, s.token_hash, s.expires_at, s.created_at, s.last_seen_at,
             u.provider, u.provider_user_id, u.username, u.display_name, u.thumb_url, u.is_admin
           FROM sessions s
           JOIN users u ON u.id = s.user_id
           WHERE s.token_hash = ?`
        )
        .get(tokenHash) as SessionWithUserRow | null) ?? null
    );
  }

  touchSession(sessionId: number): SessionWithUserRow | null {
    assertPositiveInt(sessionId);
    const now = nowIso();
    const row = this.db
      .query(
        `UPDATE sessions
         SET last_seen_at = ?
         WHERE id = ?
         RETURNING token_hash`
      )
      .get(now, sessionId) as { token_hash: string } | null;
    if (!row) return null;
    return this.getSessionByTokenHash(row.token_hash);
  }

  touchSessionWithoutWaiting(sessionId: number): SessionWithUserRow | null {
    const { timeout } = this.db.query("PRAGMA busy_timeout").get() as { timeout: number };
    // Optional HTTP activity must not stall the event loop behind the worker's writer lock.
    // This synchronous scope restores the connection's durable-write policy before returning.
    this.db.exec("PRAGMA busy_timeout=0");
    try { return this.touchSession(sessionId); }
    finally { this.db.exec(`PRAGMA busy_timeout=${timeout}`); }
  }

  deleteSession(sessionId: number): boolean {
    assertPositiveInt(sessionId);
    return this.db.query("DELETE FROM sessions WHERE id = ?").run(sessionId).changes > 0;
  }

  createPlexLoginAttempt(input: {
    pinId: number;
    clientIdentifier: string;
    publicJwkJson: string;
    privateKeyPkcs8: string;
  }): PlexLoginAttemptRow {
    const now = nowIso();
    return this.db
      .query(
        `INSERT INTO plex_login_attempts (pin_id, client_identifier, public_jwk_json, private_key_pkcs8, created_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(pin_id) DO UPDATE SET
           client_identifier = excluded.client_identifier,
           public_jwk_json = excluded.public_jwk_json,
           private_key_pkcs8 = excluded.private_key_pkcs8,
           created_at = excluded.created_at
         RETURNING *`
      )
      .get(input.pinId, input.clientIdentifier, input.publicJwkJson, input.privateKeyPkcs8, now) as PlexLoginAttemptRow;
  }

  getPlexLoginAttempt(pinId: number): PlexLoginAttemptRow | null {
    assertPositiveInt(pinId);
    return (
      (this.db.query("SELECT * FROM plex_login_attempts WHERE pin_id = ?").get(pinId) as PlexLoginAttemptRow | null) ??
      null
    );
  }

  deletePlexLoginAttempt(pinId: number): boolean {
    assertPositiveInt(pinId);
    return this.db.query("DELETE FROM plex_login_attempts WHERE pin_id = ?").run(pinId).changes > 0;
  }

  deleteExpiredPlexLoginAttempts(beforeIso: string): number {
    return this.db.query("DELETE FROM plex_login_attempts WHERE created_at < ?").run(beforeIso).changes;
  }

  createAppLoginAttempt(input: {
    id: string;
    redirectUri: string;
    state: string;
    expiresAt: string;
  }): AppLoginAttemptRow {
    const now = nowIso();
    return this.db
      .query(
        `INSERT INTO app_login_attempts (id, redirect_uri, state, expires_at, created_at)
         VALUES (?, ?, ?, ?, ?)
         RETURNING *`
      )
      .get(input.id, input.redirectUri, input.state, input.expiresAt, now) as AppLoginAttemptRow;
  }

  getAppLoginAttempt(attemptId: string): AppLoginAttemptRow | null {
    return (
      (this.db.query("SELECT * FROM app_login_attempts WHERE id = ?").get(attemptId) as AppLoginAttemptRow | null) ??
      null
    );
  }

  deleteAppLoginAttempt(attemptId: string): boolean {
    return this.db.query("DELETE FROM app_login_attempts WHERE id = ?").run(attemptId).changes > 0;
  }

  deleteExpiredAppLoginAttempts(beforeIso: string): number {
    return this.db.query("DELETE FROM app_login_attempts WHERE expires_at < ?").run(beforeIso).changes;
  }

  createAuthCode(input: { codeHash: string; userId: number; attemptId: string; expiresAt: string }): AuthCodeRow {
    const now = nowIso();
    return this.db
      .query(
        `INSERT INTO auth_codes (code_hash, user_id, attempt_id, expires_at, used_at, created_at)
         VALUES (?, ?, ?, ?, NULL, ?)
         RETURNING *`
      )
      .get(input.codeHash, input.userId, input.attemptId, input.expiresAt, now) as AuthCodeRow;
  }

  consumeAuthCode(codeHash: string): (AuthCodeRow & { user: UserRow }) | null {
    const now = nowIso();
    const row = this.db
      .query(
        `UPDATE auth_codes
         SET used_at = ?
         WHERE code_hash = ?
           AND used_at IS NULL
           AND expires_at > ?
         RETURNING code_hash, user_id, attempt_id, expires_at, used_at, created_at`
      )
      .get(now, codeHash, now) as AuthCodeRow | null;
    if (!row) return null;
    const user = this.getUserById(row.user_id);
    if (!user) return null;
    return {
      ...row,
      user
    };
  }

  deleteExpiredAuthCodes(beforeIso: string): number {
    return this.db.query("DELETE FROM auth_codes WHERE expires_at < ? OR used_at IS NOT NULL").run(beforeIso).changes;
  }

  getTorrentCache(key: string): TorrentCacheRow | null {
    return (this.db.query("SELECT * FROM torrent_cache WHERE key = ?").get(key) as TorrentCacheRow | null) ?? null;
  }

  torrentCacheNamespace(): object { return this.db; }

  putTorrentCache(input: {
    key: string;
    provider?: string | null;
    providerGuid?: string | null;
    url: string;
    infoHash?: string | null;
    torrentBytes: Uint8Array;
    observedFetch?: boolean;
  }): TorrentCacheRow {
    if (input.observedFetch && input.provider) {
      const provider = input.provider;
      return this.transaction(() => {
        this.trackerAnnounces.initialize(provider, input.torrentBytes);
        const row = this.putTorrentCache({ ...input, observedFetch: false });
        this.trackerAnnounces.recordFetch(provider, input.key, input.torrentBytes);
        const current = this.trackerAnnounces.currentMetainfo(provider, input.torrentBytes);
        if (current !== input.torrentBytes) {
          this.db.query("UPDATE torrent_cache SET torrent_bytes=? WHERE key=?").run(current, input.key);
          return { ...row, torrent_bytes: current };
        }
        return row;
      });
    }
    const now = nowIso();
    const cached = this.db
      .query(
        `INSERT INTO torrent_cache (key, provider, provider_guid, url, info_hash, torrent_bytes, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(key) DO UPDATE SET
           provider = excluded.provider,
           provider_guid = excluded.provider_guid,
           url = excluded.url,
           info_hash = excluded.info_hash,
           torrent_bytes = excluded.torrent_bytes,
           updated_at = excluded.updated_at
         RETURNING *`
      )
      .get(
        input.key,
        input.provider ?? null,
        input.providerGuid ?? null,
        input.url,
        input.infoHash ?? null,
        input.torrentBytes,
        now,
        now
      ) as TorrentCacheRow;
    this.transferMetrics.learnMetainfo(input.torrentBytes, input.provider ?? null, now, input.url);
    return cached;
  }

  createReleaseSearch(input: CreateReleaseSearchInput): ReleaseSearchRow {
    assertPositiveInt(input.bookId);
    const now = nowIso();
    return this.db
      .query(
        `INSERT INTO release_searches (id, user_id, book_id, media_type, query, results_json, expires_at, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         RETURNING *`
      )
      .get(
        input.id,
        input.userId ?? null,
        input.bookId,
        input.mediaType,
        input.query,
        input.resultsJson,
        input.expiresAt,
        now
      ) as ReleaseSearchRow;
  }

  getReleaseSearch(id: string): ReleaseSearchRow | null {
    return (this.db.query("SELECT * FROM release_searches WHERE id = ?").get(id) as ReleaseSearchRow | null) ?? null;
  }

  deleteExpiredReleaseSearches(beforeIso: string): number {
    return this.db.query("DELETE FROM release_searches WHERE expires_at <= ?").run(beforeIso).changes;
  }

  createBook(input: CreateBookInput): BookRow {
    const now = nowIso();
    const row = this.db
      .query(
        "INSERT INTO books (title, author, added_by_user_id, added_at, updated_at) VALUES (?, ?, ?, ?, ?) RETURNING *"
      )
      .get(input.title, input.author, input.addedByUserId ?? null, now, now) as BookRow;
    return row;
  }

  findBookByTitleAuthor(title: string, author: string): BookRow | null {
    return (
      (this.db
        .query("SELECT * FROM books WHERE title = ? AND author = ? ORDER BY id DESC LIMIT 1")
        .get(title, author) as BookRow | null) ?? null
    );
  }

  findBookByOpenLibraryKey(openLibraryKey: string): BookRow | null {
    const key = openLibraryKey.trim();
    if (!key) return null;
    const rows = this.db
      .query("SELECT * FROM books WHERE identifiers_json IS NOT NULL ORDER BY id DESC")
      .all() as BookRow[];
    return rows.find((row) => parseIdentifiers(row.identifiers_json).openlibrary === key) ?? null;
  }

  bookIdsByOpenLibraryKey(keys: readonly string[]): Map<string, number> {
    if (!keys.length) return new Map();
    const rows = this.db.query<{ key: string; id: number }, [string]>(`
      SELECT json_extract(CASE WHEN json_valid(identifiers_json) THEN identifiers_json END, '$.openlibrary') AS key,
        MAX(id) AS id
      FROM books WHERE key IN (SELECT value FROM json_each(?)) GROUP BY key
    `).all(JSON.stringify(keys));
    return new Map(rows.map(({ key, id }) => [key, id]));
  }

  updateBookMetadata(
    bookId: number,
    patch: Partial<{
      coverPath: string | null;
      durationMs: number | null;
      wordCount: number | null;
      publishedAt: string | null;
      description: string | null;
      descriptionHtml: string | null;
      language: string | null;
      identifiers: Record<string, string>;
      series: BookSeriesMembership[];
      openLibraryMetadataVersion: number;
      openLibraryHydratedAt: string;
    }>
  ): BookRow {
    this.beforeWrite();
    assertPositiveInt(bookId);
    const now = nowIso();
    const current = this.getBookRow(bookId);
    if (!current) {
      throw new Error(`Book ${bookId} not found`);
    }

    const row = this.db
      .query(
        `UPDATE books
         SET cover_path = ?,
             duration_ms = ?,
             word_count = ?,
             published_at = ?,
             description = ?,
             description_html = ?,
             language = ?,
             identifiers_json = ?,
             series_json = ?,
             openlibrary_metadata_version = ?,
             openlibrary_hydrated_at = ?,
             updated_at = ?
         WHERE id = ?
         RETURNING *`
      )
      .get(
        patch.coverPath ?? current.cover_path,
        patch.durationMs ?? current.duration_ms,
        patch.wordCount ?? current.word_count,
        patch.publishedAt ?? current.published_at,
        patch.description ?? current.description,
        patch.descriptionHtml ?? current.description_html,
        patch.language === undefined ? current.language : patch.language,
        patch.identifiers ? JSON.stringify(patch.identifiers) : current.identifiers_json,
        patch.series ? JSON.stringify(normalizeSeries(patch.series)) : current.series_json,
        patch.openLibraryMetadataVersion ?? current.openlibrary_metadata_version,
        patch.openLibraryHydratedAt ?? current.openlibrary_hydrated_at,
        now,
        bookId
      ) as BookRow;
    return row;
  }

  getBookRow(bookId: number): BookRow | null {
    assertPositiveInt(bookId);
    return (this.db.query("SELECT * FROM books WHERE id = ?").get(bookId) as BookRow | null) ?? null;
  }

  getBook(bookId: number): LibraryBook | null {
    const row = this.getBookRow(bookId);
    if (!row) return null;
    return this.toLibraryBook(row);
  }

  listBooks(limit: number, cursor?: number, q?: string): { items: LibraryBook[]; nextCursor?: number } {
    const safeLimit = Math.max(1, Math.min(200, Math.trunc(limit || 50)));
    const where: string[] = [];
    const args: Array<number | string> = [];

    if (typeof cursor === "number" && cursor > 0) {
      where.push("id < ?");
      args.push(cursor);
    }

    if (q && q.trim()) {
      where.push("(title LIKE ? OR author LIKE ?)");
      const like = `%${q.trim()}%`;
      args.push(like, like);
    }

    const clause = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";
    const rows = this.db
      .query(`SELECT * FROM books ${clause} ORDER BY id DESC LIMIT ?`)
      .all(...args, safeLimit) as BookRow[];
    const items = rows.map((row) => this.toLibraryBook(row));
    const nextCursor = rows.length === safeLimit ? rows[rows.length - 1]?.id : undefined;
    return { items, nextCursor };
  }

  hasBooks(): boolean {
    return Boolean(this.db.query("SELECT 1 FROM books LIMIT 1").get());
  }

  listAllBooks(): LibraryBook[] {
    const rows = this.db.query("SELECT * FROM books ORDER BY added_at DESC, id DESC").all() as BookRow[];
    return rows.map((row) => this.toLibraryBook(row));
  }

  listBooksWithStaleOpenLibraryMetadata(currentVersion: number): BookRow[] {
    return this.db
      .query("SELECT * FROM books WHERE openlibrary_metadata_version < ? ORDER BY id ASC")
      .all(currentVersion) as BookRow[];
  }

  listBooksBySeries(target: { seriesKey?: string | null; seriesName?: string | null }): LibraryBook[] {
    const rows = this.db
      .query("SELECT * FROM books WHERE series_json IS NOT NULL ORDER BY title ASC, id ASC")
      .all() as BookRow[];
    return rows
      .map((row) => this.toLibraryBook(row))
      .filter((book) => seriesMatches(book.series, target))
      .sort((a, b) => {
        const positionDelta = seriesPositionSortKey(a, target) - seriesPositionSortKey(b, target);
        if (positionDelta !== 0) return positionDelta;
        return a.title.localeCompare(b.title) || a.id - b.id;
      });
  }

  listBooksByAuthor(authorName: string): LibraryBook[] {
    const rows = this.db
      .query("SELECT * FROM books WHERE author = ? COLLATE NOCASE ORDER BY title ASC, id ASC")
      .all(authorName.trim()) as BookRow[];
    return rows.map((row) => this.toLibraryBook(row));
  }

  listInProgressBooks(bookIds?: number[]): LibraryBook[] {
    const candidates =
      Array.isArray(bookIds) && bookIds.length > 0
        ? Array.from(new Set(bookIds))
            .map((bookId) => this.getBook(bookId))
            .filter((book): book is LibraryBook => Boolean(book))
        : this.listAllBooks();
    return candidates.filter((book) => {
      if (book.status === "imported") return false;
      if (book.status !== "error") return true;
      return this.hasActiveBookWork(book.id);
    });
  }

  hasActiveBookWork(bookId: number): boolean {
    return this.jobRows("WHERE j.book_id = ?", [bookId]).some(
      (job) =>
        ["queued", "running"].includes(job.status) && ["acquire", "download", "import", "reconcile"].includes(job.type)
    );
  }

  /**
   * Returns filesystem artifacts owned exclusively by a single book so callers
   * can safely delete files after DB cascade delete.
   */
  getBookDeleteArtifacts(bookId: number): {
    assetPaths: string[];
    transcriptPaths: string[];
    coverPath: string | null;
  } {
    assertPositiveInt(bookId);
    const assetPaths = this.db
      .query(
        `SELECT DISTINCT af.path AS path
         FROM asset_files af
         INNER JOIN assets a ON a.id = af.asset_id
         WHERE a.book_id = ?
           AND NOT EXISTS (
             SELECT 1
             FROM asset_files af2
             INNER JOIN assets a2 ON a2.id = af2.asset_id
             WHERE af2.path = af.path
               AND a2.book_id <> ?
           )`
      )
      .all(bookId, bookId) as Array<{ path: string }>;
    const transcriptPaths = this.db
      .query(
        `SELECT DISTINCT mt.transcript_path AS path
         FROM manifestation_transcripts mt
         INNER JOIN manifestations m ON m.id = mt.manifestation_id
         WHERE m.book_id = ?
           AND mt.transcript_path IS NOT NULL
           AND mt.transcript_path <> ''`
      )
      .all(bookId) as Array<{ path: string }>;

    const book = this.getBookRow(bookId);
    let coverPath: string | null = null;
    if (book?.cover_path) {
      const shared = this.db
        .query("SELECT id FROM books WHERE id <> ? AND cover_path = ? LIMIT 1")
        .get(bookId, book.cover_path) as { id: number } | null;
      if (!shared) {
        coverPath = book.cover_path;
      }
    }

    return {
      assetPaths: assetPaths.map((row) => row.path),
      transcriptPaths: transcriptPaths.map((row) => row.path),
      coverPath
    };
  }

  deleteBook(bookId: number): boolean {
    assertPositiveInt(bookId);
    const result = this.db.query("DELETE FROM books WHERE id = ?").run(bookId);
    return Number(result.changes) > 0;
  }

  /**
   * Returns all on-disk artifacts referenced by the current DB so callers can
   * perform a full local-dev wipe including imported files/covers.
   */
  getWipeArtifacts(): { assetPaths: string[]; transcriptPaths: string[]; coverPaths: string[] } {
    const assetPaths = this.db
      .query("SELECT DISTINCT path FROM asset_files WHERE path IS NOT NULL AND path <> ''")
      .all() as Array<{ path: string }>;
    const transcriptPaths = this.db
      .query(
        "SELECT DISTINCT transcript_path FROM manifestation_transcripts WHERE transcript_path IS NOT NULL AND transcript_path <> ''"
      )
      .all() as Array<{ transcript_path: string }>;
    const coverPaths = this.db
      .query("SELECT DISTINCT cover_path FROM books WHERE cover_path IS NOT NULL AND cover_path <> ''")
      .all() as Array<{ cover_path: string }>;
    return {
      assetPaths: assetPaths.map((row) => row.path),
      transcriptPaths: transcriptPaths.map((row) => row.transcript_path),
      coverPaths: coverPaths.map((row) => row.cover_path)
    };
  }

  /**
   * Clears all mutable Kindling data while preserving settings and schema
   * migration state for local-dev reset workflows.
   */
  wipeDatabase(): {
    deleted: {
      books: number;
      releases: number;
      assets: number;
      assetFiles: number;
      jobs: number;
      torrentCache: number;
      chapterAnalysis: number;
      assetTranscripts: number;
      users: number;
      sessions: number;
      plexLoginAttempts: number;
      releaseSearches: number;
      appLoginAttempts: number;
      authCodes: number;
      appState: number;
    };
    settingsPreserved: boolean;
  } {
    return this.db.transaction(() => {
      const countRow = (
        table:
          | "books"
          | "releases"
          | "assets"
          | "asset_files"
          | "jobs"
          | "torrent_cache"
          | "chapter_analysis"
          | "manifestation_transcripts"
          | "users"
          | "sessions"
          | "plex_login_attempts"
          | "release_searches"
          | "app_login_attempts"
          | "auth_codes"
          | "app_state"
      ) => (this.db.query(`SELECT COUNT(*) AS count FROM ${table}`).get() as { count: number } | null)?.count ?? 0;
      const deleted = {
        books: countRow("books"),
        releases: countRow("releases"),
        assets: countRow("assets"),
        assetFiles: countRow("asset_files"),
        jobs: countRow("jobs"),
        torrentCache: countRow("torrent_cache"),
        chapterAnalysis: countRow("chapter_analysis"),
        assetTranscripts: countRow("manifestation_transcripts"),
        users: countRow("users"),
        sessions: countRow("sessions"),
        plexLoginAttempts: countRow("plex_login_attempts"),
        releaseSearches: countRow("release_searches"),
        appLoginAttempts: countRow("app_login_attempts"),
        authCodes: countRow("auth_codes"),
        appState: countRow("app_state")
      };

      this.db.query("DELETE FROM auth_codes").run();
      this.db.query("DELETE FROM app_login_attempts").run();
      this.db.query("DELETE FROM plex_login_attempts").run();
      this.db.query("DELETE FROM release_searches").run();
      this.db.query("DELETE FROM sessions").run();
      this.db.query("DELETE FROM users").run();
      this.db.query("DELETE FROM app_state").run();
      this.db.query("DELETE FROM manifestation_transcripts").run();
      this.db.query("DELETE FROM chapter_analysis").run();
      this.db.query("DELETE FROM torrent_cache").run();
      this.db.query("DELETE FROM jobs").run();
      this.db.query("DELETE FROM asset_files").run();
      this.db.query("DELETE FROM assets").run();
      this.db.query("DELETE FROM releases").run();
      this.db.query("DELETE FROM books").run();
      this.db
        .query(
          "DELETE FROM sqlite_sequence WHERE name IN ('books', 'releases', 'assets', 'asset_files', 'chapter_analysis', 'users', 'sessions')"
        )
        .run();

      const settingsPreserved =
        ((this.db.query("SELECT id FROM settings WHERE id = 1").get() as { id: number } | null)?.id ?? null) === 1;
      return { deleted, settingsPreserved };
    })();
  }

  createRelease(input: CreateReleaseInput): ReleaseRow {
    this.beforeWrite();
    const now = nowIso();
    const hash = normalizeHash(input.infoHash);
    const row = this.db
      .query(
        `INSERT INTO releases (book_id, provider, provider_guid, title, media_type, info_hash, size_bytes, url, snatched_at, status, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         RETURNING *`
      )
      .get(
        input.bookId,
        input.provider,
        input.providerGuid ?? null,
        input.title,
        input.mediaType,
        hash,
        input.sizeBytes ?? null,
        input.url,
        now,
        input.status ?? "snatched",
        now
      ) as ReleaseRow;
    return row;
  }

  findReleaseByInfoHash(infoHash: string): ReleaseRow | null {
    const hash = normalizeHash(infoHash);
    return (this.db.query("SELECT * FROM releases WHERE info_hash = ?").get(hash) as ReleaseRow | null) ?? null;
  }

  findReleaseByProviderGuid(provider: string, providerGuid: string): ReleaseRow | null {
    return (
      (this.db
        .query("SELECT * FROM releases WHERE provider = ? AND provider_guid = ? ORDER BY id DESC LIMIT 1")
        .get(provider, providerGuid) as ReleaseRow | null) ?? null
    );
  }

  getRelease(releaseId: number): ReleaseRow | null {
    assertPositiveInt(releaseId);
    return (this.db.query("SELECT * FROM releases WHERE id = ?").get(releaseId) as ReleaseRow | null) ?? null;
  }

  listReleasesByBook(bookId: number): ReleaseRow[] {
    assertPositiveInt(bookId);
    return this.db.query("SELECT * FROM releases WHERE book_id = ? ORDER BY id DESC").all(bookId) as ReleaseRow[];
  }

  setReleaseStatus(releaseId: number, status: ReleaseStatus, error?: string | null): ReleaseRow {
    this.beforeWrite();
    assertPositiveInt(releaseId);
    const now = nowIso();
    const row = this.db
      .query("UPDATE releases SET status = ?, error = ?, updated_at = ? WHERE id = ? RETURNING *")
      .get(status, error ?? null, now, releaseId) as ReleaseRow;
    return row;
  }

  findReleaseById(releaseId: number): ReleaseRow | null {
    return this.getRelease(releaseId);
  }

  findReleasesDownloadedWithoutAssets(): ReleaseRow[] {
    return this.db
      .query(
        `SELECT r.*
         FROM releases r
         LEFT JOIN assets a ON a.source_release_id = r.id
         WHERE r.status = 'downloaded' AND a.id IS NULL
         ORDER BY r.id ASC`
      )
      .all() as ReleaseRow[];
  }

  addAsset(input: AddAssetInput): AssetRow {
    this.beforeWrite();
    assertPositiveInt(input.bookId);
    if (input.files.length === 0) {
      throw new Error("Asset requires at least one file");
    }
    const now = nowIso();
    return this.db.transaction(() => {
      if (input.importKey) {
        const existing = this.findAssetByImportKey(input.importKey);
        if (existing) {
          if (
            existing.book_id !== input.bookId ||
            existing.source_release_id !== (input.sourceReleaseId ?? null) ||
            existing.manifestation_id !== input.manifestationId
          )
            throw new Error("Import identity reused for another container");
          return existing;
        }
      }
      const rawManifestationId = input.manifestationId;
      if (rawManifestationId == null) {
        throw new Error("Asset requires an explicit manifestation");
      }
      const manifestationId = rawManifestationId;
      assertPositiveInt(manifestationId);
      const manifestation = this.getManifestation(manifestationId);
      if (!manifestation || manifestation.book_id !== input.bookId) {
        throw new Error(`Asset requires a manifestation for book ${input.bookId}`);
      }
      const sequence = input.sequenceInManifestation ?? 0;

      const asset = this.db
        .query(
          `INSERT INTO assets (book_id, kind, mime, total_size, duration_ms, source_release_id, manifestation_id, sequence_in_manifestation, import_note, created_at, updated_at, import_key)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           RETURNING *`
        )
        .get(
          input.bookId,
          input.kind,
          input.mime,
          input.totalSize,
          input.durationMs ?? null,
          input.sourceReleaseId ?? null,
          manifestationId,
          sequence,
          input.importNote?.trim() || null,
          now,
          now,
          input.importKey ?? null
        ) as AssetRow;

      const insertFile = this.db.query(
        `INSERT INTO asset_files (asset_id, path, source_path, identity_path, size, start, end, duration_ms, title, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
      );
      for (const file of input.files) {
        insertFile.run(
          asset.id,
          file.path,
          file.sourcePath ?? null,
          file.identityPath ?? null,
          file.size,
          file.start,
          file.end,
          file.durationMs,
          file.title ?? null,
          now
        );
      }

      this.db
        .query("UPDATE books SET updated_at = ?, duration_ms = COALESCE(?, duration_ms) WHERE id = ?")
        .run(now, input.durationMs ?? null, input.bookId);

      // Refresh aggregate manifestation stats. For a brand-new manifestation
      // this is a no-op since the seed values already match. For an existing
      // one (when a caller attaches a new container to it later), this picks
      // up the new container's contribution.
      this.recomputeManifestationAggregates(manifestationId);

      return asset;
    })();
  }

  addManifestation(input: AddManifestationInput): ManifestationRow {
    this.beforeWrite();
    assertPositiveInt(input.bookId);
    const now = nowIso();
    const language = input.language?.trim().toLowerCase() || null;
    return this.db
      .query(
        `INSERT INTO manifestations (book_id, kind, label, edition_note, selection_note, language, duration_ms, total_size, preferred_score, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         RETURNING *`
      )
      .get(
        input.bookId,
        input.kind,
        input.label ?? null,
        input.editionNote ?? null,
        input.selectionNote?.trim() || null,
        language,
        input.durationMs ?? null,
        input.totalSize ?? 0,
        input.preferredScore ?? 0,
        now,
        now
      ) as ManifestationRow;
  }

  findAssetByImportKey(key: string): AssetRow | null {
    return this.db.query("SELECT * FROM assets WHERE import_key = ?").get(key) as AssetRow | null;
  }

  getManifestation(manifestationId: number): ManifestationRow | null {
    assertPositiveInt(manifestationId);
    return (
      (this.db.query("SELECT * FROM manifestations WHERE id = ?").get(manifestationId) as ManifestationRow | null) ??
      null
    );
  }

  setManifestationPreference(manifestationId: number, score: number): void {
    this.beforeWrite();
    assertPositiveInt(manifestationId);
    if (!Number.isSafeInteger(score)) throw new Error("Invalid manifestation preference");
    if (!this.getManifestation(manifestationId)) throw new Error("Manifestation not found");
    this.db.query("UPDATE manifestations SET preferred_score = ?, updated_at = ? WHERE id = ?")
      .run(score, nowIso(), manifestationId);
  }

  ensureManifestation(key: string, input: AddManifestationInput): ManifestationRow {
    return this.transaction(() => {
      const existing = this.db
        .query("SELECT * FROM manifestations WHERE acquisition_key = ?")
        .get(key) as ManifestationRow | null;
      if (existing) {
        if (existing.book_id !== input.bookId || existing.kind !== input.kind)
          throw new Error("Acquisition identity reused for another manifestation");
        return existing;
      }
      const manifestation = this.addManifestation(input);
      this.db.query("UPDATE manifestations SET acquisition_key = ? WHERE id = ?").run(key, manifestation.id);
      return manifestation;
    });
  }

  listManifestationsByBook(bookId: number): ManifestationRow[] {
    assertPositiveInt(bookId);
    return this.db
      .query("SELECT * FROM manifestations WHERE book_id = ? ORDER BY preferred_score DESC, created_at DESC, id DESC")
      .all(bookId) as ManifestationRow[];
  }

  listAssetsByManifestation(manifestationId: number): AssetRow[] {
    assertPositiveInt(manifestationId);
    return this.db
      .query("SELECT * FROM assets WHERE manifestation_id = ? ORDER BY sequence_in_manifestation ASC, id ASC")
      .all(manifestationId) as AssetRow[];
  }

  getManifestationWithContainers(
    manifestationId: number
  ): { manifestation: ManifestationRow; containers: Array<{ asset: AssetRow; files: AssetFileRow[] }> } | null {
    const manifestation = this.getManifestation(manifestationId);
    if (!manifestation) return null;
    const assets = this.listAssetsByManifestation(manifestationId);
    const containers = assets.map((asset) => ({ asset, files: this.getAssetFiles(asset.id) }));
    return { manifestation, containers };
  }

  // Sums duration / size across the manifestation's containers and writes
  // them back. Called whenever a container is added/removed/changed.
  private recomputeManifestationAggregates(manifestationId: number): void {
    const row = this.db
      .query(
        `SELECT
           COALESCE(SUM(duration_ms), 0) AS duration_ms,
           COALESCE(SUM(total_size), 0) AS total_size,
           COUNT(*) AS container_count
         FROM assets WHERE manifestation_id = ?`
      )
      .get(manifestationId) as { duration_ms: number; total_size: number; container_count: number };
    const durationMs = row.container_count > 0 && row.duration_ms > 0 ? row.duration_ms : null;
    this.db
      .query("UPDATE manifestations SET duration_ms = ?, total_size = ?, updated_at = ? WHERE id = ?")
      .run(durationMs, row.total_size, nowIso(), manifestationId);
  }

  pruneEmptyManifestationIfUnreferenced(manifestationId: number): boolean {
    this.beforeWrite();
    assertPositiveInt(manifestationId);
    const row = this.db
      .query("SELECT COUNT(*) AS container_count FROM assets WHERE manifestation_id = ?")
      .get(manifestationId) as { container_count: number };
    const activeJobs = this.jobRows(
      "WHERE json_valid(j.payload_json) AND CAST(json_extract(j.payload_json, '$.manifestationId') AS INTEGER) = ?",
      [manifestationId]
    );
    if (row.container_count > 0) {
      this.recomputeManifestationAggregates(manifestationId);
      return false;
    }
    if (activeJobs.some((job) => job.status === "queued" || job.status === "running")) {
      this.recomputeManifestationAggregates(manifestationId);
      return false;
    }
    return Number(this.db.query("DELETE FROM manifestations WHERE id = ?").run(manifestationId).changes) > 0;
  }

  getAsset(assetId: number): AssetRow | null {
    assertPositiveInt(assetId);
    return (this.db.query("SELECT * FROM assets WHERE id = ?").get(assetId) as AssetRow | null) ?? null;
  }

  deleteAsset(assetId: number): boolean {
    assertPositiveInt(assetId);
    return this.db.transaction(() => {
      const asset = this.getAsset(assetId);
      if (!asset) return false;
      const result = this.db.query("DELETE FROM assets WHERE id = ?").run(assetId);
      if (asset.manifestation_id !== null) {
        this.pruneEmptyManifestationIfUnreferenced(asset.manifestation_id);
      }
      return Number(result.changes) > 0;
    })();
  }

  getAssetWithFiles(assetId: number): { asset: AssetRow; files: AssetFileRow[] } | null {
    const asset = this.getAsset(assetId);
    if (!asset) return null;
    const files = this.getAssetFiles(assetId);
    return { asset, files };
  }

  listAssetsByBook(bookId: number): AssetRow[] {
    assertPositiveInt(bookId);
    return this.db
      .query(`SELECT a.*, m.preferred_score AS manifestation_preferred_score FROM assets a
        LEFT JOIN manifestations m ON m.id = a.manifestation_id
        WHERE a.book_id = ? ORDER BY a.created_at DESC, a.id DESC`)
      .all(bookId) as AssetRow[];
  }

  getAssetFiles(assetId: number): AssetFileRow[] {
    assertPositiveInt(assetId);
    return this.db
      .query("SELECT * FROM asset_files WHERE asset_id = ? ORDER BY start ASC, id ASC")
      .all(assetId) as AssetFileRow[];
  }

  relocateAssetFile(fileId: number, expectedPath: string, canonicalPath: string): void {
    this.beforeWrite();
    assertPositiveInt(fileId);
    const result = this.db.query(
      "UPDATE asset_files SET identity_path = COALESCE(identity_path, path), path = ? WHERE id = ? AND path = ?"
    ).run(canonicalPath, fileId, expectedPath);
    if (!result.changes) {
      const current = this.db.query("SELECT path FROM asset_files WHERE id = ?").get(fileId) as { path: string } | null;
      if (current?.path !== canonicalPath) throw new Error("Book file changed during canonical adoption");
    }
  }

  hasAssetFilePath(filePath: string): boolean {
    const row = this.db.query("SELECT id FROM asset_files WHERE path = ? LIMIT 1").get(filePath) as {
      id: number;
    } | null;
    return Boolean(row);
  }

  createJob(input: CreateJobInput): JobRow {
    this.refreshJobSchema();
    return this.transaction(() => {
      const now = nowIso();
      const legacy = this.journalState.legacy;
      if (!legacy && input.status && input.status !== "queued")
        throw new Error("New jobs must be enqueued, not assigned an execution status");
      const row = legacy
        ? (this.db
            .query(
              `INSERT INTO jobs(type,status,book_id,release_id,payload_json,max_attempts,next_run_at,created_at,updated_at,dedupe_key)
            VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(dedupe_key) DO UPDATE SET dedupe_key=excluded.dedupe_key RETURNING *`
            )
            .get(
              input.type,
              input.status ?? "queued",
              input.bookId ?? null,
              input.releaseId ?? null,
              input.payload === undefined ? null : JSON.stringify(input.payload),
              input.maxAttempts ?? 5,
              input.nextRunAt ?? null,
              now,
              now,
              input.idempotencyKey ?? null
            ) as JobRow)
        : (this.db
            .query(
              `INSERT INTO jobs(type,book_id,release_id,payload_json,max_attempts,created_at,dedupe_key)
            VALUES(?,?,?,?,?,?,?) ON CONFLICT(dedupe_key) DO UPDATE SET dedupe_key=excluded.dedupe_key RETURNING *`
            )
            .get(
              input.type,
              input.bookId ?? null,
              input.releaseId ?? null,
              input.payload === undefined ? null : JSON.stringify(input.payload),
              input.maxAttempts ?? 5,
              now,
              input.idempotencyKey ?? null
            ) as JobRow);
      if (
        row.type !== input.type ||
        row.book_id !== (input.bookId ?? null) ||
        row.release_id !== (input.releaseId ?? null)
      )
        throw new Error("Job identity reused for another operation");
      if (
        !legacy &&
        !this.getJobExecution(row.id) &&
        !this.db.query("SELECT 1 FROM job_commands WHERE job_id = ? AND kind = 'enqueue' LIMIT 1").get(row.id)
      )
        this.command(row.id, "enqueue", { notBefore: input.nextRunAt ?? null });
      return this.getJob(row.id)!;
    });
  }

  findQueuedOrRunningJobByAsset(type: JobType, assetId: number): JobRow | null {
    const rows = this.listJobsByType(type).filter((job) => job.status === "queued" || job.status === "running");
    for (const row of rows) {
      try {
        const payload = row.payload_json ? (JSON.parse(row.payload_json) as Record<string, unknown>) : {};
        if (Number(payload.assetId) === assetId) return row;
      } catch {
        // ignore malformed payloads
      }
    }
    return null;
  }

  findQueuedOrRunningJobByManifestation(type: JobType, manifestationId: number): JobRow | null {
    const rows = this.listJobsByType(type).filter((job) => job.status === "queued" || job.status === "running");
    for (const row of rows) {
      try {
        const payload = row.payload_json ? (JSON.parse(row.payload_json) as Record<string, unknown>) : {};
        if (Number(payload.manifestationId) === manifestationId) return row;
      } catch {
        // ignore malformed payloads
      }
    }
    return null;
  }

  private jobRows(suffix = "", params: Array<string | number | null> = []): JobRow[] {
    this.refreshJobSchema();
    const rows = this.db
      .query(`SELECT j.*, e.run_id FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id ${suffix}`)
      .all(...params) as Array<JobRow & { run_id: string | null }>;
    if (this.journalState.legacy) return rows.map(({ run_id, ...row }) => row);
    const reader = this.journalState.reader;
    if (!reader) throw new Error("Job journal is not initialized");
    const lifecycle = reader.read(rows.flatMap((row) => (row.run_id ? [row.run_id] : [])));
    return rows.map(({ run_id, ...row }) => {
      if (run_id && !lifecycle.has(run_id)) throw new Error(`Missing execution ${run_id} for job ${row.id}`);
      return {
        ...row,
        ...(run_id
          ? lifecycle.get(run_id)!
          : { status: "queued" as const, error: null, attempt_count: 0, next_run_at: null, updated_at: row.created_at })
      };
    });
  }
  getJob(jobId: number): JobRow | null {
    assertPositiveInt(jobId);
    return this.jobRows("WHERE j.id = ?", [jobId])[0] ?? null;
  }
  getJobs(ids: number[]): Map<number, JobRow> {
    if (!ids.length) return new Map();
    return new Map(this.jobRows("WHERE j.id IN (SELECT value FROM json_each(?))", [JSON.stringify(ids)])
      .map(job => [job.id, job]));
  }
  /** Fresh execution fence, without reading payloads, step attempts or history. */
  getJobStatus(jobId: number): JobStatus | null {
    assertPositiveInt(jobId);
    this.refreshJobSchema();
    if (this.journalState.legacy) return this.getJob(jobId)?.status ?? null;
    const row = this.db.query(`SELECT e.run_id FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id WHERE j.id=?`)
      .get(jobId) as { run_id: string | null } | null;
    if (!row) return null;
    const reader = this.journalState.reader;
    if (!reader) throw new Error("Job journal is not initialized");
    if (!row.run_id) return "queued";
    const status = reader.readStatus ? reader.readStatus(row.run_id) : reader.read([row.run_id]).get(row.run_id)?.status;
    if (!status) throw new Error(`Missing execution ${row.run_id} for job ${jobId}`);
    return status;
  }
  listJobsByType(type: JobType): JobRow[] {
    return this.jobRows("WHERE j.type = ? ORDER BY j.id DESC", [type]);
  }
  readBookActivity(bookId: number): { jobs: JobRow[]; activeAcquisition: boolean } {
    const jobs = this.jobRows("WHERE j.book_id=? AND j.type IN ('acquire','download','import') ORDER BY j.id DESC LIMIT 12", [bookId]);
    const ids = this.db.query<{ id: number }, [number]>("SELECT id FROM jobs WHERE book_id=? AND type='acquire'").all(bookId).map(row => row.id);
    return { jobs, activeAcquisition: [...this.getJobStatuses(ids).values()].some(status => status === "queued" || status === "running") };
  }
  listReleaseDownloadJobs(releaseId: number): JobRow[] {
    return this.jobRows("WHERE j.release_id=? AND j.type='download' ORDER BY j.id DESC", [releaseId]);
  }
  latestJobByType(type: JobType): JobRow | null {
    return this.jobRows("WHERE j.type = ? ORDER BY j.id DESC LIMIT 1", [type])[0] ?? null;
  }
  latestJobByDedupePrefix(type: JobType, prefix: string): JobRow | null {
    return this.jobRows("WHERE j.type = ? AND substr(j.dedupe_key,1,?) = ? AND j.book_id IS NULL AND j.release_id IS NULL AND (j.payload_json IS NULL OR j.payload_json='{}') ORDER BY j.id DESC LIMIT 1",
      [type, prefix.length, prefix])[0] ?? null;
  }
  jobDedupeKey(jobId: number): string | null {
    return (this.db.query("SELECT dedupe_key FROM jobs WHERE id=?").get(jobId) as { dedupe_key: string | null } | null)?.dedupe_key ?? null;
  }
  listRecentJobs(limit = 25): JobRow[] {
    return this.jobRows("ORDER BY j.id DESC LIMIT ?", [Math.max(1, Math.trunc(limit))]);
  }

  markJobCancelled(jobId: number, reason?: string | null): JobRow {
    return this.transaction(() => {
      const job = this.getJob(jobId);
      if (!job) throw new Error(`Job ${jobId} not found`);
      if (["succeeded", "failed", "cancelled"].includes(job.status)) return job;
      if (!this.isJobCancellationRequested(jobId)) this.command(jobId, "cancel", { reason: reason ?? null });
      this.db.query("UPDATE job_executions SET owner_token = NULL WHERE job_id = ?").run(jobId);
      return this.getJob(jobId)!;
    });
  }
  retryJob(jobId: number): JobRow {
    return this.transaction(() => {
      const job = this.getJob(jobId);
      if (!job) throw new Error(`Job ${jobId} not found`);
      if (!["failed", "cancelled"].includes(job.status) && !this.isJobCancellationRequested(jobId)) return job;
      if (
        !this.isJobCancellationRequested(jobId) &&
        this.db
          .query(
            `SELECT 1 FROM job_commands c JOIN jobs j ON j.id=c.job_id
             WHERE c.job_id = ? AND c.generation=j.execution_generation
               AND (c.kind='retry' OR (c.kind='enqueue' AND NOT EXISTS (
                 SELECT 1 FROM job_executions e WHERE e.job_id=c.job_id
               ))) LIMIT 1`
          )
          .get(jobId)
      )
        return job;
      this.db.query("UPDATE job_executions SET owner_token = NULL WHERE job_id = ?").run(jobId);
      if (job.status === "cancelled" || this.isJobCancellationRequested(jobId)) {
        this.db.query("DELETE FROM job_executions WHERE job_id = ?").run(jobId);
        this.db.query("UPDATE jobs SET execution_generation=execution_generation+1 WHERE id = ?").run(jobId);
        this.command(jobId, "enqueue");
      } else this.command(jobId, "retry");
      return this.getJob(jobId)!;
    });
  }

  private downloadViews(jobs: JobRow[]): DownloadView[] {
    return jobs.map((job) => {
      const release = job.release_id ? this.getRelease(job.release_id) : null;
      return {
        job_id: job.id,
        job_type: job.type,
        job_status: job.status,
        job_error: job.error,
        release_id: release?.id ?? null,
        release_status: release?.status ?? null,
        release_error: release?.error ?? null,
        media_type: release?.media_type ?? null,
        info_hash: release?.info_hash ?? null,
        book_id: release?.book_id ?? null
      };
    });
  }
  listDownloads(): DownloadView[] {
    return this.downloadViews(this.listJobsByType("download"));
  }
  getDownload(jobId: number): DownloadView | null {
    const job = this.getJob(jobId);
    return job?.type === "download" ? this.downloadViews([job])[0]! : null;
  }
  getHealthSummary(): { jobs: Record<string, number>; releases: Record<string, number>; queueSize: number } {
    const jobs: Record<string, number> = {};
    for (const job of this.jobRows()) jobs[job.status] = (jobs[job.status] ?? 0) + 1;
    const releases = Object.fromEntries(
      (
        this.db.query("SELECT status,COUNT(*) AS c FROM releases GROUP BY status").all() as Array<{
          status: string;
          c: number;
        }>
      ).map((row) => [row.status, row.c])
    );
    return { jobs, releases, queueSize: jobs.queued ?? 0 };
  }

  listAdminContentOps(): Array<{
    book_id: number;
    title: string;
    author: string;
    manifestation_id: number;
    kind: string;
    transcript_status: string | null;
    transcript_error: string | null;
    chapter_status: string | null;
    has_chapters: number;
    resolved_boundary_count: number | null;
    total_boundary_count: number | null;
    chapter_error: string | null;
    updated_at: string | null;
  }> {
    return this.db
      .query(
        `SELECT
           b.id AS book_id,
           b.title,
           b.author,
           m.id AS manifestation_id,
           m.kind,
           mt.status AS transcript_status,
           mt.error AS transcript_error,
           ca.status AS chapter_status,
           CASE WHEN ca.chapters_json IS NOT NULL THEN 1 ELSE 0 END AS has_chapters,
           ca.resolved_boundary_count,
           ca.total_boundary_count,
           ca.error AS chapter_error,
           COALESCE(ca.updated_at, mt.updated_at, m.updated_at) AS updated_at
         FROM manifestations m
         JOIN books b ON b.id = m.book_id
         LEFT JOIN manifestation_transcripts mt ON mt.manifestation_id = m.id
         LEFT JOIN chapter_analysis ca ON ca.manifestation_id = m.id
         WHERE m.kind = 'audio'
            OR mt.manifestation_id IS NOT NULL
            OR ca.manifestation_id IS NOT NULL
         ORDER BY updated_at DESC, b.id DESC, m.id DESC
         LIMIT 200`
      )
      .all() as Array<{
      book_id: number;
      title: string;
      author: string;
      manifestation_id: number;
      kind: string;
      transcript_status: string | null;
      transcript_error: string | null;
      chapter_status: string | null;
      has_chapters: number;
      resolved_boundary_count: number | null;
      total_boundary_count: number | null;
      chapter_error: string | null;
      updated_at: string | null;
    }>;
  }

  adminDbTableNames(): string[] {
    const rows = this.db
      .query(
        `SELECT name
         FROM sqlite_master
         WHERE type = 'table'
           AND name NOT LIKE 'sqlite_%'
         ORDER BY name`
      )
      .all() as Array<{ name: string }>;
    return rows.map((row) => row.name);
  }

  adminDbTablePage(
    table: string,
    limit: number,
    offset: number
  ): {
    columns: string[];
    rows: Array<Record<string, unknown>>;
    total: number;
  } {
    if (!this.adminDbTableNames().includes(table)) {
      throw new Error(`Unknown table: ${table}`);
    }
    const safeLimit = Math.min(Math.max(Math.trunc(limit), 1), 100);
    const safeOffset = Math.max(Math.trunc(offset), 0);
    const quoted = `"${table.replace(/"/g, '""')}"`;
    const columns = (this.db.query(`PRAGMA table_info(${quoted})`).all() as Array<{ name: string }>).map(
      (row) => row.name
    );
    const total =
      (this.db.query(`SELECT COUNT(*) AS count FROM ${quoted}`).get() as { count: number } | null)?.count ?? 0;
    const rows = this.db.query(`SELECT * FROM ${quoted} LIMIT ? OFFSET ?`).all(safeLimit, safeOffset) as Array<
      Record<string, unknown>
    >;
    return { columns, rows, total };
  }

  getChapterAnalysis(manifestationId: number): ChapterAnalysisRow | null {
    assertPositiveInt(manifestationId);
    return (
      (this.db
        .query("SELECT * FROM chapter_analysis WHERE manifestation_id = ?")
        .get(manifestationId) as ChapterAnalysisRow | null) ?? null
    );
  }

  /** Book IDs where the manifestation transcript succeeded but no chapters_json exists yet, and an epub sibling is present. */
  listBookIdsNeedingCuration(): number[] {
    const rows = this.db
      .query<{ book_id: number }, []>(
        `SELECT DISTINCT m.book_id
         FROM manifestations m
         LEFT JOIN chapter_analysis ca ON ca.manifestation_id = m.id
         WHERE ca.status = 'succeeded'
           AND ca.chapters_json IS NULL
           AND EXISTS (
             SELECT 1 FROM manifestations em
             JOIN assets epub ON epub.manifestation_id = em.id
             WHERE em.book_id = m.book_id
               AND em.kind = 'ebook'
               AND epub.mime = 'application/epub+zip'
           )`
      )
      .all();
    return rows.map((r) => r.book_id);
  }

  getManifestationTranscript(manifestationId: number): ManifestationTranscriptRow | null {
    assertPositiveInt(manifestationId);
    return (
      (this.db
        .query("SELECT * FROM manifestation_transcripts WHERE manifestation_id = ?")
        .get(manifestationId) as ManifestationTranscriptRow | null) ?? null
    );
  }

  upsertManifestationTranscript(input: UpsertManifestationTranscriptInput): ManifestationTranscriptRow {
    assertPositiveInt(input.manifestationId);
    const now = nowIso();
    return this.db
      .query(
        `INSERT INTO manifestation_transcripts (
           manifestation_id, status, source, algorithm_version, fingerprint,
           transcript_path, error, updated_at
         )
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(manifestation_id) DO UPDATE SET
           status = excluded.status,
           source = excluded.source,
           algorithm_version = excluded.algorithm_version,
           fingerprint = excluded.fingerprint,
           transcript_path = excluded.transcript_path,
           error = excluded.error,
           updated_at = excluded.updated_at
         RETURNING *`
      )
      .get(
        input.manifestationId,
        input.status,
        input.source,
        input.algorithmVersion,
        input.fingerprint,
        input.transcriptPath ?? null,
        input.error ?? null,
        now
      ) as ManifestationTranscriptRow;
  }

  upsertChapterAnalysis(input: UpsertChapterAnalysisInput): ChapterAnalysisRow {
    assertPositiveInt(input.manifestationId);
    const now = nowIso();
    return this.db
      .query(
        `INSERT INTO chapter_analysis (
           manifestation_id, status, source, algorithm_version, fingerprint,
           chapters_json, debug_json, resolved_boundary_count, total_boundary_count, error, updated_at
         )
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(manifestation_id) DO UPDATE SET
           status = excluded.status,
           source = excluded.source,
           algorithm_version = excluded.algorithm_version,
           fingerprint = excluded.fingerprint,
           chapters_json = excluded.chapters_json,
           debug_json = excluded.debug_json,
           resolved_boundary_count = excluded.resolved_boundary_count,
           total_boundary_count = excluded.total_boundary_count,
           error = excluded.error,
           updated_at = excluded.updated_at
         RETURNING *`
      )
      .get(
        input.manifestationId,
        input.status,
        input.source,
        input.algorithmVersion,
        input.fingerprint,
        input.chaptersJson ?? null,
        input.debugJson ?? null,
        input.resolvedBoundaryCount ?? 0,
        input.totalBoundaryCount ?? 0,
        input.error ?? null,
        now
      ) as ChapterAnalysisRow;
  }

  private toLibraryBook(row: BookRow): LibraryBook {
    const releases = this.listReleasesByBook(row.id);
    const manifestations = this.listManifestationsByBook(row.id);
    const addedByUser = row.added_by_user_id ? this.getUserById(row.added_by_user_id) : null;

    const audioStatuses = releases.filter((release) => release.media_type === "audio").map((release) => release.status);
    const ebookStatuses = releases.filter((release) => release.media_type === "ebook").map((release) => release.status);

    const assets = this.listAssetsByBook(row.id);
    const hasAudioAsset =
      selectPreferredAudioManifestation(
        manifestations.map((manifestation) => ({
          manifestation,
          containers: assets.filter((asset) => asset.manifestation_id === manifestation.id)
        }))
      ) !== null;
    const hasEbookAsset = selectPreferredDownloadableEbookAsset(assets) !== null;

    const audioStatus = deriveMediaStatus({
      mediaType: "audio",
      releases: audioStatuses,
      hasAsset: hasAudioAsset
    });
    const ebookStatus = deriveMediaStatus({
      mediaType: "ebook",
      releases: ebookStatuses,
      hasAsset: hasEbookAsset
    });

    return {
      id: row.id,
      title: row.title,
      author: row.author,
      coverUrl: row.cover_path ? `/covers/${row.id}.jpg` : null,
      durationMs: row.duration_ms,
      wordCount: row.word_count,
      addedByUserId: row.added_by_user_id,
      addedByUser: addedByUser
        ? {
            id: addedByUser.id,
            username: addedByUser.username,
            displayName: addedByUser.display_name,
            thumbUrl: addedByUser.thumb_url
          }
        : null,
      addedAt: row.added_at,
      updatedAt: row.updated_at,
      publishedAt: row.published_at,
      description: row.description,
      descriptionHtml: row.description_html,
      language: row.language,
      identifiers: parseIdentifiers(row.identifiers_json),
      series: parseSeries(row.series_json),
      audioStatus,
      ebookStatus,
      status: deriveBookStatus(audioStatus as MediaStatus, ebookStatus as MediaStatus),
      fullPseudoProgress: pseudoProgressForBook(audioStatus as MediaStatus, ebookStatus as MediaStatus)
    };
  }
}
