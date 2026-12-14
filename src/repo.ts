import { BookCatalog } from "./library/book-catalog";
import { BookAssets } from "./library/book-assets";
import { IdentityStore } from "./db/identity-store";
import { assertPositiveInt } from "./db/positive-id";
import { BookReleases } from "./library/book-releases";
import { RegistrationCache } from "./db/registration-cache";
import { ChapterStore } from "./library/chapter-store";
import { jobPolicy } from "./job-types";
import { operationJobs } from "./db/operation-jobs";
import { OperationStore } from "./db/operations";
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
import { formatJobs, managedRoots } from "./media/formats";
import { TransferMetricsRepo } from "./media/transfer-metrics";
import { TrackerAnnounceState } from "./media/tracker-announce-state";
import { ReleaseHealthRepo } from "./media/release-health";
import { TorrentRecordsRepo } from "./media/torrent-records";
import type { TorrentRef, DownloadLocation } from "./media/torrent-client";
import type { CrossSeedScope } from "./media/cross-seed-state";
import { BookTorrentsRepo } from "./media/book-torrents";
import { TvRepo } from "./tv/repo";
import { RetentionRepo } from "./media/retention-repo";
import { TestRequests } from "./media/test-requests";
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
import { JobLinks } from "./db/job-links";
import { jobJournalReader, type JobJournalReader } from "./worker/job-journal";
import { defaultSettings, parseSettings } from "./settings";
import type { AppSettings, DownloadView, JobRow, JobStatus, JobType } from "./app-types";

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

function stringifySettings(value: AppSettings): string {
  return JSON.stringify(value, null, 2);
}

export const PLEX_OWNER_DEVICE_STATE = "plex-owner-device";

export class BooksRepo {
  readonly identity: IdentityStore;
  readonly catalog: BookCatalog;
  readonly assets: BookAssets;
  get notifications() { return new NotificationsRepo(this.db, this.beforeWrite); }
  get registrationCache() { return new RegistrationCache(this.db, this.beforeWrite, this.trackerAnnounces, this.transferMetrics); }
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
      const { rootId } = formatJobs[scope.media];
      if (rootId !== location.rootId) throw new Error("Reuse location belongs to another media root");
      const owner = this.crossSeed.registrationOwner(ref);
      if (owner && owner !== operationId && this.reuseTorrent(ref)) throw new Error("Reuse registration belongs to another operation");
      const record = new TorrentRecordsRepo(this.db, this.beforeWrite).reserve(ref, location, offerKey,
        { ownership_tag: managedRoots[rootId].label });
      this.setJsonState(crossSeedRegistrationKey(ref), { operationId });
      return record;
    });
  }
  get movieSeerr() { return new MovieSeerrRepo(this.db, this.beforeWrite); }
  get screenIssues() { return new ScreenIssuesRepo(this.db, this.beforeWrite); }
  get releaseInbox() { return new ReleaseInboxRepo(this.db, this.beforeWrite); }
  get bookReleases() { return new BookReleases(this.db, this.beforeWrite); }
  get bookTorrents() { return new BookTorrentsRepo(this.db, this.beforeWrite); }
  get chapters() { return new ChapterStore(this.db, this.beforeWrite); }
  get operations() { return new OperationStore(this.db, this.beforeWrite); }
  get movieShadow() {
    return new MovieShadowRepo(this.db, this.beforeWrite, (id) => this.getJob(id));
  }
  get movies() {
    return new MovieRepo(this.db, this.beforeWrite, (id) => this.getJob(id));
  }
  get tv() { return new TvRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  get tvShadow() { return new TvShadowRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  get retention() { return new RetentionRepo(this.db, this.beforeWrite); }
  get testRequests() {
    return new TestRequests(this.db, id => this.jobRows("WHERE j.book_id=?", [id])
      .some(job => job.status === "queued" || job.status === "running"));
  }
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
    private readonly journalState: { reader?: JobJournalReader; legacy?: boolean; control?: ReturnType<typeof operationJobs>["control"] } = {},
    private readonly scoped = false
  ) {
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.identity = this.scope(new IdentityStore(db));
    this.assets = this.scope(new BookAssets(db, beforeWrite, id => this.jobRows(
      "WHERE json_valid(j.payload_json) AND CAST(json_extract(j.payload_json, '$.manifestationId') AS INTEGER) = ?", [id]
    ).some(job => job.status === "queued" || job.status === "running")));
    this.catalog = this.scope(new BookCatalog(db, beforeWrite, this.bookReleases, this.assets, this.identity,
      id => this.jobRows("WHERE j.book_id = ?", [id]).some(job =>
        ["queued", "running"].includes(job.status) && ["acquire", "download", "import", "reconcile"].includes(job.type))));
    this.journalState.legacy ??= (this.db.query("PRAGMA table_info(jobs)").all() as Array<{ name: string }>).some(
      (column) => column.name === "status"
    );
    if (!this.journalState.reader && this.db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='operation_cutover'").get()) {
      const rows = this.db.query("SELECT version FROM operation_cutover").all();
      if (rows.length !== 1 || (rows[0] as { version: number }).version !== 1)
        throw new Error("Invalid operation cutover");
      this.useOperationJobs();
    } else if (!this.journalState.legacy && !this.journalState.reader && this.db.filename !== ":memory:") {
      this.journalState.reader = jobJournalReader(this.executionDatabasePath());
    }
  }

  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }

  forExecution(beforeWrite: () => void): BooksRepo {
    const repo = new BooksRepo(this.db, beforeWrite, this.journalState, true);
    return repo.scope(repo);
  }

  private scope<T extends object>(scoped: T, enabled = this.scoped): T {
    if (!enabled) return scoped;
    const transaction = (fn: () => unknown) => this.transaction(fn);
    return new Proxy(scoped, {
      get(target, property, receiver) {
        const value = Reflect.get(target, property, receiver);
        if (typeof value !== "function") return value;
        return (...args: unknown[]) => transaction(() => value.apply(target, args));
      }
    });
  }

  private get links() { return new JobLinks(this.db, this.beforeWrite, () => this.usesOperationJobs()); }
  usesOperationJobs() { return !!this.journalState.control; }
  useOperationJobs() {
    if (this.journalState.legacy) throw new Error("Job schema not finalized");
    const binding = this.transaction(() => operationJobs(this.db, this.operations));
    Object.assign(this.journalState, binding);
  }
  bindJobJournalReader(reader: JobJournalReader): void {
    if (this.journalState.control) throw new Error("Cannot replace operation lifecycle");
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
    this.links.assertJournal();
    finalizeJobJournalMigration(this.db);
    this.journalState.legacy = false;
  }
  jobJournalNamespace(): string {
    this.links.assertJournal();
    this.db
      .query("INSERT OR IGNORE INTO app_state (key, value_json, updated_at) VALUES ('job-journal-namespace', ?, ?)")
      .run(JSON.stringify(randomUUID()), nowIso());
    return this.getJsonState<string>("job-journal-namespace")!;
  }
  listJobCommands() { return this.links.commands(); }
  acknowledgeJobCommand(id: number) { this.links.acknowledge(id); }
  hasJobCommand(jobId: number) { return this.links.has(jobId); }
  isJobCancellationRequested(jobId: number) { return this.links.cancelling(jobId); }
  getJobExecution(jobId: number) { return this.links.link(jobId); }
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
  jobExecutionGeneration(jobId: number) { return this.links.generation(jobId); }
  attachJobExecution(jobId: number, runId: string, generation = 0): void {
    this.links.attach(jobId, runId, generation);
  }
  ownJobExecution(jobId: number, runId: string, token: string): boolean {
    return this.links.own(jobId, runId, token, () => {
      const job = this.getJob(jobId);
      return !!job && ["queued", "running", "succeeded"].includes(job.status);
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

  legacyEvidencePath() {
    return this.usesOperationJobs() || this.db.filename === ":memory:" ? null : this.executionDatabasePath();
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
      this.db.query("DELETE FROM app_state").run();
      this.db.query("DELETE FROM manifestation_transcripts").run();
      this.db.query("DELETE FROM chapter_analysis").run();
      this.db.query("DELETE FROM torrent_cache").run();
      this.db.query("DELETE FROM operations").run();
      this.db.query("DELETE FROM jobs").run();
      this.db.query("DELETE FROM asset_files").run();
      this.db.query("DELETE FROM assets").run();
      this.db.query("DELETE FROM releases").run();
      this.db.query("DELETE FROM books").run();
      this.db.query("DELETE FROM users").run();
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
              input.maxAttempts ?? jobPolicy[input.type]?.attempts ?? 5,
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
              input.maxAttempts ?? jobPolicy[input.type]?.attempts ?? 5,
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
        !this.links.has(row.id, "enqueue")
      )
      {
        if (this.journalState.control) {
          this.journalState.control(row.id, "enqueue", input.nextRunAt);
        } else this.links.enqueue(row.id, input.nextRunAt ?? null);
      }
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
      if (this.journalState.control) {
        this.journalState.control(jobId, "cancel");
        return this.getJob(jobId)!;
      }
      this.links.cancel(jobId, reason ?? null);
      return this.getJob(jobId)!;
    });
  }
  retryJob(jobId: number): JobRow {
    return this.transaction(() => {
      const job = this.getJob(jobId);
      if (!job) throw new Error(`Job ${jobId} not found`);
      if (!["failed", "cancelled"].includes(job.status) && !this.isJobCancellationRequested(jobId)) return job;
      if (this.journalState.control) {
        this.journalState.control(jobId, "retry");
        return this.getJob(jobId)!;
      }
      this.links.retry(jobId, job.status === "cancelled");
      return this.getJob(jobId)!;
    });
  }

  private downloadViews(jobs: JobRow[]): DownloadView[] {
    return jobs.map((job) => {
      const release = job.release_id ? this.bookReleases.get(job.release_id) : null;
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

}
