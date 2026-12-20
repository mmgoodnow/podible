import { RankingStore } from "@podible/lifecycle/rankings";
import { RecoveryStore } from "@podible/lifecycle/recoveries";
import { SelectionStore } from "@podible/lifecycle/selections";
import { LibraryIntake } from "./media/library-intake";
import { retentionInventory } from "./db/retention-inventory";
import { BookCatalog } from "./library/book-catalog";
import { BookAssets } from "./library/book-assets";
import { IdentityStore } from "./db/identity-store";
import { BookReleases } from "./library/book-releases";
import { RegistrationCache } from "./db/registration-cache";
import { registrationPolicy } from "./media/registration-policy";
import { reserveReuseTorrent } from "./media/reuse-registration";
import { claimAcquisitionLatency, readAcquisitionEventTime } from "./db/acquisition-latency";
import { healthSummary } from "./db/health-summary";
import { getDownload, hasBookWork, listDownloads, retryDownload } from "./library/download-queries";
import { ChapterStore } from "./library/chapter-store";
import { OperationStore } from "./db/operations";
import { Database } from "bun:sqlite";
import { readHomeRecent, type HomeRecentInput } from "./media/home-recent";
import { readMigrationCoverage } from "./media/library-migration";
import { MovieRepo } from "./movies/repo";
import { ScreenIssuesRepo } from "./issues/repo";
import { MovieShadowRepo } from "./movies/shadow-repo";
import { MovieSeerrRepo } from "./movies/seerr-repo";
import { ReleaseInboxRepo } from "./media/release-inbox";
import { CrossSeedRepo } from "./media/cross-seed-state";
import { TransferMetricsRepo } from "./media/transfer-metrics";
import { TrackerAnnounceState } from "./media/tracker-announce-state";
import { ReleaseHealthRepo } from "./media/release-health";
import { setStewardshipBindingProof, type StewardshipProof } from "./db/lifecycle/transfers";
import { TorrentRecordsRepo } from "./db/torrent-records";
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
import { readConsumerCount } from "./media/torrent-retirement-query";
import type { RetirementBinding } from "./media/torrent-retirement-types";
import { TvShadowRepo } from "./tv/shadow-repo";
import { ActivityReads } from "./activity-reads";
import { NotificationsRepo } from "./notifications/repo";
import { JobStore } from "./db/job-store";
import { ItemJobs } from "./db/lifecycle/item-jobs";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import type { AppSettings } from "@podible/application/settings-schema";
import type { DownloadView } from "./app-types";

import { SettingsStore } from "./db/settings-store";
export { PLEX_OWNER_DEVICE_STATE } from "./db/settings-store";

export class BooksRepo extends JobStore {
  get intake() { return new LibraryIntake(this.db,this.beforeWrite); }
  get registrations() { return new RegistrationJournal(this.db,this.beforeWrite); }
  get itemJobs() { return new ItemJobs(this.db,this,this.beforeWrite,this.retention); }
  readonly rankings: RankingStore;
  readonly recoveryCommands: RecoveryStore;
  readonly selections: SelectionStore;
  readonly identity: IdentityStore;
  readonly catalog: BookCatalog;
  readonly assets: BookAssets;
  get notifications() { return new NotificationsRepo(this.db, this.beforeWrite); }
  get registrationCache() {
    return new RegistrationCache(this.db, this.beforeWrite, registrationPolicy(this));
  }
  get trackerAnnounces() { return new TrackerAnnounceState(this.db, this.beforeWrite); }
  get activityReads() { return new ActivityReads(this.db); }
  get transferMetrics() {
    return new TransferMetricsRepo(this.db, this.beforeWrite, id => this.getJob(id), () => this.readSettings()?.prowlarr.url ?? null);
  }
  get crossSeed() { return new CrossSeedRepo(this.db, this.beforeWrite); }
  get releaseHealth() { return new ReleaseHealthRepo(this.db, this.beforeWrite); }
  get transfers() { return new TorrentRecordsRepo(this.db, this.beforeWrite); }
  reuseTorrent(ref: TorrentRef) { return this.transfers.get(ref.clientId, ref.nativeId); }
  reserveReuseTorrent(ref: TorrentRef, location: DownloadLocation, offerKey: string, scope: CrossSeedScope | {transfer:import("@podible/application/item-command").Transfer}, operationId: string) {
    return reserveReuseTorrent(this.db, this, ref, location, offerKey, scope, operationId);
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
    return new MovieRepo(this.db, this.beforeWrite);
  }
  get tv() { return new TvRepo(this.db, this.beforeWrite); }
  get tvShadow() { return new TvShadowRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  retentionInventory(id: number, root: string) { return retentionInventory(this.db, id, root); }
  get retention() { return new RetentionRepo(this.db, this.beforeWrite); }
  get testRequests() {
    return new TestRequests(this.db, id => hasBookWork(this.db, this, id));
  }
  get contentLoss() { return new ContentLossRepo(this.db, this.beforeWrite, (id) => this.getJob(id)); }
  get tvRetention() { return new TvRetentionRepo(this.db, this.beforeWrite); }
  readTorrentRetirementConsumers(binding: RetirementBinding, history?: import("@podible/lifecycle/retirement").WithdrawalHistory) {
    return readConsumerCount(this.db, binding, history);
  }
  readHomeRecent(input: HomeRecentInput) { return readHomeRecent(this.db, input); }
  readMigrationCoverage(source: Parameters<typeof readMigrationCoverage>[1], ids: readonly number[]) {
    return readMigrationCoverage(this.db, source, ids);
  }
  readStewardshipInventory(input: StewardshipInventoryInput) { return readStewardshipInventory(this.db, input); }
  readStewardshipTitles(input: StewardshipTitleInput) { return readStewardshipTitles(this.db, input); }
  setStewardshipBindingProof(clientId: string, hash: string, proof: StewardshipProof) {
    this.beforeWrite();
    setStewardshipBindingProof(this.db, clientId, hash, proof);
  }
  constructor(db: Database, beforeWrite: () => void = () => {},
    lifecycle?: ConstructorParameters<typeof JobStore>[2], private readonly scoped = false) {
    db.exec("PRAGMA foreign_keys = ON;");
    super(db, beforeWrite, lifecycle);
    this.rankings = this.scope(new RankingStore(db));
    this.recoveryCommands = this.scope(new RecoveryStore(db));
    this.selections = this.scope(new SelectionStore(db));
    this.identity = this.scope(new IdentityStore(db));
    this.assets = this.scope(new BookAssets(db, beforeWrite, id => this.hasEditionWork(id)));
    this.catalog = this.scope(new BookCatalog(db, beforeWrite, this.bookReleases, this.assets, this.identity,
      id => hasBookWork(this.db, this, id, true),
      id => this.retireBookJobs(id),
      this,this.retention));
  }

  forExecution(beforeWrite: () => void): BooksRepo {
    const repo = new BooksRepo(this.db, beforeWrite, this.lifecycle, true);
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

  get settings() { return new SettingsStore(this.db, this.beforeWrite); }
  getSettings() { return this.settings.ensureSettings(); }
  ensureSettings() { return this.settings.ensureSettings(); }
  readSettings() { return this.settings.readSettings(); }
  updateSettings(value: AppSettings) { return this.settings.updateSettings(value); }
  hasLibraryStorageHistory() { return this.settings.hasLibraryStorageHistory(); }

  /** Bounded, read-only recovery joins; never initializes settings or lifecycle intent. */
  readRecoveryInventory(input: RecoveryReadInput) {
    return readRecoveryInventory(this.db, input);
  }

  getJsonState<T>(key: string) { return this.settings.getJsonState<T>(key); }
  setJsonState(key: string, value: unknown) { this.settings.setJsonState(key, value); }

  claimAcquisitionLatency(media: "movie" | "tv", acquisitionId: number): boolean {
    return claimAcquisitionLatency(this.db, media, acquisitionId);
  }

  readAcquisitionEventTime(media: "movie" | "tv", key: string, stage: "available" | "publishing") {
    return readAcquisitionEventTime(this.db, media, key, stage);
  }

  listDownloads(jobId?: number, contributionId?: number): DownloadView[] {
    return listDownloads(this.db, this, jobId, contributionId);
  }
  getDownload(jobId?: number, contributionId?: number) {
    return getDownload(this, jobId, contributionId);
  }
  retryDownload(jobId?: number, contributionId?: number) {
    return retryDownload(this, jobId, contributionId);
  }
  getHealthSummary() { return healthSummary(this.db, this.jobRows()); }
}
