import { managedFile, bookUsesPath } from "./file-inventory";
import type { Database } from "bun:sqlite";
import type { JobRow } from "../app-types";
import { createHash } from "node:crypto";
import { parseSettings } from "../settings";
import { RetentionRepo } from "./retention-repo";
import { readTvRetentionInventory, tvRetentionDemandHash } from "./tv-retention-query";
import { tvRetentionPlanSchema, tvSeasonKey, type TvRetentionPlan, type TvRetentionEviction } from "./tv-retention-types";

export const tvEvictionKey = (plan: TvRetentionPlan) => plan.seasonOnly ? tvSeasonKey(plan.scope)
  : { namespace: "tv-target", id: String(plan.scope.targetId) };

export const TV_RETENTION_SCHEMA_SQL = `
CREATE TABLE tv_retention_evictions (
  id TEXT PRIMARY KEY NOT NULL,
  target_id INTEGER NOT NULL REFERENCES tv_targets(id),
  command_hash TEXT NOT NULL,
  plan_json TEXT NOT NULL,
  job_id INTEGER NOT NULL UNIQUE REFERENCES jobs(id),
  created_at TEXT NOT NULL,
  finished_at TEXT,
  result_json TEXT
);`;

/** Parent-owned BooksRepo bridge supplies the connection, write ownership, and journal lifecycle reader. */
export class TvRetentionRepo {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void,
    private readonly getJob: (id: number) => Pick<JobRow, "status"> | null) {}

  available(): boolean { return !!this.db.query("SELECT 1 FROM sqlite_master WHERE type='table' AND name='tv_retention_evictions'").get(); }
  inventory(scope: TvRetentionPlan["scope"]) { return readTvRetentionInventory(this.db, scope); }
  unfinishedOn(device: string) {
    return !!this.db.query(`SELECT 1 FROM tv_retention_evictions
      WHERE finished_at IS NULL AND json_extract(plan_json, '$.device')=? LIMIT 1`).get(device);
  }
  pressureCandidates(afterTargetId: number, afterSeason: number) {
    const rows = this.db.query(`SELECT DISTINCT t.id AS targetId,n.season AS seasonNumber FROM tv_targets t
      JOIN tv_active_episodes a ON a.target_id=t.id JOIN tv_episode_numbering n
        ON n.entry_id=t.entry_id AND n.episode_id=a.episode_id AND n.scheme='tvdb:aired'
      WHERE (t.id,n.season)>(?,?) AND n.season IS NOT NULL
      ORDER BY t.id,n.season LIMIT 4`).all(afterTargetId, afterSeason) as { targetId: number; seasonNumber: number }[];
    return { scopes: rows.slice(0, 3).map(row => ({ ...row, scheme: "tvdb:aired" })), hasMore: rows.length > 3 };
  }
  selected(targetId: number, episodes: TvRetentionPlan["episodes"]) {
    return this.db.query(`SELECT episode_id AS episodeId,version_id AS versionId FROM tv_active_episodes WHERE target_id=?
      AND episode_id IN (SELECT value FROM json_each(?)) ORDER BY episode_id LIMIT 51`)
      .all(targetId, JSON.stringify(episodes.map(e => e.id))) as TvRetentionPlan["selected"];
  }

  // Only explicit requests may resume a retired season. Catalog refresh and
  // Seerr reconciliation reuse the original request without calling this.
  restoreDemand(targetId: number, episodeIds: readonly number[]) {
    return this.db.transaction(() => {
      this.beforeWrite();
      const rows = this.db.query<{ id: string }, [number, string]>(`SELECT DISTINCT eviction_id AS id FROM tv_episode_absences
        WHERE target_id=? AND episode_id IN (SELECT value FROM json_each(?))`).all(targetId, JSON.stringify(episodeIds));
      const retention = new RetentionRepo(this.db, this.beforeWrite);
      for (const { id } of rows) {
        const plan = this.eviction(id)?.plan;
        if (!plan?.seasonOnly || plan.scope.targetId !== targetId) throw new Error("Unknown TV season eviction");
        const key = tvSeasonKey(plan.scope), intent = retention.get(key);
        if (intent?.desiredPresence !== "evicted") throw new Error("Inconsistent TV season intent");
        retention.request(key, { expectedRevision: intent.revision, reason: "Explicitly requested this season again" });
        this.db.query("DELETE FROM tv_episode_absences WHERE eviction_id=?").run(id);
      }
    }).immediate();
  }
  eviction(id: string): TvRetentionEviction | null {
    const row = this.db.query("SELECT * FROM tv_retention_evictions WHERE id=?").get(id) as { plan_json: string; job_id: number; finished_at: string | null; result_json: string | null } | null;
    return row ? { plan: tvRetentionPlanSchema.parse(JSON.parse(row.plan_json)), jobId: row.job_id, finishedAt: row.finished_at,
      result: row.result_json === null ? null : JSON.parse(row.result_json) } : null;
  }

  private ownsAbsences(plan: TvRetentionPlan) {
    const absent = this.db.query<{ episode_id: number }, [string, number]>(
      "SELECT episode_id FROM tv_episode_absences WHERE eviction_id=? AND target_id=?").all(plan.id, plan.scope.targetId);
    return absent.length === plan.episodes.length && absent.every(row => plan.episodes.some(ep => ep.id === row.episode_id));
  }

  private check(plan: TvRetentionPlan, retired: boolean) {
    const inventory = this.inventory(plan.scope), retention = new RetentionRepo(this.db, this.beforeWrite);
    const intent = retention.get(tvEvictionKey(plan));
    if (plan.seasonOnly) {
      if (retention.get({ namespace: "tv-target", id: String(plan.scope.targetId) })?.desiredPresence !== "present")
        throw new Error("TV series intent changed");
      if (retired && !this.ownsAbsences(plan)) throw new Error("TV episode intent changed");
    }
    if (inventory.overflow || inventory.target?.revision !== (retired ? plan.retiredRevision : plan.expectedTargetRevision) ||
        (intent?.revision ?? 0) !== (retired ? plan.intentRevision : plan.expectedIntentRevision) ||
        (intent?.desiredPresence ?? "present") !== (retired ? "evicted" : "present"))
      throw new Error("TV retention intent or selection changed");
    if (tvRetentionDemandHash(inventory) !== plan.demandHash || JSON.stringify(inventory.episodes) !== JSON.stringify(plan.episodes) ||
        (!plan.seasonOnly && [...inventory.allRequestedEpisodeIds, ...inventory.allSelectedEpisodeIds].some(id => !plan.episodes.some(ep => ep.id === id))))
      throw new Error("TV whole-season demand changed");
    const selected = this.selected(plan.scope.targetId, plan.episodes);
    if (retired ? selected.length > 0 : JSON.stringify(selected) !== JSON.stringify(plan.selected)) throw new Error("TV season selection changed");
    if (inventory.publications.length || inventory.acquisitions.length > 20 || inventory.acquisitions.some((a) => {
      const job = a.jobId === null ? null : this.getJob(a.jobId);
      return job ? ["queued", "running"].includes(job.status) : !a.finishedAt;
    })) throw new Error("TV acquisition or publication owns this work");
    const settings = this.db.query("SELECT value_json FROM settings WHERE id=1").get() as { value_json: string } | null;
    // The same parsed settings projection is hashed by the service; raw JSON order is not configuration identity.
    if (!settings) throw new Error("TV storage configuration missing");
    const configuration = parseSettings(settings.value_json);
    if (createHash("sha256").update(JSON.stringify(configuration)).digest("hex") !== plan.settingsHash)
      throw new Error("TV retention configuration changed");
    const root = JSON.parse(settings.value_json).tv?.managedRoot;
    const ids = plan.files.map((file) => file.id), placeholders = ids.map(() => "?").join(",");
    const currentBindings = this.db.query(`SELECT DISTINCT t.id,t.client_id,t.native_id,t.location_json,f.file_id
      FROM media_torrents t JOIN tv_acquisition_downloads d ON d.torrent_id=t.id JOIN tv_versions v ON v.acquisition_id=d.acquisition_id
      JOIN tv_version_files f ON f.version_id=v.id WHERE f.file_id IN (${placeholders}) ORDER BY t.id,f.file_id LIMIT 401`).all(...ids) as
      { id: number; client_id: string; native_id: string; location_json: string; file_id: string }[];
    const expectedBindings = plan.downloads.flatMap((download) => download.fileIds.map((fileId) => ({ id: download.id,
      client_id: download.clientId, native_id: download.nativeId, location_json: download.locationJson, file_id: fileId })))
      .sort((a, b) => a.id - b.id || a.file_id.localeCompare(b.file_id));
    if (JSON.stringify(currentBindings) !== JSON.stringify(expectedBindings)) throw new Error("TV seed bindings changed");
    const tables = this.db.query("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 257").all() as { name: string }[];
    if (tables.length > 256) throw new Error("TV reference schema exceeds budget");
    for (const { name } of tables) {
      if (["tv_version_files", "tv_version_file_episodes", "media_content_losses", "movie_version_files"].includes(name)) continue;
      const quoted = `"${name.replace(/"/g, '""')}"`;
      if ((this.db.query(`PRAGMA table_info(${quoted})`).all() as { name: string }[]).some((column) => column.name === "file_id") &&
          this.db.query(`SELECT 1 FROM ${quoted} WHERE file_id IN (${placeholders}) LIMIT 1`).get(...ids))
        throw new Error("TV object has another domain reference");
    }
    for (const file of plan.files) {
      const object = managedFile(this.db, file.id);
      if (object?.relative_path !== file.relativePath || object.size_bytes !== file.sizeBytes ||
          this.db.query("SELECT 1 FROM media_content_losses WHERE file_id=?").get(file.id)) throw new Error("TV retained canonical identity changed or was lost");
      if (this.db.query(`SELECT 1 FROM tv_version_files f JOIN tv_versions v ON v.id=f.version_id WHERE f.file_id=? AND v.target_id<>? LIMIT 1`)
        .get(file.id, plan.scope.targetId) || this.db.query("SELECT 1 FROM movie_version_files WHERE file_id=? LIMIT 1").get(file.id))
        throw new Error("TV object is shared across targets/domains");
      const coverage = this.db.query("SELECT DISTINCT episode_id FROM tv_version_file_episodes WHERE file_id=? LIMIT 51").all(file.id) as { episode_id: number }[];
      if (!coverage.length || coverage.length > 50 || coverage.some((row) => !plan.episodes.some((episode) => episode.id === row.episode_id)))
        throw new Error("TV file crosses the whole-season boundary");
      const canonical = `${root}/objects/${file.relativePath}`;
      if (bookUsesPath(this.db, canonical))
        throw new Error("TV object has a book reference");
    }
  }

  queue(raw: TvRetentionPlan, enqueue: (id: string) => number): TvRetentionEviction {
    const plan = tvRetentionPlanSchema.parse(raw);
    return this.db.transaction(() => {
      this.beforeWrite();
      const prior = this.eviction(plan.id);
      if (prior) { if (prior.plan.commandHash !== plan.commandHash) throw new Error("TV eviction operation conflict"); return prior; }
      this.check(plan, false);
      if (plan.retiredRevision !== plan.expectedTargetRevision + 1 || plan.intentRevision !== plan.expectedIntentRevision + 1)
        throw new Error("Invalid TV eviction revision plan");
      if (this.db.query("SELECT 1 FROM tv_retention_evictions WHERE target_id=? AND finished_at IS NULL").get(plan.scope.targetId))
        throw new Error("TV cleanup already pending for this show");
      new RetentionRepo(this.db, this.beforeWrite).evict(tvEvictionKey(plan),
        { expectedRevision: plan.expectedIntentRevision, reason: plan.reason });
      for (const { episodeId, versionId } of plan.selected) {
        if (this.db.query("DELETE FROM tv_active_episodes WHERE target_id=? AND episode_id=? AND version_id=?")
          .run(plan.scope.targetId, episodeId, versionId).changes !== 1) throw new Error("TV season selection changed");
      }
      this.db.query("UPDATE tv_targets SET revision=revision+1 WHERE id=? AND revision=?").run(plan.scope.targetId, plan.expectedTargetRevision);
      const jobId = enqueue(plan.id);
      this.db.query("INSERT INTO tv_retention_evictions(id,target_id,command_hash,plan_json,job_id,created_at) VALUES(?,?,?,?,?,?)")
        .run(plan.id, plan.scope.targetId, plan.commandHash, JSON.stringify(plan), jobId, plan.createdAt);
      if (plan.seasonOnly) for (const { id } of plan.episodes)
        this.db.query("INSERT INTO tv_episode_absences(target_id,episode_id,eviction_id) VALUES(?,?,?)").run(plan.scope.targetId, id, plan.id);
      return this.eviction(plan.id)!;
    }).immediate();
  }

  assert(id: string) {
    const eviction = this.eviction(id);
    if (!eviction || eviction.finishedAt) throw new Error("Unknown or completed TV eviction");
    this.check(eviction.plan, true);
    return eviction;
  }
  withFence<T>(id: string, effect: () => T): T {
    if (effect.constructor.name === "AsyncFunction") throw new Error("TV eviction fence must be synchronous");
    return this.db.transaction(() => {
      this.beforeWrite(); this.assert(id);
      const result = effect();
      if (result && typeof (result as { then?: unknown }).then === "function") throw new Error("TV fence cannot return a promise");
      return result;
    }).immediate();
  }
  finish(id: string, result: unknown) {
    return this.db.transaction(() => {
      this.beforeWrite(); const prior = this.eviction(id);
      if (prior?.finishedAt) return prior;
      const eviction = this.assert(id), retention = new RetentionRepo(this.db, this.beforeWrite);
      retention.observe(tvEvictionKey(eviction.plan), { expectedRevision: eviction.plan.intentRevision,
        actualPresence: "missing", reason: "Selected season verified absent; owned seed store retained" });
      this.db.query("UPDATE tv_retention_evictions SET finished_at=?,result_json=? WHERE id=? AND finished_at IS NULL")
        .run(new Date().toISOString(), JSON.stringify(result), id);
      return this.eviction(id)!;
    })();
  }
  // A changed claim set invalidates removal even when nobody requested the
  // season again. Only this pending plan's exact absence may be rolled back.
  demandChanged(plan: TvRetentionPlan) {
    const retention = new RetentionRepo(this.db, this.beforeWrite);
    const intent = retention.get(tvEvictionKey(plan));
    if (intent?.desiredPresence !== "evicted" || intent.revision !== plan.intentRevision) return false;
    if (plan.seasonOnly) {
      if (retention.get({ namespace: "tv-target", id: String(plan.scope.targetId) })?.desiredPresence !== "present") return false;
      if (!this.ownsAbsences(plan)) return false;
    }
    const inventory = this.inventory(plan.scope);
    return !inventory.overflow && inventory.work?.key === plan.work.key &&
      JSON.stringify(inventory.episodes) === JSON.stringify(plan.episodes) &&
      tvRetentionDemandHash({ ...inventory, work: plan.work }) !== plan.demandHash;
  }
  supersede(id: string, presentFileIds: string[]) {
    return this.db.transaction(() => {
      this.beforeWrite(); const eviction = this.eviction(id);
      if (!eviction || eviction.finishedAt) return eviction;
      const plan = eviction.plan, key = tvEvictionKey(plan);
      const retention = new RetentionRepo(this.db, this.beforeWrite), intent = retention.get(key);
      if (intent?.desiredPresence !== "present" || intent.revision <= plan.intentRevision) {
        if (!this.demandChanged(plan)) throw new Error("No superseding TV demand");
        retention.abortPendingEviction(key, { expectedRevision: plan.intentRevision,
          reason: "Original demand changed before season removal completed; reverting pending eviction" });
        if (plan.seasonOnly) this.db.query("DELETE FROM tv_episode_absences WHERE eviction_id=? AND target_id=?")
          .run(plan.id, plan.scope.targetId);
      }
      const target = this.db.query("SELECT entry_id,revision FROM tv_targets WHERE id=?").get(plan.scope.targetId) as { entry_id: number; revision: number };
      const restoredEpisodeIds: number[] = [];
      if (target.revision === plan.retiredRevision && !this.selected(plan.scope.targetId, plan.episodes).length) {
        const restorable = plan.selected.filter((selected) => {
          const files = this.db.query("SELECT file_id FROM tv_version_file_episodes WHERE version_id=? AND episode_id=? LIMIT 21")
            .all(selected.versionId, selected.episodeId) as { file_id: string }[];
          return files.length > 0 && files.length <= 20 && files.every((file) => presentFileIds.includes(file.file_id));
        });
        for (const selected of restorable) this.db.query("INSERT INTO tv_active_episodes(target_id,entry_id,episode_id,version_id) VALUES(?,?,?,?)")
          .run(plan.scope.targetId, target.entry_id, selected.episodeId, selected.versionId);
        if (restorable.length) this.db.query("UPDATE tv_targets SET revision=revision+1 WHERE id=? AND revision=?").run(plan.scope.targetId, plan.retiredRevision);
        restoredEpisodeIds.push(...restorable.map((episode) => episode.episodeId));
      }
      this.db.query("UPDATE tv_retention_evictions SET finished_at=?,result_json=? WHERE id=? AND finished_at IS NULL")
        .run(new Date().toISOString(), JSON.stringify({ outcome: "superseded", verifiedPresentFileIds: presentFileIds, restoredEpisodeIds }), id);
      return this.eviction(id)!;
    })();
  }
}
