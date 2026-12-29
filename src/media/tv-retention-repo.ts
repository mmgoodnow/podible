import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import { videoMembership } from "../db/lifecycle/video-members";
import { assertPublicationLinks, publicationSql } from "../db/lifecycle/publication-reads";
import { assertRetentionMembership } from "../db/retention-relations";
import { assertRetentionIdle } from "@podible/engine/retention";
import type { Database } from "bun:sqlite";
import { restoreVideo } from "../db/lifecycle/publications";
import { groupSeedOrigins, seedDownload } from "./retention";
import { tvSeedBindings } from "../db/lifecycle/origins";
import { assertRemovalSet, RetentionRepo } from "./retention-repo";
import { readTvRetentionInventory, tvRetentionDemandHash } from "./tv-retention-query";
import { tvRetentionPlanSchema, tvSeasonKey, type TvRetentionPlan, type TvRetentionEviction } from "./tv-retention-types";

import { EvictionStore } from "@podible/lifecycle/evictions";

export const tvEvictionKey = (plan: TvRetentionPlan) => plan.seasonOnly ? tvSeasonKey(plan.scope)
  : { namespace: "tv-target", id: String(plan.scope.targetId) };

export class TvRetentionRepo {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void) {}

  inventory(scope: TvRetentionPlan["scope"]) { return readTvRetentionInventory(this.db, scope); }
  pressureCandidates(afterTargetId: number, afterSeason: number) {
    const rows = typedAll(this.db, sql<{ targetId: number; seasonNumber: number }>`SELECT DISTINCT a.target_id AS targetId,n.season AS seasonNumber
      FROM ${sql.raw(publicationSql().episodes)} a JOIN tv_episode_numbering n
        ON n.entry_id=a.entry_id AND n.episode_id=a.episode_id AND n.scheme='tvdb:aired'
      WHERE (a.target_id,n.season)>(${afterTargetId},${afterSeason}) AND n.season IS NOT NULL
      ORDER BY a.target_id,n.season LIMIT 4`);
    return { scopes: rows.slice(0, 3).map(row => ({ ...row, scheme: "tvdb:aired" })), hasMore: rows.length > 3 };
  }
  selected(targetId: number, episodes: TvRetentionPlan["episodes"]) {
    return typedAll(this.db, sql<TvRetentionPlan["selected"][number]>`SELECT episode_id AS episodeId,version_id AS versionId FROM ${sql.raw(publicationSql().episodes)} WHERE target_id=${targetId}
      AND episode_id IN (SELECT value FROM json_each(${JSON.stringify(episodes.map(e => e.id))})) ORDER BY episode_id LIMIT 51`);
  }

  // Only explicit requests may resume a retired season. Catalog refresh and
  // Seerr reconciliation reuse the original request without calling this.
  restoreDemand(targetId: number, episodeIds: readonly number[]) {
    return this.db.transaction(() => {
      this.beforeWrite();
      const rows = typedAll(this.db, dbSql.selectFrom("tv_episode_absences").select("eviction_id as id").distinct()
        .where("target_id", "=", targetId).where("episode_id", "in", sql<number>`(SELECT value FROM json_each(${JSON.stringify(episodeIds)}))`));
      const retention = new RetentionRepo(this.db, this.beforeWrite);
      for (const { id } of rows) {
        const plan = this.eviction(id)?.plan;
        if (!plan?.seasonOnly || plan.scope.targetId !== targetId) throw new Error("Unknown TV season eviction");
        const key = tvSeasonKey(plan.scope), intent = retention.get(key);
        if (intent?.desiredPresence !== "evicted") throw new Error("Inconsistent TV season intent");
        retention.request(key, { expectedRevision: intent.revision, reason: "Explicitly requested this season again" });
        typedRun(this.db, dbSql.deleteFrom("tv_episode_absences").where("eviction_id", "=", id));
      }
    }).immediate();
  }
  eviction(id: string): TvRetentionEviction | null {
    return new EvictionStore(this.db).read(id,tvRetentionPlanSchema,tvEvictionKey);
  }

  private ownsAbsences(plan: TvRetentionPlan) {
    const absent = typedAll(this.db, dbSql.selectFrom("tv_episode_absences").select("episode_id").where("eviction_id", "=", plan.id).where("target_id", "=", plan.scope.targetId));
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
    // The active selection is gone by the time the worker deletes files.
    const members = videoMembership(this.db);
    if (retired) assertRetentionMembership(this.db,"tv",[...new Set(plan.selected.map(row => row.versionId))]);
    assertRetentionIdle(inventory.claims);
    assertRemovalSet(this.db, plan, { movie:false, committed:retired,
      owners:plan.selected.map(row=>({item:"tv:"+plan.scope.targetId+":"+row.episodeId,version:"tv:"+row.versionId})) },
      ["tv_version_files", "tv_version_file_episodes", "media_content_losses", "movie_version_files"]);
    const bindings = tvSeedBindings(this.db, plan.files.map(file => file.id));
    if (JSON.stringify(groupSeedOrigins(bindings).map(seedDownload)) !== JSON.stringify(plan.downloads))
      throw new Error("TV seed bindings changed");
    // assertRemovalSet rules out every foreign target, domain and episode.
    // Also require positive membership: a file with no references isn't ours.
    for (const file of plan.files) {
      if (typedGet(this.db, dbSql.selectFrom("media_content_losses").select("file_id").where("file_id", "=", file.id))) throw new Error("TV retained canonical identity changed or was lost");
      if (!typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(members.tv)} WHERE file_id=${file.id} LIMIT 1`))
        throw new Error("TV file has no whole-season membership");
    }
  }

  queue(raw: TvRetentionPlan, enqueue: (id: string) => number): TvRetentionEviction {
    const plan = tvRetentionPlanSchema.parse(raw);
    const retention = new RetentionRepo(this.db,this.beforeWrite);
    const target = plan.scope.targetId, id = "tv:"+target;
    return retention.reserveRemoval(plan,tvEvictionKey(plan),plan.expectedIntentRevision,enqueue,{
      scope:{id,revision:plan.expectedTargetRevision,next:plan.retiredRevision},
      selections:plan.selected.map(row=>({item:id+":"+row.episodeId,version:"tv:"+row.versionId})),
      absences:plan.seasonOnly ? {target,episodes:plan.episodes} : undefined,
      verify:() => {
        this.check(plan,false);
        if (typedGet(this.db, dbSql.selectFrom("lifecycle_evictions").select("namespace").where("namespace", "in", ["tv-season", "tv-target"])
            .where(sql<number>`plan_json ->> '$.scope.targetId'`, "=", target).where("finished_at", "is", null)))
          throw new Error("TV cleanup already pending for this show");
      },
    });
  }

  assert(id: string) {
    const eviction = this.eviction(id);
    if (!eviction || eviction.finishedAt) throw new Error("Unknown or completed TV eviction");
    this.check(eviction.plan, true);
    return eviction;
  }
  withFence<T>(id: string, effect: () => T): T {
    return new RetentionRepo(this.db, this.beforeWrite).removalFence(() => this.assert(id), effect);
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
  restoreSelection(plan:TvRetentionPlan, presentFileIds:string[]) {
    if (!this.db.inTransaction) throw new Error("Restoration requires a cleanup transaction");
    this.beforeWrite();
    const key = tvEvictionKey(plan);
    const retention = new RetentionRepo(this.db, this.beforeWrite), intent = retention.get(key);
    if (intent?.desiredPresence !== "present" || intent.revision <= plan.intentRevision) {
      if (!this.demandChanged(plan)) throw new Error("No superseding TV demand");
      retention.abortPendingEviction(key, { expectedRevision: plan.intentRevision,
        reason: "Original demand changed before season removal completed; reverting pending eviction" });
      if (plan.seasonOnly) typedRun(this.db, dbSql.deleteFrom("tv_episode_absences").where("eviction_id", "=", plan.id).where("target_id", "=", plan.scope.targetId));
    }
    const target = plan.scope.targetId;
    assertPublicationLinks(this.db,"tv",target);
    const restored = this.selected(target,plan.episodes).length ? [] :
      restoreVideo(this.db,"tv",target,plan.retiredRevision,plan.selected,presentFileIds);
    return {restoredEpisodeIds:restored.map(row => row.episodeId!)};
  }
}
