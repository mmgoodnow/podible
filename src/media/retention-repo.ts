import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import { executionJoin, liveExecution } from "../db/execution-link";
import { videoMembership } from "../db/lifecycle/video-members";
import { bookClaims, latestRetentionRequest, requestReads } from "../db/lifecycle/request-reads";
import { moviePublicationConflict, movieVersionsForTarget, retentionFiles, retentionMovieTarget, retentionRelations, sharedVersionFiles } from "../db/retention-relations";
import { bookReferences } from "./file-inventory";
import type { Database } from "bun:sqlite";
import { EvictionStore, removalResult } from "@podible/lifecycle/evictions";
import { BookRemovalInventory } from "../db/lifecycle/evictions";
import { AttemptStore, VersionStore, fileManifest } from "@podible/lifecycle/store";
import { restoreVideo } from "../db/lifecycle/publications";
import { retentionClaims } from "../db/lifecycle/retention-claims";
import { assertRetentionIdle, pastRequestGrace } from "@podible/engine/retention";
import { fileOrigins } from "../db/lifecycle/origins";
import { createHash } from "node:crypto";
import path from "node:path";
import { parseSettings } from "@podible/application/settings";
import { retentionEvictionPlanSchema, type RetentionEviction, type RetentionEvictionPlan } from "./retention-policy-types";
import type { DB } from "@podible/database/schema";
import type { Selectable } from "@podible/database";
import {
  actualPresence, desiredPresence, retentionAction,
  groupSeedOrigins, validateResourceKey,
  type ActualPresence,
  type DesiredPresence,
  type ResourceKey,
  type RetentionAction,
  type RetentionEvent,
  type RetentionResource,
} from "./retention";

type ResourceRow = Selectable<DB["retention_resources"]>;

export interface TransactionalRepository {
  transaction<T>(fn: () => T): T;
}
export type RetentionChange = { expectedRevision: number; reason: string };

export class RetentionRevisionConflictError extends Error {
  constructor(
    readonly key: ResourceKey,
    readonly expectedRevision: number,
    readonly actualRevision: number,
  ) {
    super(`Retention revision conflict for ${key.namespace}:${key.id}: expected ${expectedRevision}, actual ${actualRevision}`);
    this.name = "RetentionRevisionConflictError";
  }
}

function resource(row: ResourceRow): RetentionResource {
  return {
    key: { namespace: row.namespace, id: row.resource_id },
    desiredPresence: desiredPresence.parse(row.desired_presence),
    actualPresence: actualPresence.parse(row.actual_presence),
    revision: row.revision,
    updatedAt: row.updated_at,
  };
}

// Run inside both reservation and deletion transactions. Scope-specific
// coverage is additional evidence, never a substitute for physical ownership.
export function assertRemovalSet(db: Database, plan: Pick<RetentionEvictionPlan, "settingsHash" | "files">,
  scope: Parameters<typeof sharedVersionFiles>[2], ownedRelations: readonly string[]) {
  const row = typedGet(db, dbSql.selectFrom("settings").select("value_json").where("id", "=", 1));
  const settings = row && parseSettings(row.value_json);
  const movie = "movie" in scope;
  if (!settings || createHash("sha256").update(JSON.stringify(settings)).digest("hex") !== plan.settingsHash)
    throw new Error(movie ? "Retention configuration changed" : "TV retention configuration changed");
  const ids = plan.files.map(file => file.id);
  if (!ids.length || new Set(ids).size !== ids.length || sharedVersionFiles(db, ids, scope).length)
    throw new Error("Invalid removal membership or object shared outside the eviction set");
  for (const { name } of retentionRelations(db)) {
    if (!ownedRelations.includes(name) &&
        typedGet(db, sql`SELECT 1 FROM ${sql.id(name)} WHERE file_id IN (SELECT value FROM json_each(${JSON.stringify(ids)})) LIMIT 1`))
      throw new Error("Object is referenced by another media domain");
  }
  const files = (id: string) => typedGet(db, sql<{relative_path:string; size_bytes:number}>`SELECT relative_path,size_bytes FROM ${sql.raw(retentionFiles())} WHERE id=${id}`);
  for (const file of plan.files) {
    const object = files(file.id);
    if (object?.relative_path !== file.relativePath || object.size_bytes !== file.sizeBytes)
      throw new Error("Canonical object identity changed");
  }
  const root = (movie ? settings.movies : settings.tv).managedRoot;
  if (bookReferences(db, plan.files.map(file => path.resolve(root, "objects", file.relativePath))).size)
    throw new Error("Object is referenced by book content");
}

export class RetentionRepo implements TransactionalRepository {
  constructor(
    private readonly db: Database,
    private readonly beforeWrite: () => void = () => {},
  ) {}

  transaction<T>(fn: () => T): T {
    return this.db.transaction(() => {
      this.beforeWrite();
      const result = fn();
      if (result && typeof (result as { then?: unknown }).then === "function")
        throw new TypeError("Retention transactions must be synchronous");
      return result;
    }).immediate();
  }

  get(key: ResourceKey): RetentionResource | null {
    validateResourceKey(key);
    const row = typedGet(this.db, dbSql.selectFrom("retention_resources").selectAll()
      .where("namespace", "=", key.namespace).where("resource_id", "=", key.id));
    return row ? resource(row) : null;
  }

  events(key: ResourceKey): RetentionEvent[] {
    validateResourceKey(key);
    return typedAll(this.db, dbSql.selectFrom("retention_events").selectAll()
      .where("namespace", "=", key.namespace).where("resource_id", "=", key.id)
      .orderBy("revision")).map((row) => ({
        key: { namespace: row.namespace, id: row.resource_id },
        revision: row.revision,
        action: retentionAction.parse(row.action),
        reason: row.reason,
        desiredPresence: desiredPresence.parse(row.desired_presence),
        actualPresence: actualPresence.parse(row.actual_presence),
        createdAt: row.created_at,
      }));
  }

  request(key: ResourceKey, change: RetentionChange): RetentionResource {
    return this.change(key, change, "requested", "present");
  }

  // Only an explicit request can reverse an eviction. The request need
  // not add a new claimant; repeat requests must also restore presence.
  restoreRequestedItems(ids: readonly string[]) {
    if (!this.db.inTransaction) throw new Error("Item restoration must commit with demand");
    for (const id of ids) {
      const key = { namespace:"item", id };
      const intent = this.get(key);
      if (intent?.desiredPresence === "evicted")
        this.request(key, { expectedRevision:intent.revision, reason:"Explicit item request" });
    }
  }

  hasPublications() {
    return !!typedGet(this.db, dbSql.selectFrom("lifecycle_publications").select("item_id").where("status", "=", "active").limit(1));
  }

  pendingItemRemoval(acquisitionId: string) {
    // An eviction of one shared version can stage bytes for several items.
    // Its resource_id names only the first; use the sealed roster instead.
    return !!typedGet(this.db, sql`SELECT 1 FROM lifecycle_acquisition_items a
      JOIN lifecycle_version_items v ON v.item_id=a.item_id
      WHERE a.acquisition_id=${acquisitionId} AND a.reserved=1 AND EXISTS (
        SELECT 1 FROM lifecycle_version_items sibling
        JOIN lifecycle_evictions e ON e.resource_id=sibling.item_id AND e.namespace='item'
        WHERE sibling.version_id=v.version_id AND e.finished_at IS NULL
          AND e.plan_json ->> '$.version'=v.version_id
      ) LIMIT 1`);
  }

  // A fresh request can reserve a writer while its prior publication is
  // detached. Only the corresponding superseded removal can satisfy it.
  finishRestoredItems(id: string, items: readonly { id: string; active: string | null }[]) {
    if (!this.db.inTransaction) throw Error("Restoration must commit with the operation");
    this.beforeWrite();
    const attempts = new AttemptStore(this.db);
    const current = attempts.scope(id);
    const restored = (version: string | null) => typedGet(this.db, sql`SELECT 1 FROM lifecycle_acquisitions a
      JOIN lifecycle_version_items m ON m.version_id=${version}
      JOIN lifecycle_evictions e ON e.resource_id=m.item_id AND e.namespace='item'
      WHERE a.id=${id} AND a.reason='initial' AND e.finished_at>=a.created_at
        AND e.plan_json ->> '$.version'=m.version_id AND e.result_json ->> '$.outcome'='superseded'
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_transfers WHERE acquisition_id=a.id)
      LIMIT 1`);
    const versions = new Map(items.map(item => [item.id,item.active]));
    if (!current.length || current.length !== versions.size ||
        current.some(row => !row.active || versions.get(row.id) !== row.active) ||
        [...new Set(versions.values())].some(version => !restored(version)))
      throw Error("Restored publication changed");
    attempts.finish(id,new Date().toISOString());
  }

  suspended(id: string) {
    return !!typedGet(this.db, sql`SELECT 1 FROM lifecycle_suspensions WHERE item_id=${id} LIMIT 1`);
  }

  evict(key: ResourceKey, change: RetentionChange): RetentionResource {
    return this.change(key, change, "evicted", "evicted");
  }

  observe(key: ResourceKey, change: RetentionChange & { actualPresence: ActualPresence }): RetentionResource {
    if (!["present", "missing", "unknown"].includes(change.actualPresence))
      throw new TypeError("Invalid retention actual presence");
    return this.change(key, change, "observed", undefined, change.actualPresence);
  }

  /** Withdrawal records history; it does not imply eviction, missing files, or loss of demand. */
  withdraw(key: ResourceKey, change: RetentionChange): RetentionResource {
    return this.change(key, change, "withdrawn");
  }

  /** Undo an uncompleted eviction, not a request. No claim or grace period is created. */
  abortPendingEviction(key: ResourceKey, change: RetentionChange) {
    if (this.get(key)?.desiredPresence !== "evicted") throw new Error("No eviction to roll back");
    return this.change(key, change, "observed", "present", "unknown");
  }

  unfinishedOn(device: string) {
    return this.removals.pending(device);
  }

  get journal() { return new BookRemovalInventory(this.db, this.beforeWrite); }

  publishedVersions(family:string, after="") {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_publications as p")
      .innerJoin("lifecycle_items as i", "i.id", "p.item_id").innerJoin("lifecycle_works as w", "w.id", "i.work_id")
      .select("p.version_id as version").distinct().where("w.family", "=", family)
      .where("p.status", "=", "active").where("p.version_id", ">", after).orderBy("version").limit(20));
  }

  // Audit the sealed set, not just the still-visible subset. Re-read the
  // same relationships after detachment, under the filesystem write fence.
  holding(family:string,version:string,exclusive?:{item:string;book:number}) {
    const header = typedGet(this.db, sql<{created:string}>`
      SELECT v.created_at created FROM lifecycle_versions v WHERE v.id=${version} AND v.file_manifest=${sql.raw(fileManifest)}
      AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id)
      AND (${exclusive?.item ?? null} IS NULL OR NOT EXISTS (SELECT 1 FROM lifecycle_version_origins WHERE version_id=v.id))
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_items m
        LEFT JOIN lifecycle_items i ON i.id=m.item_id LEFT JOIN lifecycle_works w ON w.id=i.work_id
        WHERE m.version_id=v.id AND (w.family IS NOT ${family} OR (${exclusive?.item ?? null} IS NOT NULL AND i.id<>${exclusive?.item ?? null})
          OR EXISTS (SELECT 1 FROM lifecycle_transfer_custody WHERE work_id=w.id)
          OR EXISTS (SELECT 1 FROM lifecycle_publications WHERE item_id=i.id AND status='staged')
          OR EXISTS (SELECT 1 FROM lifecycle_acquisition_items a JOIN lifecycle_acquisitions x ON x.id=a.acquisition_id
            LEFT JOIN jobs j ON j.acquisition_id=x.id ${sql.raw(executionJoin)}
            WHERE a.item_id=i.id AND a.reserved=1 AND (x.finished_at IS NULL OR (j.id IS NOT NULL AND (${sql.raw(liveExecution(this.db))}) IS NOT 0)))
          OR NOT EXISTS (SELECT 1 FROM lifecycle_version_files WHERE item_id=i.id AND version_id=v.id)))
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_files f JOIN lifecycle_files l ON l.id=f.file_id
        WHERE f.version_id=v.id AND (
          EXISTS (SELECT 1 FROM lifecycle_version_files x WHERE x.file_id=l.id AND x.version_id<>v.id)
          OR EXISTS (SELECT 1 FROM lifecycle_files x WHERE x.path=l.path AND x.id<>l.id)
          OR EXISTS (SELECT 1 FROM asset_file_keys WHERE (${exclusive?.item ?? null} IS NULL OR inventory_id<>l.id) AND (identity_path=l.path OR source_path=l.path))
          OR EXISTS (SELECT 1 FROM lifecycle_seed_files WHERE file_id=l.id OR pending_file=l.id)
          OR EXISTS (SELECT 1 FROM lifecycle_imports WHERE file_id=l.id OR matched_file=l.id)))`);
    if (!header) return;
    const rows = typedAll(this.db, sql<{item:string;id:string;path:string;size:number;clientId:string;nativeId:string;location:string;registration:number}>`
      SELECT f.item_id item,l.id,l.path,l.size_bytes size,t.client_id clientId,t.native_id nativeId,t.location_json location,t.registration_id registration
      FROM lifecycle_version_files f JOIN lifecycle_files l ON l.id=f.file_id
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      LEFT JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
      LEFT JOIN lifecycle_transfers t ON t.id=o.transfer_id AND t.registration_id IS NOT NULL
      WHERE f.version_id=${version} ORDER BY f.item_id,f.sequence,f.file_id`);
    if (!rows.length) return;
    if (exclusive) {
      if (rows.length>20 || rows.some(row=>row.item!==exclusive.item)) return;
      return {...header,rows,claims:bookClaims(this.db,exclusive.book)};
    }
    if (rows.some(row=>!row.clientId || !row.nativeId || !row.location)) return;
    const claims = typedAll(this.db, sql<{userId:number|null;createdAt:string}>`
      SELECT DISTINCT d.user_id userId,d.created_at createdAt FROM lifecycle_demands d
      JOIN lifecycle_version_items m USING(item_id) WHERE m.version_id=${version} AND d.withdrawn_at IS NULL
      ORDER BY userId,createdAt`);
    return {...header,rows,claims};
  }
  get removals() { return new EvictionStore(this.db, this.beforeWrite); }

  eviction(id: string): RetentionEviction | null {
    return this.removals.read(id,retentionEvictionPlanSchema,
      plan => ({namespace:"movie-target",id:String(plan.targetId)}));
  }

  evictions(jobId: number): RetentionEviction[] {
    return this.removals.forJob(jobId).filter(row => row.namespace === "movie-target")
      .map((row) => this.eviction(row.id)!);
  }

  retiredFileIds(targetId: number): string[] {
    return [...new Set(this.removals.completed({namespace:"movie-target",id:String(targetId)})
      .flatMap((row) => {
        const plan = retentionEvictionPlanSchema.parse(JSON.parse(row.plan_json));
        return removalResult(plan,JSON.parse(row.result_json ?? "null")).absent;
      }))];
  }

  lastRequestAt(targetId: number): string | null {
    const row = typedGet(this.db, sql<{ requested: string | null }>`SELECT MAX(created_at) AS requested FROM (
      SELECT created_at FROM ${sql.raw(requestReads.movie)} WHERE target_id=${targetId}
      UNION ALL SELECT created_at FROM retention_events WHERE namespace='movie-target' AND resource_id=${String(targetId)} AND action='requested'
    )`)!;
    return latestRetentionRequest(this.db, row.requested, { movie: targetId });
  }

  // A direct item request need not have changed the catalog's intent.
  // Retract only this pending plan. Restoration still has to prove each
  // file before selecting it, just as for a catalog request.
  reconcileDemand(id: string) {
    return this.transaction(() => {
      const eviction = this.eviction(id);
      if (!eviction) throw new Error("Unknown eviction intent");
      const { plan } = eviction;
      const key = { namespace: "movie-target", id: String(plan.targetId) };
      const current = this.get(key);
      if (eviction.finishedAt || current?.desiredPresence !== "evicted" || current.revision !== plan.intentRevision)
        return current;
      const latest = this.lastRequestAt(plan.targetId);
      if (!latest || !Number.isFinite(Date.parse(latest)) || Date.parse(latest) < Date.parse(plan.createdAt))
        return current;
      return this.abortPendingEviction(key, { expectedRevision: plan.intentRevision, reason: "New demand for this item" });
    });
  }

  seedDownloads(targetId: number, fileIds: string[]) {
    return groupSeedOrigins(fileOrigins(this.db,fileIds,"movie:" + targetId));
  }

  reserveRemoval<P extends {id:string; createdAt:string; device:string; reason:string; intentRevision:number}>(
    plan:P, key:ResourceKey, expectedRevision:number, enqueue:(id:string)=>number,
    evidence:{
      selections:readonly {item:string;version:string;publisher?:string|null;intentRevision?:number}[];
      scope?:{id:string;revision:number;next:number};
      absences?:{target:number;episodes:readonly {id:number}[]};
      verify():void;
    },
  ) {
    return this.db.transaction(() => {
      this.beforeWrite();
      const prior = this.removals.read(plan.id, {parse: value => {
        if (JSON.stringify(value) !== JSON.stringify(plan)) throw new Error("Eviction operation conflict");
        return plan;
      }}, () => key);
      if (prior) return prior;
      const resource = this.get(key);
      if ((resource?.revision ?? 0) !== expectedRevision || (resource && resource.desiredPresence !== "present") ||
          plan.intentRevision !== expectedRevision + 1) throw new Error("Retention intent changed before eviction");
      evidence.verify();
      const {selections,scope,absences} = evidence;
      if (!selections.length || new Set(selections.map(row=>row.item)).size!==selections.length)
        throw Error("Invalid removal membership");
      const versions = new VersionStore(this.db);
      const inventory = this.journal;
      for (const row of selections) {
        const selected = inventory.selection(row.item);
        if (selected?.version!==row.version || (row.publisher!==undefined && selected.publisher!==row.publisher))
          throw Error("Selection changed before eviction");
        if (row.intentRevision!==undefined && row.item!==key.id) {
          const sibling = {namespace:"item",id:row.item};
          if ((this.get(sibling)?.desiredPresence ?? "present")!=="present") throw Error("Sibling intent changed");
          this.evict(sibling,{expectedRevision:row.intentRevision-1,reason:plan.reason});
        }
        if (versions.unpublish(row.item,row.version).changes!==1) throw Error("Selection changed");
      }
      if (scope && (scope.next!==scope.revision+1 ||
          typedGet(this.db, dbSql.selectFrom("lifecycle_publication_intents").select("scope").where("scope", "=", scope.id)) ||
          versions.advance(scope.id,scope.revision).changes!==1)) throw Error("Invalid eviction revision fence");
      this.evict(key, {expectedRevision,reason:plan.reason});
      const jobId = enqueue(plan.id);
      this.removals.reserve(key,plan,jobId);
      if (absences) for (const {id} of absences.episodes)
        typedRun(this.db, dbSql.insertInto("tv_episode_absences").values({ target_id: absences.target, episode_id: id, eviction_id: plan.id }));
      return {id:plan.id,plan,jobId,finishedAt:null,result:null};
    }).immediate();
  }

  queueEviction(raw: RetentionEvictionPlan, enqueue: (id: string) => number): RetentionEviction {
    const plan = retentionEvictionPlanSchema.parse(raw);
    const key = {namespace:"movie-target",id:String(plan.targetId)};
    const item = "movie:"+plan.targetId;
    return this.reserveRemoval(plan,key,plan.expectedRevision,enqueue,{
      scope:{id:item,revision:plan.expectedTargetRevision,next:plan.targetRevision},
      selections:[{item,version:"movie:"+plan.activeVersionId}],
      verify:() => {
        const target = retentionMovieTarget(this.db, plan.targetId);
        if (target.revision !== plan.expectedTargetRevision || target.active_version_id !== plan.activeVersionId)
          throw new Error("Movie selection changed before eviction");
        this.guardMovieReferences(plan);
      },
    });
  }

  assertEviction(id: string): RetentionEviction {
    return this.transaction(() => {
      const eviction = this.eviction(id);
      if (!eviction || eviction.finishedAt) throw new Error("Unknown or completed eviction intent");
      const plan = eviction.plan, resource = this.get({ namespace: "movie-target", id: String(plan.targetId) });
      const target = retentionMovieTarget(this.db, plan.targetId);
      if (resource?.desiredPresence !== "evicted" || resource.revision !== plan.intentRevision ||
          target.active_version_id !== null || target.revision !== plan.targetRevision) throw new Error("Eviction superseded by newer demand or selection");
      this.guardMovieReferences(plan);
      return eviction;
    });
  }

  withEvictionFence<T>(id: string, effect: () => T): T {
    return this.removalFence(() => this.assertEviction(id), effect);
  }

  removalFence<T>(assertCurrent: () => void, effect: () => T): T {
    if (effect.constructor.name === "AsyncFunction") throw new TypeError("Eviction effects must be short synchronous filesystem operations");
    return this.db.transaction(() => {
      this.beforeWrite();
      assertCurrent();
      const result = effect();
      if (result && typeof (result as { then?: unknown }).then === "function")
        throw new TypeError("Eviction fence callbacks must not return a thenable");
      return result;
    }).immediate();
  }

  restoreMovie(plan: RetentionEvictionPlan, present: string[]) {
    if (!this.db.inTransaction) throw new Error("Restoration requires a cleanup transaction");
    this.beforeWrite();
    const key = {namespace:"movie-target",id:String(plan.targetId)};
    const current = this.get(key);
    if (current?.desiredPresence !== "present" || current.revision <= plan.intentRevision) throw new Error("Eviction has no newer present intent");
    const members = videoMembership(this.db);
    const target = retentionMovieTarget(this.db, plan.targetId);
    const required = typedAll(this.db, sql<{ file_id: string }>`SELECT DISTINCT file_id FROM ${sql.raw(members.movie)} WHERE version_id=${plan.activeVersionId}`).map((row) => row.file_id);
    const available = required.length > 0 && required.every((fileId) => present.includes(fileId));
    const selectionRestored = available && target.active_version_id === null &&
      restoreVideo(this.db,"movie",plan.targetId,plan.targetRevision,[{versionId:plan.activeVersionId}],present).length === 1;
    if (selectionRestored || target.active_version_id === plan.activeVersionId ||
        (target.active_version_id === null && !available)) {
      this.observe(key, { expectedRevision: current.revision, actualPresence: available ? "present" : "missing",
        reason: "Newer explicit request superseded eviction; canonical availability revalidated without changing desired presence" });
    }
    return {selectionRestored};
  }

  private guardMovieReferences(plan: RetentionEvictionPlan) {
    if (!pastRequestGrace([this.lastRequestAt(plan.targetId)], Math.min(Date.now(), Date.parse(plan.createdAt))))
      throw new Error("Fresh or unknown movie demand protects this resource");
    assertRetentionIdle(retentionClaims(this.db, { movie: plan.targetId }));
    const ownedVersionIds = movieVersionsForTarget(this.db, plan.targetId);
    if (!ownedVersionIds.includes(plan.activeVersionId)) throw new Error("Movie version ownership changed");
    if (moviePublicationConflict(this.db, plan.targetId, ownedVersionIds))
      throw new Error("Movie version remains selected outside the eviction set");
    const references = typedAll(this.db, sql<{file_id:string}>`SELECT DISTINCT file_id
      FROM ${sql.raw(videoMembership(this.db).movie)} WHERE version_id IN (SELECT value FROM json_each(${JSON.stringify(ownedVersionIds)}))`);
    const retired = new Set(this.retiredFileIds(plan.targetId));
    const actual = references.map(row => row.file_id).filter(id => !retired.has(id) || plan.files.some(file => file.id === id)).sort();
    const expected = plan.files.map(file => file.id).sort();
    if (JSON.stringify(actual) !== JSON.stringify(expected)) throw new Error("Movie file inventory changed");
    assertRemovalSet(this.db, plan, { movie: plan.targetId, ownedVersionIds }, ["movie_version_files"]);
  }

  private change(
    key: ResourceKey,
    change: RetentionChange,
    action: RetentionAction,
    desired?: DesiredPresence,
    actual?: ActualPresence,
  ): RetentionResource {
    validateResourceKey(key);
    if (!Number.isSafeInteger(change.expectedRevision) || change.expectedRevision < 0 ||
        change.expectedRevision >= Number.MAX_SAFE_INTEGER)
      throw new TypeError("Invalid retention expected revision");
    if (typeof change.reason !== "string" || !change.reason.trim() || change.reason.length > 1000 ||
        /[\x00-\x1f\x7f]/.test(change.reason))
      throw new TypeError("Invalid retention event reason");
    return this.transaction(() => {
      const previous = this.get(key);
      if ((previous?.revision ?? 0) !== change.expectedRevision)
        throw new RetentionRevisionConflictError(key, change.expectedRevision, previous?.revision ?? 0);
      if (!previous && desired === undefined)
        throw new Error("Record request or eviction intent before observation/withdrawal");
      const next: ResourceRow = {
        namespace: key.namespace,
        resource_id: key.id,
        desired_presence: desired ?? previous!.desiredPresence,
        actual_presence: actual ?? previous?.actualPresence ?? "unknown",
        revision: change.expectedRevision + 1,
        updated_at: new Date().toISOString(),
      };
      const row = previous
        ? typedGet(this.db, dbSql.updateTable("retention_resources").set(next)
          .where("namespace", "=", key.namespace).where("resource_id", "=", key.id)
          .where("revision", "=", change.expectedRevision).returningAll())
        : typedGet(this.db, dbSql.insertInto("retention_resources").values(next)
          .onConflict((oc) => oc.columns(["namespace", "resource_id"]).doNothing()).returningAll());
      if (!row) throw new RetentionRevisionConflictError(key, change.expectedRevision, this.get(key)?.revision ?? 0);
      typedGet(this.db, dbSql.insertInto("retention_events").values({
        namespace: next.namespace,
        resource_id: next.resource_id,
        revision: next.revision,
        action,
        reason: change.reason,
        desired_presence: next.desired_presence,
        actual_presence: next.actual_presence,
        created_at: next.updated_at,
      }).returning("revision"));
      return resource(row);
    });
  }
}
