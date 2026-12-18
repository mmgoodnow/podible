import { videoMembership } from "../db/lifecycle/video-members";
import { latestRetentionRequest, requestReads } from "../db/lifecycle/request-reads";
import { moviePublicationConflict, movieVersionsForTarget, retentionFiles, retentionMovieTarget, retentionRelations, sharedVersionFiles } from "../db/retention-relations";
import { bookReferences } from "./file-inventory";
import type { Database } from "bun:sqlite";
import { EvictionStore } from "@podible/lifecycle/evictions";
import { BookRemovalInventory } from "../db/lifecycle/evictions";
import { pendingPublications, selectMovie } from "../db/lifecycle/publications";
import { retentionClaims } from "../db/lifecycle/retention-claims";
import { assertRetentionIdle, pastRequestGrace } from "@podible/engine/retention";
import { fileOrigins } from "../db/lifecycle/origins";
import { createHash } from "node:crypto";
import path from "node:path";
import { parseSettings } from "../settings";
import { retentionEvictionPlanSchema, type RetentionEviction, type RetentionEvictionPlan } from "./retention-policy-types";
import { dbSql, typedAll, typedGet } from "../db/typed";
import type { DB } from "../db/schema";
import type { Selectable } from "kysely";
import {
  actualPresence, desiredPresence, retentionAction,
  validateResourceKey,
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
  const row = db.query("SELECT value_json FROM settings WHERE id=1").get() as { value_json: string } | null;
  const settings = row && parseSettings(row.value_json);
  const movie = "movie" in scope;
  if (!settings || createHash("sha256").update(JSON.stringify(settings)).digest("hex") !== plan.settingsHash)
    throw new Error(movie ? "Retention configuration changed" : "TV retention configuration changed");
  const ids = plan.files.map(file => file.id);
  if (!ids.length || new Set(ids).size !== ids.length || sharedVersionFiles(db, ids, scope).length)
    throw new Error("Invalid removal membership or object shared outside the eviction set");
  for (const { name, quoted } of retentionRelations(db)) {
    if (!ownedRelations.includes(name) &&
        db.query(`SELECT 1 FROM ${quoted} WHERE file_id IN (SELECT value FROM json_each(?)) LIMIT 1`).get(JSON.stringify(ids)))
      throw new Error("Object is referenced by another media domain");
  }
  const files = db.query<{relative_path:string; size_bytes:number}, [string]>(
    `SELECT relative_path,size_bytes FROM ${retentionFiles()} WHERE id=?`);
  for (const file of plan.files) {
    const object = files.get(file.id);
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
    })();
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

  suspended(id: string) {
    return !!this.db.query("SELECT 1 FROM lifecycle_suspensions WHERE item_id=? LIMIT 1").get(id);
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

  get journal() { return new BookRemovalInventory(this.db); }
  get removals() { return new EvictionStore(this.db); }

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
        const result = row.result_json === null ? null : JSON.parse(row.result_json);
        return result?.outcome === "superseded"
          ? plan.files.filter((file) => Array.isArray(result.verifiedAbsentObjectIds) && result.verifiedAbsentObjectIds.includes(file.id)).map((file) => file.id)
          : plan.files.map((file) => file.id);
      }))];
  }

  lastRequestAt(targetId: number): string | null {
    const row = this.db.query(`SELECT MAX(created_at) AS requested FROM (
      SELECT created_at FROM ${requestReads.movie} WHERE target_id=?
      UNION ALL SELECT created_at FROM retention_events WHERE namespace='movie-target' AND resource_id=? AND action='requested'
    )`).get(targetId, String(targetId)) as { requested: string | null };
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
    const downloads = fileOrigins(this.db,fileIds,"movie:" + targetId);
    const bindings = new Map<number, typeof downloads[number] & { fileIds: string[] }>();
    for (const row of downloads) {
      const binding = bindings.get(row.id);
      if (!binding) bindings.set(row.id, { ...row, fileIds: [row.file_id] });
      else if (!binding.fileIds.includes(row.file_id)) binding.fileIds.push(row.file_id);
    }
    return [...bindings.values()];
  }

  queueEviction(raw: RetentionEvictionPlan, enqueue: (id: string) => number): RetentionEviction {
    const plan = retentionEvictionPlanSchema.parse(raw);
    return this.transaction(() => {
      const prior = this.eviction(plan.id);
      if (prior) return prior;
      const key = { namespace: "movie-target", id: String(plan.targetId) };
      const resource = this.get(key);
      if (!resource || resource.revision !== plan.expectedRevision) throw new Error("Retention intent changed before eviction");
      const members = videoMembership(this.db);
      const target = retentionMovieTarget(this.db, plan.targetId);
      if (target.revision !== plan.expectedTargetRevision || target.active_version_id !== plan.activeVersionId)
        throw new Error("Movie selection changed before eviction");
      this.guardMovieReferences(plan, members);
      const intent = this.evict(key, { expectedRevision: plan.expectedRevision, reason: plan.reason });
      if (intent.revision !== plan.intentRevision || plan.targetRevision !== target.revision + 1) throw new Error("Invalid eviction revision fence");
      selectMovie(this.db, plan.targetId, null, plan.expectedTargetRevision);
      const jobId = enqueue(plan.id);
      if (!Number.isSafeInteger(jobId) || jobId < 1) throw new Error("Invalid eviction job identity");
      this.removals.reserve(key,plan,jobId);
      return this.eviction(plan.id)!;
    });
  }

  assertEviction(id: string): RetentionEviction {
    return this.transaction(() => {
      const eviction = this.eviction(id);
      if (!eviction || eviction.finishedAt) throw new Error("Unknown or completed eviction intent");
      const plan = eviction.plan, resource = this.get({ namespace: "movie-target", id: String(plan.targetId) });
      const members = videoMembership(this.db);
      const target = retentionMovieTarget(this.db, plan.targetId);
      if (resource?.desiredPresence !== "evicted" || resource.revision !== plan.intentRevision ||
          target.active_version_id !== null || target.revision !== plan.targetRevision) throw new Error("Eviction superseded by newer demand or selection");
      this.guardMovieReferences(plan, members);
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

  finishEviction(id: string, result: unknown): RetentionEviction {
    return this.transaction(() => {
      const prior = this.eviction(id);
      if (prior?.finishedAt) return prior;
      const eviction = this.assertEviction(id);
      this.observe({ namespace: "movie-target", id: String(eviction.plan.targetId) }, {
        expectedRevision: eviction.plan.intentRevision, reason: "Canonical movie objects and owned presentation verified absent; seed store retained", actualPresence: "missing",
      });
      this.removals.finish(id,result);
      return this.eviction(id)!;
    });
  }

  supersedeEviction(id: string, evidence: { verifiedPresentObjectIds: string[]; verifiedAbsentObjectIds: string[] }): RetentionEviction {
    return this.transaction(() => {
      const eviction = this.eviction(id);
      if (!eviction) throw new Error("Unknown eviction intent");
      if (eviction.finishedAt) return eviction;
      const { plan } = eviction, key = { namespace: "movie-target", id: String(plan.targetId) };
      const current = this.get(key);
      if (current?.desiredPresence !== "present" || current.revision <= plan.intentRevision) throw new Error("Eviction has no newer present intent");
      const all = [...evidence.verifiedPresentObjectIds, ...evidence.verifiedAbsentObjectIds];
      if (all.length !== plan.files.length || new Set(all).size !== all.length || plan.files.some((file) => !all.includes(file.id)))
        throw new Error("Supersession evidence must partition the exact planned object identities");
      const members = videoMembership(this.db);
      const target = retentionMovieTarget(this.db, plan.targetId);
      const required = (this.db.query(`SELECT DISTINCT file_id FROM ${members.movie} WHERE version_id=?`).all(plan.activeVersionId) as { file_id: string }[]).map((row) => row.file_id);
      const available = required.length > 0 && required.every((fileId) => evidence.verifiedPresentObjectIds.includes(fileId));
      let selectionRestored = false;
      if (available && target.active_version_id === null && target.revision === plan.targetRevision &&
          !this.db.query(`SELECT 1 FROM ${pendingPublications(this.db,"movie")} WHERE target_id=? LIMIT 1`).get(plan.targetId)) {
        selectMovie(this.db, plan.targetId, plan.activeVersionId, plan.targetRevision);
        selectionRestored = true;
      }
      if (selectionRestored || target.active_version_id === plan.activeVersionId ||
          (target.active_version_id === null && !available)) {
        this.observe(key, { expectedRevision: current.revision, actualPresence: available ? "present" : "missing",
          reason: "Newer explicit request superseded eviction; canonical availability revalidated without changing desired presence" });
      }
      this.removals.finish(id,{ outcome: "superseded", ...evidence, selectionRestored,
        reason: "Preserved newer present intent; restored proven staging bytes where available, absent identities retained for recovery" });
      return this.eviction(id)!;
    });
  }

  private guardMovieReferences(plan: RetentionEvictionPlan, members: ReturnType<typeof videoMembership>) {
    if (!pastRequestGrace([this.lastRequestAt(plan.targetId)], Math.min(Date.now(), Date.parse(plan.createdAt))))
      throw new Error("Fresh or unknown movie demand protects this resource");
    assertRetentionIdle(retentionClaims(this.db, { movie: plan.targetId }));
    const ownedVersionIds = movieVersionsForTarget(this.db, plan.targetId);
    if (!ownedVersionIds.includes(plan.activeVersionId)) throw new Error("Movie version ownership changed");
    if (moviePublicationConflict(this.db, plan.targetId, ownedVersionIds))
      throw new Error("Movie version remains selected outside the eviction set");
    const references = this.db.query<{file_id:string},[string]>(`SELECT DISTINCT file_id
      FROM ${members.movie} WHERE version_id IN (SELECT value FROM json_each(?))`).all(JSON.stringify(ownedVersionIds));
    const retired = new Set(this.retiredFileIds(plan.targetId));
    const actual = references.map(row => row.file_id).filter(id => !retired.has(id) || plan.files.some(file => file.id === id)).sort();
    const expected = plan.files.map(file => file.id).sort();
    if (JSON.stringify(actual) !== JSON.stringify(expected)) throw new Error("Movie file inventory changed");
    assertRemovalSet(this.db, plan, { movie: plan.targetId, ownedVersionIds }, ["movie_version_files"]);
    for (const file of plan.files) {
      const links = this.db.query(`SELECT version_id FROM ${members.movie} WHERE file_id=?`).all(file.id) as { version_id: number }[];
      if (links.some((link) => !ownedVersionIds.includes(link.version_id))) throw new Error("Movie object is shared outside the eviction set");
    }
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
