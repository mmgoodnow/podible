import { AttemptStore, attemptDemand } from "@podible/lifecycle/store";
import { recordDecisionReleases } from "./releases";
import { usesLifecycle } from "./installation";
import { linkJob } from "./job-links";
import { refreshProofs } from "./file-proofs";
import type { Database } from "bun:sqlite";
import type { DB } from "../schema";
import { dbSql, typedGet, typedRun } from "../typed";

type Video = "movie" | "tv";

export function abandonedAttempts(db: Database, kind: Video, requestId: number) {
  if (!usesLifecycle(db)) return null;
  const prefix = kind + ":";
  const abandoned = new AttemptStore(db).abandonedBy(prefix + requestId);
  return (id: number) => abandoned.has(prefix + id);
}

export function latestTvJob(db: Database) {
  const own = "(SELECT job_id FROM tv_acquisitions WHERE request_id=r.id ORDER BY id DESC LIMIT 1)";
  if (!usesLifecycle(db)) return own;
  return `coalesce((SELECT j.id FROM (${attemptDemand}) m
    JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open' AND a.reason!='upgrade'
    JOIN jobs j ON j.acquisition_id=a.id
    WHERE m.request_id='tv:' || r.id ORDER BY j.id DESC LIMIT 1),${own})`;
}

// Translate catalog keys at the boundary. The person who first requested
// the work is attribution, not permission to stop another person's job.
export function tvAttemptDemand(db: Database, id: number, target: number) {
  if (!usesLifecycle(db)) return null;
  const rows = db.query<{ episode: number | null; request: number | null; claim: string | null },[string,number]>(`
    SELECT i.episode_id AS episode,k.id AS request,m.request_id AS claim
    FROM (${attemptDemand}) m
    LEFT JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=?2
    LEFT JOIN tv_request_keys k ON 'tv:' || k.id=m.request_id AND k.target_id=?2
    WHERE m.acquisition_id=?1 ORDER BY i.episode_id,k.id`).all("tv:" + id,target);
  if (!rows.length) return null;
  const members = new Map<number,number[]>();
  for (const { episode, request, claim } of rows) {
    if (episode === null || (claim !== null && request === null)) throw new Error("Invalid TV acquisition coverage");
    const claims = members.get(episode) ?? [];
    if (request !== null) claims.push(request);
    members.set(episode,claims);
  }
  return members;
}
type Start = {
  targetId: number;
  reason: "initial" | "upgrade" | "recovery";
} & ({ kind: "movie" } | { kind: "tv"; requestId?: number });

type Lifetime = "reason" | "created_at" | "finished_at" | "job_id";
const sql = dbSql.withTables<{
  movie_attempt_keys: Omit<DB["movie_acquisitions"], Lifetime>;
  tv_attempt_keys: Omit<DB["tv_acquisitions"], Lifetime>;
}>();

// The repo owns the guarded transaction, including sharing checks and enqueue.
function storage(db: Database, kind: Video) {
  if (!db.inTransaction) throw new Error("Video attempts require a transaction");
  return usesLifecycle(db)
    ? { table: `${kind}_attempt_keys` as const, store: new AttemptStore(db) }
    : { table: `${kind}_acquisitions` as const, store: null };
}

export function startVideoAttempt(db: Database, input: Start, enqueue: (id: number) => number): number {
  const { kind, targetId, reason } = input;
  const { table, store } = storage(db, kind);
  const createdAt = new Date().toISOString();
  const key = input.kind === "tv"
    ? { target_id: targetId, request_id: input.requestId ?? null }
    : { target_id: targetId };
  const row = store
    ? typedGet(db, sql.insertInto(table).values(key).returning("id"))
    : typedGet(db, sql.insertInto(table).values({ ...key, reason, created_at: createdAt }).returning("id"));
  if (!row) throw new Error("Failed to record video attempt");
  const { id } = row;
  store?.start({ id: `${kind}:${id}`, reason, createdAt, itemIds: kind === "movie" ? [`movie:${targetId}`] : [] });
  const jobId = enqueue(id);
  if (store) linkJob(db,jobId,`${kind}:${id}`);
  else typedRun(db, sql.updateTable(table).set({ job_id: jobId }).where("id", "=", id));
  return id;
}

export function recordVideoDecision(db: Database, kind: Video, id: number, decisionJson: string, episodeIds?: number[]): void {
  const { table, store } = storage(db, kind);
  const row = typedGet(db, sql.updateTable(table).set({ decision_json: decisionJson })
    .where("id", "=", id).returning("target_id"));
  if (kind === "movie") {
    if (store && row) {
      recordDecisionReleases(db, kind, id, decisionJson);
      const version = db.query<{ id: number }, [number]>(
        "SELECT id FROM movie_versions WHERE acquisition_id=?").get(id);
      if (version) refreshProofs(db, { movieVersionId: version.id });
    }
    return;
  }
  if (!row) throw new Error("Unknown TV acquisition");
  // A request can span many batches. Only the persisted batch proves coverage.
  if (episodeIds?.length) store?.reserve(`tv:${id}`, [...new Set(episodeIds)].map(ep => `tv:${row.target_id}:${ep}`));
}

export function finishVideoAttempt(db: Database, kind: Video, id: number, status: "finished" | "cancelled"): void {
  const { table, store } = storage(db, kind);
  const at = new Date().toISOString();
  if (store) store.finish(`${kind}:${id}`, at, status);
  else typedRun(db, sql.updateTable(table).set({ finished_at: at }).where("id", "=", id).where("finished_at", "is", null));
}
