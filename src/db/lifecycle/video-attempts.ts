import { AttemptStore, attemptDemand, reservationManifest } from "@podible/lifecycle/store";
import { allocateItems, planAdmission, type Admission, type Resume } from "@podible/engine/demand";
import { recordDecisionReleases } from "./releases";
import { usesLifecycle } from "./installation";
import { linkJob, reservationWriter } from "./job-links";
import { formatJobs } from "../../media/formats";
import { executionJoin, liveExecution } from "../execution-link";
import type { Database } from "bun:sqlite";
import { dbSql, preCutoverSql, typedGet, typedRun } from "../typed";
import type { VideoAttempt } from "../../media/video-attempt";

type Video = "movie" | "tv";

// Read the key and job binding once per attempt, not once per pack member.
// Job creation can inspect an attempt before its job has been attached.
function attemptSource(db: Database, kind: Video, includeExecution: boolean) {
  if (!usesLifecycle(db)) return {
    query: `SELECT k.* FROM ${kind}_acquisitions k`,
    keys: kind + "_acquisitions",
    open: "k.finished_at IS NULL",
  };
  return sharedAttempts(kind,includeExecution ? db : undefined);
}

// A shared TV job must resolve every reserved item and live claimant back
// to the same series. Use the same projection for admission and execution.
function tvCoverage(target: string) {
  return `FROM (${attemptDemand}) m
    LEFT JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=${target}
    LEFT JOIN tv_request_keys viewer ON 'tv:' || viewer.id=m.request_id AND viewer.target_id=${target}`;
}

function sharedAttempts(kind: Video, executionDb?: Database | "admission") {
  const validMembership = kind === "movie" ? `EXISTS(
      SELECT 1 FROM lifecycle_acquisition_items m
      WHERE m.acquisition_id=a.id AND m.item_id='movie:' || k.target_id AND m.reserved=1
    )` : `(k.request_id IS NULL OR a.required_request_id='tv:' || k.request_id OR
      (a.required_request_id IS NULL AND (
        SELECT min(i.episode_id IS NOT NULL AND (m.request_id IS NULL OR viewer.id IS NOT NULL))
        ${tvCoverage("k.target_id")} WHERE m.acquisition_id=a.id
      )))`;
  return {
    query: `SELECT k.id,k.target_id,${kind === "tv" ? "k.request_id," : ""}
      a.reason,j.id AS job_id,k.decision_json,a.finished_at,a.created_at
      ${executionDb === "admission" ? `,j.type AS kind,
        CASE WHEN ${validMembership} AND a.authority!='unknown' AND a.reservation_manifest IS ${reservationManifest}
          THEN a.reservation_manifest END AS footprint`
        : executionDb ? `,CASE ${liveExecution(executionDb)}
        WHEN 0 THEN 'inactive' WHEN 1 THEN CASE WHEN ${validMembership} THEN 'active' ELSE 'missing-reservation' END
        ELSE 'unlinked' END AS execution` : ""}
      FROM ${kind}_attempt_keys k
      JOIN lifecycle_acquisitions a ON a.id='${kind}:' || k.id
      LEFT JOIN jobs j ON j.acquisition_id=a.id
      ${executionDb && executionDb !== "admission" ? executionJoin : ""}`,
    keys: kind + "_attempt_keys",
    open: "a.status='open'",
  };
}

export function sharedVideoHistory(kind: Video) {
  return "(" + sharedAttempts(kind).query + ")";
}

export function videoHistory(db: Database, kind: Video) {
  const { query,keys } = attemptSource(db,kind,false);
  return { attempts: "(" + query + ")",keys };
}

export function videoAttempts<K extends Video>(db: Database, kind: K, filter:
  { id: number } | { targetId: number; latest?: boolean }) {
  const { query } = attemptSource(db,kind,false);
  const where = "id" in filter ? "k.id=?" : "k.target_id=? ORDER BY k.id DESC" + (filter.latest ? " LIMIT 1" : "");
  return db.query<VideoAttempt<K>,[number]>(`${query} WHERE ${where}`).all("id" in filter ? filter.id : filter.targetId);
}

export function openVideoJobs<K extends Video>(db: Database, kind: K, targetId: number,
  readLegacy: (id:number) => {status:string} | null) {
  const { query,open } = attemptSource(db,kind,true);
  type Row = VideoAttempt<K> & { execution?: "active" | "inactive" | "missing-reservation" | "unlinked" };
  const rows = db.query<Row,[number]>(`${query} WHERE k.target_id=? AND ${open} ORDER BY k.id DESC`).all(targetId);
  return rows.map(attempt => {
    const { execution } = attempt;
    delete attempt.execution;
    if (execution === "unlinked") throw new Error("Invalid reservation execution link");
    if (execution === "missing-reservation") throw new Error("Missing active acquisition reservation");
    if (execution) return {attempt,active:execution === "active"};
    const status = attempt.job_id === null ? null : readLegacy(attempt.job_id)?.status;
    return {attempt,active:!status || status === "queued" || status === "running"};
  });
}

export type ResumeVideo = (actions: readonly Resume[]) => void;

// Feed previews use the same reservations as explicit admission, without
// touching the execution. History and withdrawal still use openVideoJobs.
export function allocateVideo<K extends Video>(db: Database, kind: K, targetId: number,
  readLegacy: (id: number) => { status: string } | null, ids: number[],
  coverage: (attempt: VideoAttempt<K>) => number[] | null, resume?: ResumeVideo) {
  if (!usesLifecycle(db)) {
    return allocateItems(ids, openVideoJobs(db,kind,targetId,readLegacy).flatMap(({ attempt, active }) => {
      const items = active && coverage(attempt);
      return items ? [{ job: attempt, items }] : [];
    }));
  }
  const { query, open } = sharedAttempts(kind, "admission");
  type Row = VideoAttempt<K> & { kind?: string | null; footprint?: string | null };
  const rows = db.query<Row,[number]>(`${query} WHERE k.target_id=? AND ${open} ORDER BY k.id DESC`).all(targetId);
  const candidates: Admission<number, VideoAttempt<K>>[] = [];
  const seen = new Set<number>();
  for (const attempt of rows) {
    if (attempt.job_id === null || attempt.kind !== formatJobs[kind].acquire || seen.has(attempt.id))
      throw new Error("Invalid reservation execution link");
    seen.add(attempt.id);
    const writer = reservationWriter(db, attempt.job_id, kind + ":" + attempt.id, { decision:attempt.decision_json });
    const footprint = attempt.footprint;
    if (!footprint && (writer.state === "live" || writer.outstanding))
      throw new Error("Missing acquisition reservation or authorization");
    delete attempt.kind;
    delete attempt.footprint;
    candidates.push({ job: attempt, items: coverage(attempt) ?? [],
      footprint: footprint ? JSON.parse(footprint) : [], writers: [writer] });
  }
  const { joined, needed, actions } = planAdmission(ids, candidates);
  if (actions.length) resume?.(actions);
  return { joined, needed };
}

export function latestTvJob(db: Database) {
  if (!usesLifecycle(db)) return "(SELECT job_id FROM tv_acquisitions WHERE request_id=r.id ORDER BY id DESC LIMIT 1)";
  return `coalesce((SELECT j.id FROM (${attemptDemand}) m
    JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open' AND a.required_request_id IS NULL
    JOIN jobs j ON j.acquisition_id=a.id
    WHERE m.request_id='tv:' || r.id ORDER BY j.id DESC LIMIT 1),
    (SELECT j.id FROM tv_attempt_keys k LEFT JOIN jobs j ON j.acquisition_id='tv:' || k.id
      WHERE k.request_id=r.id ORDER BY k.id DESC LIMIT 1))`;
}

// Translate catalog keys at the boundary. The person who first requested
// the work is attribution, not permission to stop another person's job.
export function tvAttemptDemand(db: Database, id: number, target: number) {
  if (!usesLifecycle(db)) return null;
  const rows = db.query<{ episode: number | null; request: number | null; claim: string | null },[string,number]>(`
    SELECT i.episode_id AS episode,viewer.id AS request,m.request_id AS claim
    ${tvCoverage("?2")}
    WHERE m.acquisition_id=?1 AND m.required_request_id IS NULL ORDER BY i.episode_id,viewer.id`).all("tv:" + id,target);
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
    ? typedGet(db, dbSql.insertInto(table).values(key).returning("id"))
    : typedGet(db, preCutoverSql(db).insertInto(table).values({ ...key, reason, created_at: createdAt }).returning("id"));
  if (!row) throw new Error("Failed to record video attempt");
  const { id } = row;
  store?.start({ id: `${kind}:${id}`, reason, createdAt, itemIds: kind === "movie" ? [`movie:${targetId}`] : [],
    requiredRequest: input.kind === "tv" && input.requestId !== undefined ? "tv:" + input.requestId : undefined });
  const jobId = enqueue(id);
  if (store) linkJob(db,jobId,`${kind}:${id}`);
  else typedRun(db, preCutoverSql(db).updateTable(table).set({ job_id: jobId }).where("id", "=", id));
  return id;
}

export function recordVideoDecision(db: Database, kind: Video, id: number, decisionJson: string, episodeIds?: number[]): void {
  const { table, store } = storage(db, kind);
  const row = store
    ? typedGet(db, dbSql.updateTable(table).set({ decision_json: decisionJson }).where("id", "=", id).returning("target_id"))
    : typedGet(db, preCutoverSql(db).updateTable(table).set({ decision_json: decisionJson }).where("id", "=", id).returning("target_id"));
  if (kind === "movie") {
    if (store && row) recordDecisionReleases(db, kind, id, decisionJson);
    return;
  }
  if (!row) throw new Error("Unknown TV acquisition");
  // A request can span many batches. Only the persisted batch proves coverage.
  if (store && episodeIds?.length) {
    const attempt = "tv:" + id;
    const approval = db.query("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='upgrade'").get(attempt);
    store.reserve(attempt, [...new Set(episodeIds)].map(ep => `tv:${row.target_id}:${ep}`), approval ? "keep" : "share");
  }
}

export function finishVideoAttempt(db: Database, kind: Video, id: number, status: "finished" | "cancelled"): void {
  const { table, store } = storage(db, kind);
  const at = new Date().toISOString();
  if (store) store.finish(`${kind}:${id}`, at, status);
  else typedRun(db, preCutoverSql(db).updateTable(table).set({ finished_at: at }).where("id", "=", id).where("finished_at", "is", null));
}
