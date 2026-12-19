import { AttemptStore, attemptDemand, reservationManifest } from "@podible/lifecycle/store";
import { dispatchAdmission, planAdmission, type Admission, type Resume } from "@podible/engine/demand";
import { recordDecisionReleases } from "./releases";
import { linkJob, reservationWriter, writerFields, type WriterEvidence } from "./job-links";
import { formatJobs } from "../../media/formats";
import { executionJoin, liveExecution } from "../execution-link";
import type { Database } from "bun:sqlite";
import { dbSql, typedGet } from "../typed";
import type { VideoAttempt } from "../../media/video-attempt";

type Video = "movie" | "tv";

// Read the key and job binding once per attempt, not once per pack member.
// Job creation can inspect an attempt before its job has been attached.
// A shared TV job must resolve every reserved item and live claimant back
// to the same series. Use the same projection for admission and execution.
function tvCoverage(target: string) {
  return `FROM (${attemptDemand}) m
    LEFT JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=${target}
    LEFT JOIN tv_request_keys viewer ON 'tv:' || viewer.id=m.request_id AND viewer.target_id=${target}`;
}

function sharedAttempts(kind: Video, executionDb?: Database, admission = false) {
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
      a.reason,j.id AS job_id,a.decision_json,a.finished_at,a.created_at
      ${executionDb && admission ? `,${writerFields(executionDb)},
        CASE WHEN ${validMembership} AND a.authority!='unknown' AND a.reservation_manifest IS ${reservationManifest}
          THEN a.reservation_manifest END AS footprint`
        : executionDb ? `,CASE ${liveExecution(executionDb)}
        WHEN 0 THEN 'inactive' WHEN 1 THEN CASE WHEN ${validMembership} THEN 'active' ELSE 'missing-reservation' END
        ELSE 'unlinked' END AS execution` : ""}
      FROM ${kind}_attempt_keys k
      JOIN lifecycle_acquisitions a ON a.id='${kind}:' || k.id
      LEFT JOIN jobs j ON j.acquisition_id=a.id
      ${executionDb ? executionJoin : ""}`,
    keys: kind + "_attempt_keys",
    open: "a.status='open'",
  };
}

export function sharedVideoHistory(kind: Video) {
  return "(" + sharedAttempts(kind).query + ")";
}

export function videoHistory(db: Database, kind: Video) {
  const { query,keys } = sharedAttempts(kind);
  return { attempts: "(" + query + ")",keys };
}

export function videoAttempts<K extends Video>(db: Database, kind: K, filter:
  { id: number } | { targetId: number; latest?: boolean }) {
  const { query } = sharedAttempts(kind);
  const where = "id" in filter ? "k.id=?" : "k.target_id=? ORDER BY k.id DESC" + (filter.latest ? " LIMIT 1" : "");
  return db.query<VideoAttempt<K>,[number]>(`${query} WHERE ${where}`).all("id" in filter ? filter.id : filter.targetId);
}

export function openVideoJobs<K extends Video>(db: Database, kind: K, targetId: number) {
  const { query,open } = sharedAttempts(kind,db);
  type Row = VideoAttempt<K> & { execution?: "active" | "inactive" | "missing-reservation" | "unlinked" };
  const rows = db.query<Row,[number]>(`${query} WHERE k.target_id=? AND ${open} ORDER BY k.id DESC`).all(targetId);
  return rows.map(attempt => {
    const { execution } = attempt;
    delete attempt.execution;
    if (execution === "unlinked") throw new Error("Invalid reservation execution link");
    if (execution === "missing-reservation") throw new Error("Missing active acquisition reservation");
    if (!execution) throw new Error("Missing reservation execution");
    return {attempt,active:execution === "active"};
  });
}

function videoProjection<K extends Video>(row: VideoAttempt<K> & WriterEvidence & { footprint: string | null }): VideoAttempt<K>;
function videoProjection(row: VideoAttempt<Video> & WriterEvidence & { footprint: string | null }) {
  const { kind, footprint, live, status, stage, state_json, effect, ...attempt } = row;
  return attempt;
}

export type ResumeVideo = (actions: readonly Resume[]) => void;

// Feed previews use the same reservations as explicit admission, without
// touching the execution. History and withdrawal still use openVideoJobs.
export function allocateVideo<K extends Video>(db: Database, kind: K, targetId: number,
  ids: number[],
  coverage: (attempt: VideoAttempt<K>) => number[] | null) {
  const { query, open } = sharedAttempts(kind, db, true);
  type Row = VideoAttempt<K> & WriterEvidence & { footprint: string | null };
  const rows = db.query<Row,[number]>(`${query} WHERE k.target_id=? AND ${open} ORDER BY k.id DESC`).all(targetId);
  const candidates: Admission<number, VideoAttempt<K>>[] = [];
  const seen = new Set<number>();
  for (const row of rows) {
    if (row.job_id === null || row.kind !== formatJobs[kind].acquire || seen.has(row.id))
      throw new Error("Invalid reservation execution link");
    seen.add(row.id);
    const writer = reservationWriter(db, row.job_id, kind + ":" + row.id, row);
    const { footprint } = row;
    if (!footprint && (writer.state === "live" || writer.outstanding))
      throw new Error("Missing acquisition reservation or authorization");
    const attempt = videoProjection<K>(row);
    candidates.push({ job: attempt, items: coverage(attempt) ?? [],
      footprint: footprint ? JSON.parse(footprint) : [], writers: [writer] });
  }
  return planAdmission(ids, candidates);
}

export function latestTvJob(db: Database) {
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
  return { table: `${kind}_attempt_keys` as const, store: new AttemptStore(db) };
}

export function startVideoAttempts<K extends Video>(db: Database, input: Start & {kind:K},
  plan: ReturnType<typeof allocateVideo<K>>, enqueue:(id:number)=>number, resume?:ResumeVideo,
  reserve?:(id:number,items:number[])=>void, partition?:(items:readonly number[])=>number[][]) {
  if (!db.inTransaction) throw new Error("Video attempts require a transaction");
  return dispatchAdmission(plan,{
    resume, partition, wholeRoster:input.reason === "upgrade",
    start(items) {
      const id = insertAttempt(db,input,enqueue);
      reserve?.(id,items);
      return videoAttempts<K>(db,input.kind,{id})[0]!;
    },
  });
}

function insertAttempt(db: Database, input: Start, enqueue: (id: number) => number): number {
  const { kind, targetId, reason } = input;
  const { table, store } = storage(db, kind);
  const createdAt = new Date().toISOString();
  const key = input.kind === "tv"
    ? { target_id: targetId, request_id: input.requestId ?? null }
    : { target_id: targetId };
  const row = typedGet(db, dbSql.insertInto(table).values(key).returning("id"));
  if (!row) throw new Error("Failed to record video attempt");
  const { id } = row;
  store.start({ id: `${kind}:${id}`, reason, createdAt, itemIds: kind === "movie" ? [`movie:${targetId}`] : [],
    requiredRequest: input.kind === "tv" && input.requestId !== undefined ? "tv:" + input.requestId : undefined });
  const jobId = enqueue(id);
  linkJob(db,jobId,`${kind}:${id}`);
  return id;
}

export function recordVideoDecision(db: Database, kind: Video, id: number, decisionJson: string, episodeIds?: number[]): void {
  const { table, store } = storage(db, kind);
  const row = typedGet(db, dbSql.selectFrom(table).select("target_id").where("id", "=", id));
  if (!row) {
    if (kind === "movie") return;
    throw new Error("Unknown TV acquisition");
  }
  const attempt = kind + ":" + id;
  store.saveDecision(attempt, decisionJson);
  if (kind === "movie") {
    recordDecisionReleases(db, kind, id, decisionJson);
    return;
  }
  // A request can span many batches. Only the persisted batch proves coverage.
  if (episodeIds?.length) {
    const approval = db.query("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND reason='upgrade'").get(attempt);
    store.reserve(attempt, [...new Set(episodeIds)].map(ep => `tv:${row.target_id}:${ep}`), approval ? "keep" : "share");
  }
}

export function finishVideoAttempt(db: Database, kind: Video, id: number, status: "finished" | "cancelled"): void {
  const { store } = storage(db, kind);
  const at = new Date().toISOString();
  store.finish(`${kind}:${id}`, at, status);
}
