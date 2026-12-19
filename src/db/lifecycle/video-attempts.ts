import { AttemptStore, attemptDemand } from "@podible/lifecycle/store";
import { planAdmission, type Resume } from "@podible/engine/demand";
import { recordDecisionReleases } from "./releases";
import { reservedJobs } from "./job-links";
import { formatJobs } from "../../media/formats";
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

function videoWriters<K extends Video>(db:Database, kind:K, targetId:number) {
  const validMembership = kind === "movie" ? `EXISTS(
      SELECT 1 FROM lifecycle_acquisition_items m
      WHERE m.acquisition_id=a.id AND m.item_id='movie:' || k.target_id AND m.reserved=1
    )` : `(k.request_id IS NULL OR a.required_request_id='tv:' || k.request_id OR
      (a.required_request_id IS NULL AND (
        SELECT min(i.episode_id IS NOT NULL AND (m.request_id IS NULL OR viewer.id IS NOT NULL))
        ${tvCoverage("k.target_id")} WHERE m.acquisition_id=a.id
      )))`;
  type Keys = { id:number; target_id:number; request_id:number; decision_json:string|null;
    finished_at:string|null; created_at:string };
  return reservedJobs<Keys>(db,{
    target:targetId, kind:formatJobs[kind].acquire, membership:validMembership,
    fields:videoFields(kind), join:`JOIN ${kind}_attempt_keys k ON a.id='${kind}:' || k.id`,
  }).map(({job,reason,footprint,writers,row}) => {
    const {id,target_id,decision_json,finished_at,created_at} = row;
    const attempt = {id,target_id,reason,job_id:job,decision_json,finished_at,created_at,
      ...(kind === "tv" && {request_id:row.request_id})} as VideoAttempt<K>;
    return {attempt,footprint,writers};
  });
}

function videoFields(kind: Video) {
  return `,k.id,k.target_id,${kind === "tv" ? "k.request_id," : ""}
    a.decision_json,a.finished_at,a.created_at`;
}

function sharedAttempts(kind:Video) {
  return {
    query: `SELECT a.reason,j.id AS job_id${videoFields(kind)}
      FROM ${kind}_attempt_keys k
      JOIN lifecycle_acquisitions a ON a.id='${kind}:' || k.id
      LEFT JOIN jobs j ON j.acquisition_id=a.id`,
    keys: kind + "_attempt_keys",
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
  return videoWriters(db,kind,targetId).map(({attempt,writers}) => ({attempt,active:writers[0].state === "live"}));
}

export type ResumeVideo = (actions: readonly Resume[]) => void;

// Feed previews use the same reservations as explicit admission, without
// touching the execution. History and withdrawal still use openVideoJobs.
export function videoAllocation(db:Database, kind:Video, targetId:number, requestId:number|null,
  ids:readonly string[], unscoped:boolean, exclude?:number) {
  return videoWriters(db,kind,targetId).map(({attempt,footprint,writers}) => {
    const id = kind+":"+attempt.id;
    const same = kind === "movie" || ("request_id" in attempt && attempt.request_id === requestId);
    const batch = kind === "tv" && attempt.reason !== "upgrade" ? tvAttemptDemand(db,attempt.id,targetId) : null;
    const covered = batch ? [...batch].filter(([,claims]) => requestId !== null && claims.includes(requestId))
      .map(([episode]) => "tv:"+targetId+":"+episode) : same ? footprint : [];
    const items = attempt.id === exclude ? [] :
      (unscoped && covered.length) || (same && !footprint.length) ? ids : covered;
    return {job:{id,jobId:attempt.job_id!,key:attempt.id},footprint,writers,items};
  });
}

export function previewVideo<K extends Video>(db:Database,kind:K,target:number,request:number|null,episodes?:number[]) {
  const scope = kind+":"+target;
  const ids = episodes?.map(ep=>scope+":"+ep) ?? [scope];
  const plan = planAdmission(ids,videoAllocation(db,kind,target,request,ids,!episodes));
  return {joined:plan.joined.map(job=>videoAttempts(db,kind,{id:job.key})[0]!),
    needed:plan.needed.map(id=>Number(id.split(":").at(-1)))};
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
function storage(db: Database, kind: Video) {
  if (!db.inTransaction) throw new Error("Video attempts require a transaction");
  return { table: `${kind}_attempt_keys` as const, store: new AttemptStore(db) };
}

export function videoKey(db:Database,kind:Video,targetId:number,requestId?:number) {
  const {table} = storage(db,kind);
  const key = kind === "tv"
    ? { target_id: targetId, request_id: requestId ?? null }
    : { target_id: targetId };
  const row = typedGet(db, dbSql.insertInto(table).values(key).returning("id"));
  if (!row) throw new Error("Failed to record video attempt");
  return row.id;
}

export function recordVideoDecision(db: Database, kind: Video, id: number, decisionJson: string, episodeIds?: number[]): void {
  const { table, store } = storage(db, kind);
  const row = typedGet(db, dbSql.selectFrom(table).select("target_id").where("id", "=", id));
  if (!row) {
    if (kind === "movie") return;
    throw new Error("Unknown TV acquisition");
  }
  const attempt = kind + ":" + id;
  store.saveDecision(attempt,decisionJson,kind === "tv" ? episodeIds?.map(ep => `tv:${row.target_id}:${ep}`) : undefined);
  if (kind === "movie") recordDecisionReleases(db,kind,id,decisionJson);
}

export function finishVideoAttempt(db: Database, kind: Video, id: number, status: "finished" | "cancelled"): void {
  const { store } = storage(db, kind);
  const at = new Date().toISOString();
  store.finish(`${kind}:${id}`, at, status);
}
