import { AttemptStore, attemptDemand } from "@podible/lifecycle/store";
import { planAdmission } from "@podible/engine/demand";
import { recordDecisionReleases } from "./releases";
import { reservedJobs } from "./job-links";
import { formatJobs } from "@podible/application/formats";
import type { Database } from "bun:sqlite";
import { dbSql, typedGet } from "../typed";
import type { VideoAttempt } from "@podible/application/video-attempt";

type Video = "movie" | "tv";

// A shared TV job must resolve every reserved item and live claimant back
// to the same series. Use the same projection for admission and execution.
function tvCoverage(target: string) {
  return `FROM (${attemptDemand}) m
    LEFT JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=${target}
    LEFT JOIN tv_request_keys viewer ON 'tv:' || viewer.id=m.request_id AND viewer.target_id=${target}`;
}

export function videoScope(db:Database,kind:Video, targetId:number, requestId?:number|null, unscoped=false, exclude?:number) {
  const validMembership = kind === "movie" ? `EXISTS(
      SELECT 1 FROM lifecycle_acquisition_items m
      WHERE m.acquisition_id=a.id AND m.item_id='movie:' || k.target_id AND m.reserved=1
    )` : `(k.request_id IS NULL OR a.required_request_id='tv:' || k.request_id OR
      (a.required_request_id IS NULL AND (
        SELECT min(i.episode_id IS NOT NULL AND (m.request_id IS NULL OR viewer.id IS NOT NULL))
        ${tvCoverage("k.target_id")} WHERE m.acquisition_id=a.id
      )))`;
  // Include empty searches and damaged bindings even when membership alone
  // cannot find them. Keys are evidence, never permission to reserve an item.
  const projections = db.query<{attempt:string;valid:number} & VideoAttempt<Video>,[number]>(`
    SELECT a.id AS attempt,a.reason,${validMembership} AS valid${videoFields(kind)}
    FROM ${kind}_attempt_keys k JOIN lifecycle_acquisitions a ON a.id='${kind}:'||k.id
    WHERE k.target_id=? AND a.status='open' ORDER BY k.id DESC`).all(targetId);
  const aliases = new Map<string,number>();
  for (const row of projections) {
    if (!row.valid) throw Error("Missing acquisition reservation or authorization");
    aliases.set(row.attempt,row.id);
  }
  return {aliases,projections,kind:formatJobs[kind].acquire,
    request:kind==="tv" && requestId!=null ? "tv:"+requestId : undefined,unscoped,exclude};
}

function videoFields(kind: Video) {
  return `,k.id,k.target_id,${kind === "tv" ? "k.request_id," : ""}
    a.decision_json,a.finished_at,a.created_at`;
}

export function sharedVideoHistory(kind:Video) {
  return `(SELECT a.reason,j.id AS job_id${videoFields(kind)}
    FROM ${kind}_attempt_keys k
    JOIN lifecycle_acquisitions a ON a.id='${kind}:' || k.id
    LEFT JOIN jobs j ON j.acquisition_id=a.id)`;
}

export function videoHistory(db: Database, kind: Video) {
  return {attempts:sharedVideoHistory(kind),keys:kind+"_attempt_keys"};
}

export function videoAttempts<K extends Video>(db: Database, kind: K, filter:
  { id: number } | { targetId: number; latest?: boolean }) {
  const where = "id" in filter ? "id=?" : "target_id=? ORDER BY id DESC" + (filter.latest ? " LIMIT 1" : "");
  return db.query<VideoAttempt<K>,[number]>(`SELECT * FROM ${sharedVideoHistory(kind)} WHERE ${where}`).all("id" in filter ? filter.id : filter.targetId);
}

export function openVideoJobs<K extends Video>(db: Database, kind: K, targetId: number) {
  const lookup = videoScope(db,kind,targetId);
  const writers = new Map(reservedJobs(db,[],lookup).map(row=>[row.job.id,row]));
  return lookup.projections.map(({attempt:id,valid,...row})=>{
    const {job,writers:[writer]} = writers.get(id)!;
    return {attempt:{...row,job_id:job.jobId} as VideoAttempt<K>,active:writer.state==="live"};
  });
}

export function previewVideo<K extends Video>(db:Database,kind:K,target:number,request:number|null,episodes?:number[]) {
  const scope = kind+":"+target;
  const ids = episodes?.map(ep=>scope+":"+ep) ?? [scope];
  const plan = planAdmission(ids,reservedJobs(db,ids,videoScope(db,kind,target,request,!episodes)));
  return {joined:plan.joined.map(job=>videoAttempts(db,kind,{id:job.key!})[0]!),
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
