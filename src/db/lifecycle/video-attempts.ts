import { dbSql, typedGet, typedAll, sql, type RawBuilder } from "@podible/database";
import { AttemptStore, attemptDemand } from "@podible/lifecycle/store";
import { recordDecisionReleases } from "./releases";
import { reservedAcquisitions } from "./reservations";
import type { Database } from "bun:sqlite";
import type { VideoAttempt } from "@podible/application/video-attempt";

type Video = "movie" | "tv";

// A shared TV job must resolve every reserved item and live claimant back
// to the same series. Use the same projection for admission and execution.
function tvCoverage(target: RawBuilder<number>) {
  return sql`FROM (${sql.raw(attemptDemand)}) m
    LEFT JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=${target}
    LEFT JOIN tv_request_keys viewer ON 'tv:' || viewer.id=m.request_id AND viewer.target_id=${target}`;
}

export function videoScope(db:Database,kind:Video, targetId:number, requestId?:number|null, unscoped=false, exclude?:number) {
  const validMembership = kind === "movie" ? sql`EXISTS(
      SELECT 1 FROM lifecycle_acquisition_items m
      WHERE m.acquisition_id=a.id AND m.item_id='movie:' || k.target_id AND m.reserved=1
    )` : sql`(k.request_id IS NULL OR a.required_request_id='tv:' || k.request_id OR
      (a.required_request_id IS NULL AND (
        SELECT min(i.episode_id IS NOT NULL AND (m.request_id IS NULL OR viewer.id IS NOT NULL))
        ${tvCoverage(sql.ref<number>("k.target_id"))} WHERE m.acquisition_id=a.id
      )))`;
  // Include empty searches and damaged bindings even when membership alone
  // cannot find them. Keys are evidence, never permission to reserve an item.
  const projections = typedAll(db, sql<{attempt:string;valid:number} & VideoAttempt<Video>>`
    SELECT a.id AS attempt,a.reason,${validMembership} AS valid${sql.raw(videoFields(kind))}
    FROM ${sql.table(kind + "_attempt_keys")} k JOIN lifecycle_acquisitions a ON a.id=${kind + ":"}||k.id
    WHERE k.target_id=${targetId} AND a.status='open' ORDER BY k.id DESC`);
  const aliases = new Map<string,number>();
  for (const row of projections) {
    if (!row.valid) throw Error("Missing acquisition reservation or authorization");
    aliases.set(row.attempt,row.id);
  }
  const retainedKey = (attempt:string) => typedGet(db,sql<{id:number}>`SELECT k.id
    FROM ${sql.table(kind+"_attempt_keys")} k JOIN lifecycle_acquisitions a ON a.id=${kind+":"}||k.id
    WHERE k.target_id=${targetId} AND a.id=${attempt} AND ${validMembership}`)?.id;
  return {aliases,projections,retainedKey,
    request:kind==="tv" && requestId!=null ? "tv:"+requestId : undefined,unscoped,exclude};
}

function videoFields(kind: Video) {
  return `,k.id,k.target_id,${kind === "tv" ? "k.request_id," : ""}
    a.decision_json,a.finished_at,a.created_at`;
}

export function sharedVideoHistory(kind:Video) {
  return `(SELECT a.reason,NULL AS job_id${videoFields(kind)}
    FROM ${kind}_attempt_keys k
    JOIN lifecycle_acquisitions a ON a.id='${kind}:' || k.id)`;
}

export function videoHistory(db: Database, kind: Video) {
  return {attempts:sharedVideoHistory(kind),keys:kind+"_attempt_keys"};
}

export function videoAttempts<K extends Video>(db: Database, kind: K, filter:
  { id: number } | { targetId: number; latest?: boolean }) {
  const where = "id" in filter ? sql`id=${filter.id}`
    : sql`target_id=${filter.targetId} ORDER BY id DESC ${filter.latest ? sql`LIMIT 1` : sql``}`;
  return typedAll(db, sql<VideoAttempt<K>>`SELECT * FROM ${sql.raw(sharedVideoHistory(kind))} WHERE ${where}`);
}

export function openVideoJobs<K extends Video>(db: Database, kind: K, targetId: number) {
  const lookup = videoScope(db,kind,targetId);
  const writers = new Map(reservedAcquisitions(db,[],lookup).map(row=>[row.owner.id,row]));
  return lookup.projections.map(({attempt:id,valid,...row})=>{
    const {writer} = writers.get(id)!;
    return {attempt:{...row,job_id:null} as VideoAttempt<K>,active:writer.state==="live"};
  });
}

export function previewVideo<K extends Video>(db:Database,kind:K,target:number,request:number|null,episodes?:number[]) {
  const scope = kind+":"+target;
  const ids = episodes?.map(ep=>scope+":"+ep) ?? [scope];
  // Read-only status: list current owners without making an admission decision.
  const owners=reservedAcquisitions(db,ids,videoScope(db,kind,target,request,!episodes))
    .filter(row=>row.occupied && row.items.length);
  const held=new Set(owners.flatMap(row=>row.items));
  return {joined:owners.map(({owner})=>videoAttempts(db,kind,{id:owner.key!})[0]!),
    needed:ids.filter(id=>!held.has(id)).map(id=>Number(id.split(":").at(-1)))};
}

export function latestTvAcquisition() {
  return `coalesce((SELECT k.id FROM (${attemptDemand}) m
    JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id AND a.status='open' AND a.required_request_id IS NULL
    JOIN tv_attempt_keys k ON a.id='tv:'||k.id
    WHERE m.request_id='tv:' || r.id ORDER BY k.id DESC LIMIT 1),
    (SELECT k.id FROM tv_attempt_keys k WHERE k.request_id=r.id ORDER BY k.id DESC LIMIT 1))`;
}

// Translate catalog keys at the boundary. The person who first requested
// the work is attribution, not permission to stop another person's job.
export function tvAttemptDemand(db: Database, id: number, target: number) {
  const rows = typedAll(db, sql<{ episode: number | null; request: number | null; claim: string | null }>`
    SELECT i.episode_id AS episode,viewer.id AS request,m.request_id AS claim
    ${tvCoverage(sql.val(target))}
    WHERE m.acquisition_id=${"tv:" + id} AND m.required_request_id IS NULL ORDER BY i.episode_id,viewer.id`);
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
