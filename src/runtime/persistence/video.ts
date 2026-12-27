import { sql, typedAll } from "@podible/database";
import { explainFailure } from "../../job-outcome";
import type { JobStatus } from "../../app-types";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { ScreenIssuesRepo } from "../../issues/repo";
import { MovieRepo } from "../../movies/repo";
import { MovieSeerrRepo } from "../../movies/seerr-repo";
import { MovieShadowRepo } from "../../movies/shadow-repo";
import { TvRepo } from "../../tv/repo";
import { TvShadowRepo } from "../../tv/shadow-repo";

export function movies(db: Database, beforeWrite: () => void = () => {}) {
  return new MovieRepo(db, beforeWrite);
}

export function movieSeerr(db: Database, beforeWrite: () => void = () => {}) {
  return new MovieSeerrRepo(db, beforeWrite);
}

export function screenIssues(db: Database, beforeWrite: () => void = () => {}) {
  return new ScreenIssuesRepo(db, beforeWrite);
}

export function tv(db: Database, beforeWrite: () => void = () => {}) {
  return new TvRepo(db, beforeWrite);
}

export function movieShadow(db: Database, jobs: JobStore) {
  return new MovieShadowRepo(db, jobs.writeFence(db), jobs.getJob.bind(jobs));
}

export function tvShadow(db: Database, jobs: JobStore) {
  return new TvShadowRepo(db, jobs.writeFence(db), jobs.getJob.bind(jobs));
}

// Read only the acquisitions named by the caller's viewer projection.
// The lease ID and raw provider error never cross the API boundary.
export function videoProgress(db: Database, format: "movie" | "tv", ids: readonly number[]) {
  const rows = typedAll(db,sql<{id:number; status:JobStatus; failure:string|null}>`
    SELECT CAST(k.value AS INTEGER) AS id,
      CASE o.status WHEN 'ready' THEN 'queued' WHEN 'waiting' THEN 'queued'
        WHEN 'done' THEN 'succeeded' ELSE o.status END AS status, o.failure
    FROM json_each(${JSON.stringify(ids)}) k
    JOIN operations o ON o.id=${"acquisition:"+format+":"}||k.value AND o.kind='acquisition'`);
  return new Map(rows.map(({id,status,failure})=>[id,{id,status,
    error:status === "failed" ? explainFailure(failure)?.message ?? null : null}]));
}

// Only an open, managed acquisition still polling the exact transfer can
// expose it as a download. Prior attempts and completed parts are excluded.
export function videoSamples(db: Database, format: "movie" | "tv", ids: number[]) {
  type Binding = { id: number; client_id: string; native_id: string; location_json: string };
  const rows = new Map<number, { status: JobStatus; managed?: Binding[] }>(videoProgress(db, format, ids));
  const selected = typedAll(db,sql<{ owner: number; id: number | null; client_id: string; native_id: string; location_json: string }>`
    SELECT k.value AS owner, t.registration_id AS id, t.client_id, t.native_id, t.location_json
    FROM json_each(${JSON.stringify(ids)}) k
    JOIN lifecycle_acquisitions a ON a.id=${format + ":"} || k.value AND a.status='open'
    JOIN lifecycle_engine_events e ON e.acquisition_id=a.id
      AND e.turn=(SELECT max(turn) FROM lifecycle_engine_events WHERE acquisition_id=a.id)
    LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=a.id
      AND (EXISTS(SELECT 1 FROM json_each(e.decision,'$.wakes') w
        WHERE w.value->>'$.why'='transfer-poll' AND w.value->>'$.subject'=p.transfer_id)
        OR (e.decision->>'$.effects[0].action.kind'='observe-transfer'
          AND e.decision->>'$.effects[0].action.transfer'=p.transfer_id))
    LEFT JOIN lifecycle_transfers t ON t.id=p.transfer_id AND p.release_id='offer:'||t.offer_key
      AND t.registration_id IS NOT NULL AND t.location_json IS NOT NULL
    ORDER BY k.value,t.registration_id`);
  for (const {owner,id,client_id,native_id,location_json} of selected) {
    const row = rows.get(owner);
    if (!row) continue;
    row.managed ??= [];
    if (id !== null) row.managed.push({id,client_id,native_id,location_json});
  }
  return rows;
}
