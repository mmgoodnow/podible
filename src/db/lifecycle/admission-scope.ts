import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet } from "@podible/database";
import { bookJobs, familyByStorage, type FamilyAdapter, type FamilyIdentity } from "@podible/application/formats";
import { videoAcquisitionCommand } from "@podible/application/video-attempt";
import { itemCommand } from "@podible/application/item-command";
import { AttemptStore, reservationManifest, retainedVersionFiles } from "@podible/lifecycle/store";
import type { FileRecord, ItemScope } from "@podible/engine/item";
import type { JobRow } from "../../app-types";

type Member = {
  attempt:string; request:string|null; item:string; format:string; policy:string; work:string; family:string;
  source:string|null; intact:number; episode:number|null;
};

// A job number or payload is not a catalog grant. Match the persisted attempt
// to its own target, including items released since a checkpoint was taken.
const ownership: Record<FamilyAdapter,(db:Database,job:JobRow,scope:Member[])=>boolean> = {
  book(_,job,scope) {
    const first = scope[0]!;
    return job.book_id!==null && first.work==="book:"+job.book_id &&
      scope.every(m=>m.item===m.format+":"+job.book_id && m.policy==="default") &&
      (job.type===bookJobs.import ? scope.some(m=>m.item===m.source) :
        job.release_id===null && first.attempt==="discovery:"+job.id);
  },
  movie(db,job,scope) {
    const {acquisitionId} = videoAcquisitionCommand.parse(JSON.parse(job.payload_json ?? "null"));
    const target = typedGet(db,sql<{id:number;movie_id:number;policy_key:string}>`
      SELECT t.id,t.movie_id,t.policy_key FROM movie_attempt_keys k JOIN movie_target_keys t ON t.id=k.target_id
      WHERE k.id=${acquisitionId}`);
    return !!target && scope.every(m=>m.attempt==="movie:"+acquisitionId &&
      m.work==="movie:"+target.movie_id && m.item==="movie:"+target.id && m.policy===target.policy_key);
  },
  tv(db,job,scope) {
    const {acquisitionId} = videoAcquisitionCommand.parse(JSON.parse(job.payload_json ?? "null"));
    const target = typedGet(db,sql<{id:number;entry_id:number;policy_key:string;request_id:number|null}>`
      SELECT t.id,t.entry_id,t.policy_key,k.request_id FROM tv_attempt_keys k JOIN tv_target_keys t ON t.id=k.target_id
      JOIN lifecycle_acquisitions a ON a.id='tv:'||k.id
        AND (a.reason<>'upgrade' OR a.required_request_id='tv:'||k.request_id)
        AND (a.decision_json->'$.batchEpisodeIds' IS NULL OR a.reservation_manifest=(
          SELECT json_group_array('tv:'||t.id||':'||value ORDER BY CAST(value AS TEXT))
          FROM json_each(a.decision_json,'$.batchEpisodeIds')))
      WHERE k.id=${acquisitionId}`);
    return !!target && scope.every(m=>m.attempt==="tv:"+acquisitionId &&
      (m.request===null || m.request==="tv:"+target.request_id) &&
      m.work==="tv:"+target.entry_id && m.policy===target.policy_key &&
      m.episode!==null && m.item==="tv:"+target.id+":"+m.episode);
  },
  ordered(_,job,scope) {
    const command = itemCommand.parse(JSON.parse(job.payload_json ?? "null"));
    return scope[0]!.attempt===command.id && scope[0]!.work===command.workId &&
      (!command.feed || command.feed.family===scope[0]!.family);
  },
};

export function acquisitionFamily(db:Database,job:JobRow,installed:readonly FamilyIdentity[]) {
  // Discovery can precede a TV reservation. Standalone imports can outlive
  // their writer. In either case use the linked grant, never a payload item.
  const rows = typedAll(db,sql<Member>`
    WITH grant_scope AS (
      SELECT a.id AS attempt,a.required_request_id AS request,
        a.reservation_manifest IS ${sql.raw(reservationManifest)} AS intact,
        o.media_type||':'||o.book_id AS source
      FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
      LEFT JOIN lifecycle_release_sources s ON s.acquisition_id=a.id AND s.release_id='book:'||j.release_id
      LEFT JOIN book_offers o ON o.id=j.release_id AND o.book_id=j.book_id AND s.release_id IS NOT NULL
      WHERE j.id=${job.id} AND j.type=${job.type} AND j.payload_json IS ${job.payload_json}
        AND j.book_id IS ${job.book_id} AND j.release_id IS ${job.release_id}
    )
    SELECT g.*,i.id AS item,i.format,i.policy_key AS policy,i.work_id AS work,w.family,t.episode_id AS episode
    FROM grant_scope g LEFT JOIN lifecycle_acquisition_items m ON m.acquisition_id=g.attempt
    LEFT JOIN lifecycle_request_items r ON m.item_id IS NULL AND r.id=g.request
    JOIN lifecycle_items i ON i.id=coalesce(m.item_id,r.item_id,g.source)
    JOIN lifecycle_works w ON w.id=i.work_id
    LEFT JOIN lifecycle_tv_items t ON t.item_id=i.id AND i.work_id='tv:'||t.entry_id
      AND i.id='tv:'||t.target_id||':'||t.episode_id`);
  const first = rows[0];
  if (!first?.intact) throw Error("Incomplete acquisition authorization");
  const identity = familyByStorage(first.family,installed);
  if ((identity.jobs.acquire!==job.type && !("import" in identity.jobs && identity.jobs.import===job.type)) ||
      rows.some(m=>m.work!==first.work || !identity.formats.some(format=>format===m.format)) ||
      !ownership[identity.adapter](db,job,rows)) throw Error("Mismatched job acquisition");
  return identity;
}

export function inventory(db: Database, items: readonly string[], version?: string) {
  const files = new Map(items.map(id => [id, [] as FileRecord[]]));
  if (!items.length) return files;
  const rows = typedAll(db, sql<FileRecord & { item_id: string }>`
    SELECT item_id,id,path,size_bytes AS sizeBytes FROM (${retainedVersionFiles(JSON.stringify(items))}) f
    WHERE ${version === undefined ? sql`EXISTS (SELECT 1 FROM lifecycle_publications p
      WHERE p.item_id=f.item_id AND p.version_id=f.version_id AND p.status='active')` : sql`version_id=${version}`}
    ORDER BY item_id,sequence`);
  for (const {item_id,...file} of rows) files.get(item_id)!.push(file);
  return files;
}

export function persistedScope(db: Database, id: string,
  expected: NonNullable<Parameters<AttemptStore["scope"]>[1]> & {legacy?: {reason:string;action:ItemScope["action"]}}): ItemScope {
  const members = new AttemptStore(db).scope(id, expected);
  const { workId, reason } = members[0]!;
  const files = inventory(db, members.filter(item => item.active).map(item => item.id));
  if ([...files.values()].some(group => !group.length)) throw Error("Incomplete active version files");
  const action = reason === expected.legacy?.reason ? expected.legacy.action :
    expected.importing && (reason === "manual" || reason === "snatch") ? "initial" : reason;
  if (action !== "initial" && action !== "upgrade" && action !== "recovery") throw Error("Invalid acquisition reason");
  return { workId, action, items: members.map(({ id, format, policyKey, wanted, active }) =>
    ({ id, format, policyKey, wanted: !!wanted, active, files: files.get(id) ?? [] })) };
}
