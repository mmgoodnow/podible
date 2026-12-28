import { bookPerformance } from "./book-performance";
import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet } from "@podible/database";
import { familyByStorage, type FamilyAdapter, type FamilyIdentity } from "@podible/application/formats";
import { AttemptStore, reservationManifest, retainedVersionFiles } from "@podible/lifecycle/store";
import type { FileRecord, ItemScope } from "@podible/engine/item";

type Member = {
  attempt:string; request:string|null; item:string; format:string; policy:string; work:string; family:string;
  intact:number; episode:number|null;
};

// Prove the reservation against its own catalog and adapter keys. The
// execution timer carries only the acquisition ID and cannot change scope.
const ownership: Record<FamilyAdapter,(db:Database,scope:Member[])=>boolean> = {
  book(db,scope) {
    const first = scope[0]!;
    const audio = scope.filter(m => m.format === "audio");
    const named = audio.length ? bookPerformance(db, first.attempt, first.work, "audio", audio.map(m => m.item)) : undefined;
    if (named && audio.length !== scope.length) return false;
    return scope.every(m=>m.work.startsWith("book:") &&
      ((m.item===m.format+":"+m.work.slice(5) && m.policy==="default") ||
       (named && m.format==="audio" && m.policy===named.request.policy &&
        m.item==="audio:"+named.request.bookId+":"+m.policy)));
  },
  movie(db,scope) {
    const target = typedGet(db,sql<{id:number;movie_id:number;policy_key:string}>`
      SELECT t.id,t.movie_id,t.policy_key FROM movie_attempt_keys k JOIN movie_target_keys t ON t.id=k.target_id
      WHERE 'movie:'||k.id=${scope[0]!.attempt}`);
    return !!target && scope.every(m=>m.work==="movie:"+target.movie_id &&
      m.item==="movie:"+target.id && m.policy===target.policy_key);
  },
  tv(db,scope) {
    const target = typedGet(db,sql<{id:number;entry_id:number;policy_key:string;request_id:number|null}>`
      SELECT t.id,t.entry_id,t.policy_key,k.request_id FROM tv_attempt_keys k JOIN tv_target_keys t ON t.id=k.target_id
      JOIN lifecycle_acquisitions a ON a.id='tv:'||k.id
        AND (a.reason<>'upgrade' OR a.required_request_id='tv:'||k.request_id)
        AND (a.decision_json->'$.batchEpisodeIds' IS NULL OR a.reservation_manifest=(
          SELECT json_group_array('tv:'||t.id||':'||value ORDER BY CAST(value AS TEXT))
          FROM json_each(a.decision_json,'$.batchEpisodeIds')))
      WHERE a.id=${scope[0]!.attempt}`);
    return !!target && scope.every(m=>(m.request===null || m.request==="tv:"+target.request_id) &&
      m.work==="tv:"+target.entry_id && m.policy===target.policy_key &&
      m.episode!==null && m.item==="tv:"+target.id+":"+m.episode);
  },
  ordered(_,scope) {
    // Custom families use the same work membership checked below.
    return scope.every(m=>m.family===scope[0]!.family);
  },
};

export function acquisitionFamily(db:Database,acquisitionId:string,installed:readonly FamilyIdentity[],importRelease?:number|null) {
  const rows = typedAll(db,sql<Member>`
    WITH grant_scope AS (
      SELECT a.id AS attempt,a.required_request_id AS request,
        a.reservation_manifest IS ${sql.raw(reservationManifest)} AS intact,
        o.media_type||':'||o.book_id AS source
      FROM lifecycle_acquisitions a
      LEFT JOIN lifecycle_release_sources s ON s.acquisition_id=a.id AND s.release_id='book:'||${importRelease ?? null}
      LEFT JOIN book_offers o ON s.release_id='book:'||o.id
      WHERE a.id=${acquisitionId} AND a.reason IN ('initial','upgrade','recovery')
        AND ((a.status='open' AND a.authority<>'unknown') OR o.id IS NOT NULL)
    )
    SELECT g.*,i.id AS item,i.format,i.policy_key AS policy,i.work_id AS work,w.family,t.episode_id AS episode
    FROM grant_scope g LEFT JOIN lifecycle_acquisition_items m ON m.acquisition_id=g.attempt AND m.reserved=1
    LEFT JOIN lifecycle_request_items r ON m.item_id IS NULL AND r.id=g.request
    JOIN lifecycle_items i ON i.id=coalesce(m.item_id,r.item_id,g.source)
    JOIN lifecycle_works w ON w.id=i.work_id
    LEFT JOIN lifecycle_tv_items t ON t.item_id=i.id AND i.work_id='tv:'||t.entry_id
      AND i.id='tv:'||t.target_id||':'||t.episode_id`);
  const first = rows[0];
  if (!first?.intact) throw Error("Incomplete acquisition authorization");
  const identity = familyByStorage(first.family,installed);
  if (rows.some(m=>m.work!==first.work || !identity.formats.some(format=>format===m.format)) ||
      !ownership[identity.adapter](db,rows)) throw Error("Mismatched acquisition membership");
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

export function persistedScope(db: Database, id: string, expected: NonNullable<Parameters<AttemptStore["scope"]>[1]>): ItemScope {
  const members = new AttemptStore(db).scope(id, expected);
  const { workId, reason: action } = members[0]!;
  const files = inventory(db, members.filter(item => item.active).map(item => item.id));
  if ([...files.values()].some(group => !group.length)) throw Error("Incomplete active version files");
  if (action !== "initial" && action !== "upgrade" && action !== "recovery") throw Error("Invalid acquisition reason");
  return { workId, action, items: members.map(({ id, format, policyKey, wanted, active }) =>
    ({ id, format, policyKey, wanted: !!wanted, active, files: files.get(id) ?? [] })) };
}
