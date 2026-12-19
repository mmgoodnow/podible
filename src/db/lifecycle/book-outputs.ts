import type { Database } from "bun:sqlite";
import type { Selectable } from "kysely";
import type { DB } from "../schema";
import { fileManifest, reservationManifest } from "@podible/lifecycle/store";
import { requireDestination } from "./writer-destinations";

export type EditionPublisher = { version:string; item:string; acquisition:string };

// A download job supplies files, not necessarily the decision to publish.
// The pinned selection, the ordered choice and each handoff must agree.
export function editionPublisher(db:Database, input:{
  edition:number; writers:number[]; owner?:number|null; request?:number;
  direct:"manual"|"report"|null;
}): EditionPublisher | null {
  const {edition,writers,owner,request,direct} = input;
  if (!writers.length || (writers.length > 1 && !owner)) return null;
  const rows = db.query<{version:string;item:string;writer:number|null;source:string;independent:number;parent:number|null},[number]>(`
    SELECT m.version_id AS version,m.kind || ':' || m.book_id AS item,
      CASE WHEN MIN(s.acquisition_id IS a.id) THEN j.id END AS writer,
      a.id AS source,a.authority IN ('independent','both') AS independent,CASE WHEN j.type='acquire' THEN j.id ELSE h.previous_job_id END AS parent
    FROM manifestation_keys m
    JOIN lifecycle_versions v ON v.id=m.version_id AND v.file_manifest=${fileManifest}
    JOIN assets b ON b.manifestation_id=m.id
    LEFT JOIN asset_file_keys f ON f.asset_id=b.id
    LEFT JOIN lifecycle_version_files vf ON vf.version_id=m.version_id AND vf.item_id=m.kind || ':' || m.book_id
      AND vf.file_id=f.inventory_id
    LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    JOIN lifecycle_contributions x ON x.id=b.contribution_id JOIN jobs j ON j.id=x.job_id
    JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id AND (j.acquisition_id=a.id OR
      (j.type='acquire' AND j.acquisition_id=v.coordinator_id AND x.version_id=v.id AND x.position=b.sequence_in_manifestation))
      AND a.id='book:' || b.source_release_id
    LEFT JOIN lifecycle_job_handoffs h ON h.job_id=j.id AND h.item_id=m.kind || ':' || m.book_id
    WHERE m.id=? AND a.reservation_manifest=${reservationManifest}
    GROUP BY b.id ORDER BY MIN(vf.sequence),b.id`).all(edition);
  const first = rows[0];
  if (!first || rows.length !== writers.length || rows.some((row,i) => row.writer !== writers[i])) return null;
  const {version,item,source} = first;
  if (direct === "report") return writers.length === 1 ? {version,item,acquisition:source} : null;
  if (direct === "manual") return writers.length === 1 && !request && !first.parent && first.independent
    ? {version,item,acquisition:source} : null;
  // Handing off a choice releases its reservation, not its membership.
  const discovery = `SELECT a.id,j.id AS job FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=a.id AND i.item_id=?2
    WHERE j.type='acquire' AND a.id='discovery:' || j.id AND a.authority<>'unknown'
      AND a.status<>'cancelled' AND a.reservation_manifest=${reservationManifest}`;
  const selected = db.query<{id:string;job:number},[string,string]>(`${discovery}
    AND a.id=(SELECT coordinator_id FROM lifecycle_versions WHERE id=?1)`).get(version,item);
  if (!selected || (owner && selected.job !== owner) || (request && selected.job !== request)) return null;
  // Returning demand can replace an individual writer. Only the recorded
  // recovery coordinator for this exact ordered choice can supply that part.
  if (rows.some(row => row.parent !== selected.job)) {
    if (!owner) return null;
    const replacement = db.query<{job:number},[string,string,number]>(`${discovery}
      AND j.id=(SELECT r.coordinator_job_id FROM lifecycle_choice_recovery r
        JOIN lifecycle_choices c ON c.id=r.choice_id WHERE c.version_id=?1 AND c.owner_job_id=?3)`)
      .get(version,item,owner);
    if (!replacement || rows.some(row => row.parent !== selected.job && row.parent !== replacement.job)) return null;
  }
  return {version,item,acquisition:selected.id};
}

// The old worker dispatched an import child; newer downloads publish directly.
// Neither a release nor its acquisition uniquely identifies the publishing job.
const bookOutputJoin = `
  FROM jobs j JOIN lifecycle_contributions d ON d.job_id=j.id
  JOIN assets a ON a.book_id=j.book_id AND d.acquisition_id='book:' || a.source_release_id
  JOIN book_offers b ON b.id=a.source_release_id AND b.book_id=j.book_id
  JOIN manifestation_keys m ON m.id=a.manifestation_id AND m.book_id=b.book_id AND m.kind=b.media_type
  JOIN lifecycle_acquisition_items i ON i.acquisition_id=d.acquisition_id AND i.item_id=m.kind || ':' || m.book_id
  WHERE ((j.type IN ('import','download') AND j.release_id=b.id AND j.acquisition_id=d.acquisition_id)
    OR (j.type='acquire' AND j.acquisition_id='discovery:' || j.id))`;

export function recordBookOutput(db: Database, jobId: number, assetId: number, part:number) {
  if (!db.inTransaction) throw new Error("Book output requires an asset transaction");
  const current = db.query<Parameters<typeof requireDestination>[1] & {edition:number;position:number},[number,number,number]>(
    `SELECT j.id,j.type,j.book_id,j.release_id,j.payload_json,a.manifestation_id AS edition,
      a.sequence_in_manifestation AS position ${bookOutputJoin} AND j.id=? AND a.id=? AND d.part=?`).get(jobId,assetId,part);
  if (!current) throw new Error("Book output does not match its producer or destination");
  const grant = requireDestination(db,current,part);
  if (grant.manifestationId !== null &&
      (current.edition !== grant.manifestationId || current.position !== grant.sequenceInManifestation))
    throw new Error("Book output changed destination");
  if (!db.run("UPDATE assets SET contribution_id=? WHERE id=? AND contribution_id IS NULL",
      [grant.contributionId,assetId]).changes) throw Error("Output already assigned");
  return grant.contributionId;
}

export function bookOutput(db: Database, jobId: number, part:number) {
  return db.query<Selectable<DB["assets"]>,[number,number]>(`
    SELECT a.* ${bookOutputJoin} AND j.id=?1 AND a.contribution_id=d.id AND d.part=?2`).get(jobId,part);
}

export function bookProducer(db: Database, assetId: number) {
  return db.query<{id:number},[number]>(`
    SELECT j.id ${bookOutputJoin} AND a.id=?1 AND a.contribution_id=d.id`).get(assetId)?.id ?? null;
}
