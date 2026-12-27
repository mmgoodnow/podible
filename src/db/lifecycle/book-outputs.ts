import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { Selectable } from "@podible/database";
import type { DB } from "@podible/database/schema";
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
  if (!writers.length || (writers.length > 1 && !owner) ||
      (owner != null && writers.some(writer => writer !== owner))) return null;
  const rows = typedAll(db, sql<{version:string;item:string;writer:number|null;source:string;independent:number;parent:number|null}>`
    SELECT m.version_id AS version,m.kind || ':' || m.book_id AS item,
      CASE WHEN MIN(s.acquisition_id IS r.acquisition_id AND s.part IS r.part) THEN j.id END AS writer,
      a.id AS source,r.authority IN ('independent','both') AS independent,CASE WHEN j.type='acquire' THEN j.id ELSE h.previous_job_id END AS parent
    FROM manifestation_keys m
    JOIN lifecycle_versions v ON v.id=m.version_id AND v.file_manifest=${sql.raw(fileManifest)}
    JOIN assets b ON b.manifestation_id=m.id
    LEFT JOIN asset_file_keys f ON f.asset_id=b.id
    LEFT JOIN lifecycle_version_files vf ON vf.version_id=m.version_id AND vf.item_id=m.kind || ':' || m.book_id
      AND vf.file_id=f.inventory_id
    LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
    JOIN lifecycle_contributions x ON x.id=b.contribution_id JOIN operation_receipts j ON j.id=x.job_id
    JOIN lifecycle_release_sources r ON r.release_id=x.release_id AND r.acquisition_id=x.acquisition_id
      AND r.release_id='book:' || b.source_release_id
    JOIN lifecycle_acquisitions a ON a.id=x.acquisition_id AND (
      (j.type IN ('import','download') AND j.acquisition_id=a.id AND j.release_id=b.source_release_id) OR
      (j.type='acquire' AND j.acquisition_id=v.coordinator_id AND x.version_id=v.id AND x.position=b.sequence_in_manifestation))
    LEFT JOIN lifecycle_job_handoffs h ON h.job_id=j.id AND h.item_id=m.kind || ':' || m.book_id
    WHERE m.id=${edition} AND a.reservation_manifest=${sql.raw(reservationManifest)}
    GROUP BY b.id ORDER BY MIN(vf.sequence),b.id`);
  const first = rows[0];
  if (!first || rows.length !== writers.length || rows.some((row,i) => row.writer !== writers[i])) return null;
  const {version,item,source} = first;
  if (direct === "report") return writers.length === 1 ? {version,item,acquisition:source} : null;
  if (direct === "manual") return writers.length === 1 && !request && !first.parent && first.independent
    ? {version,item,acquisition:source} : null;
  // Handing off a choice releases its reservation, not its membership.
  const discovery = sql`SELECT a.id,j.id AS job FROM operation_receipts j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=a.id AND i.item_id=${item}
    WHERE j.type='acquire' AND a.id='discovery:' || j.id AND a.authority<>'unknown'
      AND a.status<>'cancelled' AND a.reservation_manifest=${sql.raw(reservationManifest)}`;
  const selected = typedGet(db, sql<{id:string;job:number}>`${discovery}
    AND a.id=(SELECT coordinator_id FROM lifecycle_versions WHERE id=${version})`);
  if (!selected || (owner && selected.job !== owner) || (request && selected.job !== request)) return null;
  if (rows.some(row => row.parent !== selected.job)) return null;
  return {version,item,acquisition:selected.id};
}

// The old worker dispatched an import child; newer downloads publish directly.
// Neither a release nor its acquisition uniquely identifies the publishing job.
const bookOutputJoin = `
  FROM operation_receipts j JOIN lifecycle_contributions d ON d.job_id=j.id
  JOIN lifecycle_release_sources r ON r.acquisition_id=d.acquisition_id AND r.release_id=d.release_id
  JOIN assets a ON a.book_id=j.book_id AND d.release_id='book:' || a.source_release_id
  JOIN book_offers b ON b.id=a.source_release_id AND b.book_id=j.book_id
  JOIN manifestation_keys m ON m.id=a.manifestation_id AND m.book_id=b.book_id AND m.kind=b.media_type
  JOIN lifecycle_acquisition_items i ON i.acquisition_id=d.acquisition_id AND i.item_id=m.kind || ':' || m.book_id
  WHERE ((j.type IN ('import','download') AND j.release_id=b.id AND j.acquisition_id=d.acquisition_id)
    OR (j.type='acquire' AND j.acquisition_id='discovery:' || j.id))`;

export function recordBookOutput(db: Database, jobId: number, assetId: number, part:number) {
  if (!db.inTransaction) throw new Error("Book output requires an asset transaction");
  const current = typedGet(db, sql<Parameters<typeof requireDestination>[1] & {edition:number;position:number}>`SELECT j.id,j.type,j.book_id,j.release_id,j.payload_json,a.manifestation_id AS edition,
      a.sequence_in_manifestation AS position ${sql.raw(bookOutputJoin)} AND j.id=${jobId} AND a.id=${assetId} AND d.part=${part}`);
  if (!current) throw new Error("Book output does not match its producer or destination");
  const grant = requireDestination(db,current,part);
  if (grant.manifestationId !== null &&
      (current.edition !== grant.manifestationId || current.position !== grant.sequenceInManifestation))
    throw new Error("Book output changed destination");
  if (!typedRun(db, dbSql.updateTable("assets").set({ contribution_id: grant.contributionId })
    .where("id", "=", assetId).where("contribution_id", "is", null)).changes) throw Error("Output already assigned");
  return grant.contributionId;
}

export function bookOutput(db: Database, jobId: number, part:number) {
  return typedGet(db, sql<Selectable<DB["assets"]>>`
    SELECT a.* ${sql.raw(bookOutputJoin)} AND j.id=${jobId} AND a.contribution_id=d.id AND d.part=${part}`);
}

export function bookProducer(db: Database, assetId: number) {
  return typedGet(db, sql<{id:number}>`
    SELECT j.id ${sql.raw(bookOutputJoin)} AND a.id=${assetId} AND a.contribution_id=d.id`)?.id ?? null;
}
