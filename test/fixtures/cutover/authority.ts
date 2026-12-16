import type { Database } from "bun:sqlite";
import { reservationManifest } from "@podible/lifecycle/store";
import { reservation } from "../../../src/db/lifecycle/discovery";

// Only during conversion. Old download jobs without an explicit requirement
// may be manual, or may predate the flag. Neither proves permission to pause.
export function importAuthority(db: Database) {
  if (!db.inTransaction) throw new Error("Expected authority conversion transaction");
  db.exec(`
    INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'imported-request',id,created_at FROM lifecycle_demands;
    UPDATE lifecycle_acquisitions AS a SET
      reservation_manifest=${reservationManifest}, authority=CASE
        WHEN a.id IN (SELECT 'movie:' || id FROM movie_acquisitions UNION ALL SELECT 'tv:' || id FROM tv_acquisitions)
          OR EXISTS(SELECT 1 FROM jobs j WHERE j.acquisition_id=a.id AND j.type='item_lifecycle')
        THEN 'request'
        WHEN EXISTS(SELECT 1 FROM jobs j WHERE j.acquisition_id=a.id AND j.type='download')
          AND NOT EXISTS(SELECT 1 FROM jobs j LEFT JOIN releases b ON b.id=j.release_id
            WHERE j.acquisition_id=a.id AND j.type='download' AND (
              'book:' || b.id IS NOT a.id OR b.book_id IS NOT j.book_id OR
              json_type(CASE WHEN json_valid(j.payload_json) THEN j.payload_json END,'$.requiresDemand') IS NOT 'true'))
        THEN 'request'
        ELSE 'unknown' END
    WHERE a.reservation_manifest IS NULL;

    -- The previous worker recorded batch coverage independently. Do not
    -- certify a partial reservation by snapshotting only surviving members.
    UPDATE lifecycle_acquisitions AS a SET reservation_manifest=NULL FROM releases b
      WHERE a.id='book:' || b.id AND a.reservation_manifest IS NOT json_array(b.media_type || ':' || b.book_id);
    UPDATE lifecycle_acquisitions AS a SET reservation_manifest=NULL FROM movie_acquisitions k
      WHERE a.id='movie:' || k.id AND a.reservation_manifest IS NOT json_array('movie:' || k.target_id);
    UPDATE lifecycle_acquisitions AS a SET reservation_manifest=NULL FROM tv_acquisitions k
      WHERE a.id='tv:' || k.id AND a.reservation_manifest IS NOT (
        SELECT json_group_array(member ORDER BY member) FROM (
          SELECT DISTINCT 'tv:' || k.target_id || ':' || ep.value AS member
            FROM json_each(CASE WHEN json_valid(k.decision_json) THEN k.decision_json END,'$.batchEpisodeIds') ep
            WHERE ep.type='integer'
        )
      );

  `);
  const update = db.query("UPDATE lifecycle_acquisitions SET authority=? WHERE id=?");
  const searches = db.query<Parameters<typeof reservation>[0],[]>(`SELECT id,book_id,payload_json FROM jobs
    WHERE type='acquire' AND acquisition_id='discovery:' || id AND book_id IS NOT NULL`);
  for (const job of searches.iterate()) {
    const attempt = reservation(job);
    update.run(attempt.authority,attempt.id);
  }
}
