import type { Database } from "bun:sqlite";
import { reservationManifest } from "@podible/lifecycle/store";
import { reservation } from "./discovery";

// Only during conversion. Old download jobs without an explicit requirement
// may be manual, or may predate the flag. Neither proves permission to pause.
export function importAuthority(db:Database, source:"catalog"|"shared") {
  if (!db.inTransaction) throw new Error("Expected authority conversion transaction");
  const movies = source === "catalog" ? "movie_acquisitions" : "movie_attempt_keys";
  const tv = source === "catalog" ? "tv_acquisitions" : "tv_attempt_keys";
  const books = source === "catalog" ? "releases" : "book_offers";
  if (source === "catalog") {
    // Both offline paths still have the original request roster for parity.
    db.exec(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'imported-request',id,created_at FROM lifecycle_demands`);
  } else {
    // A previous import had no membership events. Movie and book keys
    // independently identify the complete scope. A series key does not.
    db.exec(`
      WITH expected(id,item) AS (
        SELECT 'movie:' || id,'movie:' || target_id FROM movie_request_keys
        UNION ALL SELECT 'book:' || k.id,i.id FROM book_request_keys k JOIN lifecycle_items i ON i.work_id='book:' || k.book_id
        UNION ALL SELECT 'library:' || b.id,i.id FROM books b JOIN lifecycle_items i ON i.work_id='book:' || b.id
      )
      INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        SELECT x.item,'imported-request',x.id,r.created_at FROM expected x JOIN lifecycle_requests r USING(id)
        WHERE NOT EXISTS (SELECT 1 FROM lifecycle_events e WHERE e.item_id=x.item
          AND e.reference=x.id AND e.event IN ('requested','extended','imported-request'));
      INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
        SELECT i.item_id,'unconfirmed-scope',r.id,r.created_at FROM tv_request_keys k
        JOIN lifecycle_requests r ON r.id='tv:' || k.id JOIN lifecycle_tv_items i ON i.target_id=k.target_id
        WHERE r.withdrawn_at IS NULL AND NOT EXISTS (
          SELECT 1 FROM lifecycle_events e WHERE e.reference=r.id AND e.event IN ('requested','imported-request'))
          AND NOT EXISTS (SELECT 1 FROM lifecycle_request_items m WHERE m.id=r.id AND m.item_id=i.item_id);
    `);
  }
  db.exec(`
    UPDATE lifecycle_acquisitions AS a SET
      reservation_manifest=${reservationManifest}, authority=CASE
        WHEN a.id IN (SELECT 'movie:' || id FROM ${movies} UNION ALL SELECT 'tv:' || id FROM ${tv})
          OR EXISTS(SELECT 1 FROM jobs j WHERE j.acquisition_id=a.id AND j.type='item_lifecycle')
        THEN 'request'
        WHEN EXISTS(SELECT 1 FROM jobs j WHERE j.acquisition_id=a.id AND j.type='download')
          AND NOT EXISTS(SELECT 1 FROM jobs j LEFT JOIN ${books} b ON b.id=j.release_id
            WHERE j.acquisition_id=a.id AND j.type='download' AND (
              'book:' || b.id IS NOT a.id OR b.book_id IS NOT j.book_id OR
              json_type(CASE WHEN json_valid(j.payload_json) THEN j.payload_json END,'$.requiresDemand') IS NOT 'true'))
        THEN 'request'
        ELSE 'unknown' END
    WHERE a.reservation_manifest IS NULL;

    -- The previous worker recorded batch coverage independently. Do not
    -- certify a partial reservation by snapshotting only surviving members.
    UPDATE lifecycle_acquisitions AS a SET reservation_manifest=NULL FROM ${books} b
      WHERE a.id='book:' || b.id AND a.reservation_manifest IS NOT json_array(b.media_type || ':' || b.book_id);
    UPDATE lifecycle_acquisitions AS a SET reservation_manifest=NULL FROM ${movies} k
      WHERE a.id='movie:' || k.id AND a.reservation_manifest IS NOT json_array('movie:' || k.target_id);
    UPDATE lifecycle_acquisitions AS a SET reservation_manifest=NULL FROM ${tv} k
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
