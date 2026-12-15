import type { Database } from "bun:sqlite";
import type { RetentionClaims } from "@podible/engine/retention";
import { executionJoin, liveExecution } from "../execution-link";
import { usesLifecycle } from "./installation";

// The catalog defines the removal boundary. The same check runs in the
// preview snapshot and inside the transaction fencing each destructive step.
export function retentionClaims(db: Database, scope: { movie: number } | { series: number }): RetentionClaims {
  const movie = "movie" in scope;
  const kind = movie ? "movie" : "tv";
  const id = movie ? scope.movie : scope.series;
  const shared = usesLifecycle(db);
  const targets = movie ? "SELECT ?1 AS id" : `SELECT id FROM ${shared ? "tv_target_keys" : "tv_targets"} WHERE entry_id=?1`;
  // A search can own the work before it knows which items a pack covers.
  // Conversely an item can be reserved without any catalog attempt key.
  const sources = shared ? `
    items AS (SELECT id FROM lifecycle_items WHERE ${movie ? "id='movie:' || ?1" : "work_id='tv:' || ?1"}),
    owners AS (
      SELECT acquisition_id AS id FROM lifecycle_acquisition_items WHERE reserved=1 AND item_id IN items
      UNION SELECT '${kind}:' || id FROM ${kind}_attempt_keys WHERE target_id IN targets
    ),
    attempts AS (
      SELECT k.id,a.finished_at,j.id AS job_id FROM owners k
      LEFT JOIN lifecycle_acquisitions a USING(id)
      LEFT JOIN jobs j ON j.acquisition_id=k.id
    ),
    pending AS (
      SELECT 1 FROM lifecycle_publications WHERE item_id IN items AND status='staged'
      UNION ALL SELECT 1 FROM lifecycle_publication_intents WHERE scope IN (SELECT '${kind}:' || id FROM targets)
    )` : `
    attempts AS (SELECT id,finished_at,job_id FROM ${kind}_acquisitions WHERE target_id IN targets),
    pending AS (SELECT 1 FROM ${kind}_publications WHERE target_id IN targets)`;

  // A failed job can leave an attempt open for retry. The execution, not
  // the attempt timestamp, decides whether a linked job can still write.
  // Unowned open attempts and broken execution links fail closed.
  const live = liveExecution(db);
  const row = db.query<{ active: number; publishing: number; writer: number }, [number]>(`
    WITH targets AS (${targets}), ${sources},
    conflicts AS (
      SELECT DISTINCT a.id FROM attempts a LEFT JOIN jobs j ON j.id=a.job_id
      ${executionJoin}
      WHERE CASE WHEN a.job_id IS NULL THEN a.finished_at IS NULL ELSE (${live}) IS NOT 0 END
      LIMIT 101
    )
    SELECT count(*) AS active, EXISTS(SELECT 1 FROM pending) AS publishing,
      EXISTS(SELECT 1 FROM jobs j ${executionJoin}
        WHERE j.type IN ('full_library_refresh','reconcile','import','${kind}_reconcile')
          AND (${live}) IS NOT 0) AS writer FROM conflicts`).get(id)!;
  if (row.active > 100) throw new Error("Retention acquisition conflicts exceed inspection budget");
  return { activeAcquisitions: row.active, publishing: !!row.publishing, libraryWriter: !!row.writer };
}
