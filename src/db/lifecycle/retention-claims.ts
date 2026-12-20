import { typedGet, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { RetentionClaims } from "@podible/engine/retention";
import { executionJoin, liveExecution } from "../execution-link";

// The catalog defines the removal boundary. The same check runs in the
// preview snapshot and inside the transaction fencing each destructive step.
export function retentionClaims(db: Database, scope: { movie: number } | { series: number }): RetentionClaims {
  const movie = "movie" in scope;
  const kind = movie ? "movie" : "tv";
  const id = movie ? scope.movie : scope.series;

  const targets = movie ? sql`SELECT ${id} AS id` : sql`SELECT id FROM tv_target_keys WHERE entry_id=${id}`;
  // A search can own the work before it knows which items a pack covers.
  // Conversely an item can be reserved without any catalog attempt key.
  const sources = sql`
    items AS (SELECT id FROM lifecycle_items WHERE ${movie ? sql`id='movie:' || ${id}` : sql`work_id='tv:' || ${id}`}),
    owners AS (
      SELECT acquisition_id AS id FROM lifecycle_acquisition_items WHERE reserved=1 AND item_id IN items
      UNION SELECT ${kind + ":"} || id FROM ${sql.table(kind + "_attempt_keys")} WHERE target_id IN targets
    ),
    attempts AS (
      SELECT k.id,a.finished_at,j.id AS job_id FROM owners k
      LEFT JOIN lifecycle_acquisitions a USING(id)
      LEFT JOIN jobs j ON j.acquisition_id=k.id
    ),
    pending AS (
      SELECT 1 FROM lifecycle_publications WHERE item_id IN items AND status='staged'
      UNION ALL SELECT 1 FROM lifecycle_publication_intents WHERE scope IN (SELECT ${kind + ":"} || id FROM targets)
    )`;

  // A failed job can leave an attempt open for retry. The execution, not
  // the attempt timestamp, decides whether a linked job can still write.
  // Unowned open attempts and broken execution links fail closed.
  const live = liveExecution(db);
  const row = typedGet(db, sql<{ active: number; publishing: number; writer: number }>`
    WITH targets AS (${targets}), ${sources},
    conflicts AS (
      SELECT DISTINCT a.id FROM attempts a LEFT JOIN jobs j ON j.id=a.job_id
      ${sql.raw(executionJoin)}
      WHERE CASE WHEN a.job_id IS NULL THEN a.finished_at IS NULL ELSE (${sql.raw(live)}) IS NOT 0 END
      LIMIT 101
    )
    SELECT count(*) AS active, EXISTS(SELECT 1 FROM pending) AS publishing,
      EXISTS(SELECT 1 FROM jobs j ${sql.raw(executionJoin)}
        WHERE j.type IN ('full_library_refresh','reconcile','import',${kind + "_reconcile"})
          AND (${sql.raw(live)}) IS NOT 0) AS writer FROM conflicts`)!;
  if (row.active > 100) throw new Error("Retention acquisition conflicts exceed inspection budget");
  return { activeAcquisitions: row.active, publishing: !!row.publishing, libraryWriter: !!row.writer };
}
