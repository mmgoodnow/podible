import { typedGet, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { RetentionClaims } from "@podible/engine/retention";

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
    pending AS (
      SELECT 1 FROM lifecycle_publications WHERE item_id IN items AND status='staged'
      UNION ALL SELECT 1 FROM lifecycle_publication_intents WHERE scope IN (SELECT ${kind + ":"} || id FROM targets)
    )`;

  // A historical receipt can coexist with a direct acquisition, whose
  // lease can outlive the attempt's finish time. Check both independently.
  // Missing authority on an open attempt still blocks removal.
  const row = typedGet(db, sql<{ active: number; publishing: number; writer: number }>`
    WITH targets AS (${targets}), ${sources},
    conflicts AS (
      SELECT DISTINCT k.id FROM owners k
      LEFT JOIN lifecycle_acquisitions a ON a.id=k.id
      LEFT JOIN operation_receipts j ON j.acquisition_id=k.id
      LEFT JOIN operations direct ON direct.id='acquisition:'||k.id
      WHERE (j.id IS NULL AND direct.id IS NULL AND (a.finished_at IS NULL OR
           EXISTS (SELECT 1 FROM lifecycle_versions WHERE acquisition_id=k.id) OR
           EXISTS (SELECT 1 FROM lifecycle_version_origins WHERE acquisition_id=k.id)))
         OR j.status IN ('ready','running','waiting')
         OR (direct.id IS NOT NULL AND (
           direct.status IN ('ready','running','waiting') OR direct.kind IS NOT 'acquisition'
           OR direct.stage IS NOT 'run' OR (direct.input_json->>'$.acquisitionId') IS NOT k.id))
      LIMIT 101
    )
    SELECT count(*) AS active, EXISTS(SELECT 1 FROM pending) AS publishing,
      EXISTS(SELECT 1 FROM operation_receipts j
        WHERE j.type IN ('full_library_refresh','reconcile','import','local_files',${kind + "_reconcile"})
          AND (j.status IN ('ready','running','waiting')) IS NOT 0) AS writer FROM conflicts`)!;
  if (row.active > 100) throw new Error("Retention acquisition conflicts exceed inspection budget");
  return { activeAcquisitions: row.active, publishing: !!row.publishing, libraryWriter: !!row.writer };
}
