import type { Database } from "bun:sqlite";
import { sql, typedGet, typedIterate } from "@podible/database";
import { engineCommitSchema, restoreExecution, resumableTarget, type EngineRow } from "@podible/lifecycle/engine-commit";
import { rememberReading } from "@podible/lifecycle/engine-readings";
import { awaitingEffect } from "@podible/lifecycle/engine-decision";
import { restoreTarget } from "../../runtime/lifecycle-replay";

type EventRow = {event_id:string; at:string; event:string};
type Target = EventRow & {id:number; target:string; state:string; decision:string|null; descriptor:Uint8Array|null};

// The old event ID orders both source observations and accepted reports.
// Resume above all three high water marks, including pruned acquisitions.
export function retireEngineHistory(db:Database) {
  if (!db.inTransaction) throw Error("Unfenced engine storage upgrade");
  db.exec(`
    DROP INDEX lifecycle_engine_dispatch;
    DROP INDEX lifecycle_engine_neighbors;
    ALTER TABLE lifecycle_engine_deliveries RENAME TO prior_deliveries;
    ALTER TABLE lifecycle_engine_terms RENAME TO prior_terms;
    ALTER TABLE lifecycle_engine_readings RENAME TO prior_readings;
  `);
  db.exec(engineCommitSchema);
  const sequence=typedGet(db,sql<{value:number}>`SELECT max(
    coalesce((SELECT max(id) FROM lifecycle_engine_events),0),
    coalesce((SELECT max(sequence) FROM lifecycle_source_observations),0),
    coalesce((SELECT max(sequence) FROM lifecycle_reported_defects),0)) AS value`)!.value;
  const pending=typedIterate(db,sql<EngineRow & {acquisition_id:string;id:number}>`
    SELECT acquisition_id,turn,id,event_id,at,event,facts,metainfo,decision FROM lifecycle_engine_events
    WHERE acquisition_id IS NOT NULL AND decision IS NULL`);
  const receipts=typedIterate(db,sql<EventRow & {source_job_id:number}>`
    SELECT e.event_id,e.at,e.event,e.source_job_id FROM lifecycle_engine_events e
    JOIN operations o ON o.receipt=e.source_job_id WHERE e.target IS NULL AND e.decision IS NOT NULL`);
  restoreExecution(db,{sequence,pending,targets:currentTargets(db),receipts});
  if (typedGet(db,sql`SELECT 1 FROM lifecycle_engine_work w LEFT JOIN lifecycle_engine_pending p USING(acquisition_id)
    WHERE (w.decided=0 AND w.turn IS NOT p.turn) OR (w.decided=1 AND p.turn IS NOT NULL) LIMIT 1`))
    throw Error("Mismatched pending acquisition input");

  for (const r of typedIterate(db,sql<EventRow>`
    SELECT e.event_id,e.event,e.at FROM prior_readings r JOIN lifecycle_engine_events e USING(event_id)
    WHERE e.decision IS NOT NULL`))
    rememberReading(db,{id:r.event_id,at:r.at,event:JSON.parse(r.event)});
  db.exec(`DROP TABLE prior_readings; DROP TABLE prior_terms; DROP TABLE prior_deliveries;
    DROP TABLE lifecycle_engine_events;`);
}

function* currentTargets(db:Database) {
  // A descriptor may predate the current instruction. Carry it forward
  // once for an unfinished operation, without reissuing any action.
  const latest=typedIterate(db,sql<Target>`SELECT e.id,e.event_id,e.target,e.at,e.event,e.state,e.decision,
      (SELECT m.metainfo FROM lifecycle_engine_events m WHERE m.source_job_id IS NULL
        AND m.acquisition_id IS NULL AND m.target=e.target AND m.metainfo IS NOT NULL ORDER BY m.id DESC LIMIT 1) AS descriptor
    FROM lifecycle_engine_events e WHERE e.id IN (
      SELECT max(id) FROM lifecycle_engine_events WHERE source_job_id IS NULL AND acquisition_id IS NULL
        AND target IS NOT NULL GROUP BY target)`);
  for (const row of latest) {
    if (!resumableTarget(row.target)) continue;
    const last=row.decision ? JSON.parse(row.decision) : null;
    const state=restoreTarget(JSON.parse(row.state),last);
    if (row.target.startsWith("reuse:")) {
      if (!typedGet(db,sql`SELECT 1 FROM operations WHERE id=${row.target}
          AND status IN ('ready','waiting','running')`)) continue;
    } else if (last && !awaitingEffect(last) && !state.wakes.length) continue;
    yield {...row,state};
  }
}
