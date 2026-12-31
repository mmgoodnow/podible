import type { Database } from "bun:sqlite";
import { sql, typedGet, typedIterate } from "@podible/database";
import type { EngineRow } from "@podible/lifecycle/engine-journal";
import { currentWork } from "@podible/lifecycle/engine-decision";
import { checkpointSchema, engineWorkSchema, rememberEvidence, restoreWork, writeCheckpoint } from "@podible/lifecycle/engine-work";
import { restore } from "../../runtime/lifecycle-replay";
import type { Session } from "../../runtime/lifecycle-session";

// Old installations have no current acquisition facts. Fold committed
// changes once while upgrading. An undecided receipt stays undecided.
export function installEngineWork(db:Database, revision:number) {
  if (!db.inTransaction) throw Error("Unfenced engine work upgrade");
  if (revision<66) db.exec(engineWorkSchema);
  db.exec(checkpointSchema);
  const owners=typedIterate(db,sql<{owner:string}>`SELECT DISTINCT acquisition_id AS owner
    FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL`);
  for (const {owner} of owners) {
    // A closed writer without verified playback has nothing to resume or
    // reuse. Keep its terminal cursor for cleanup. Ambiguous historical
    // activations must neither block startup nor create fresh authority.
    const closed=typedGet(db,sql<Pick<EngineRow,"turn"|"event"|"decision">>`SELECT e.turn,e.event,e.decision
      FROM lifecycle_acquisitions a JOIN operations o ON o.id='acquisition:'||a.id
      JOIN lifecycle_engine_events e ON e.acquisition_id=a.id
      WHERE a.id=${owner} AND a.status<>'open' AND o.status IN ('done','cancelled')
        AND NOT EXISTS (SELECT 1 FROM lifecycle_playback_records p WHERE p.publisher_id=a.id)
      ORDER BY e.turn DESC LIMIT 1`);
    if (closed?.decision) {
      const completed=currentWork(JSON.parse(closed.decision));
      if (!completed.intent) {
        if (revision<66) restoreWork(db,owner,closed.turn,JSON.parse(closed.event),completed,null,[]);
        continue;
      }
    }
    const rows=typedIterate(db,sql<EngineRow>`SELECT event_id,turn,at,event,facts,metainfo,decision
      FROM lifecycle_engine_events WHERE acquisition_id=${owner} ORDER BY turn`);
    let frame:Session|undefined, pending:EngineRow|undefined;
    for (const row of rows) {
      if (pending || row.turn!==(frame ? frame.turn+1 : 0)) throw Error("Incomplete engine journal");
      if (row.decision) frame=restore(owner,[row],frame);
      else pending=row;
    }
    const turn=pending?.turn ?? frame!.turn;
    const work=frame?.last ? currentWork(frame.last) : null;
    if (revision<66) restoreWork(db,owner,turn,pending ? JSON.parse(pending.event) : frame!.input.event,
      pending ? null : work,pending ? work : null,frame?.state.wakes ?? []);
    else if (!typedGet(db,sql`SELECT 1 FROM lifecycle_engine_work WHERE acquisition_id=${owner}
      AND turn=${turn} AND decided=${Number(!pending)} AND intent_id IS ${pending ? null : work?.intent ?? null}`))
      throw Error("Mismatched acquisition cursor");
    if (frame?.last) writeCheckpoint(db,owner,{...frame,last:frame.last});
    for (const row of typedIterate(db,sql<Pick<EngineRow,"event"|"facts"|"metainfo">>`
      SELECT event,facts,metainfo FROM lifecycle_engine_events WHERE acquisition_id=${owner}
      AND (facts IS NOT NULL OR metainfo IS NOT NULL) ORDER BY turn`))
      rememberEvidence(db,owner,JSON.parse(row.event),row.facts ? JSON.parse(row.facts) : undefined,row.metainfo ?? undefined);
  }
}
