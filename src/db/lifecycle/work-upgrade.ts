import type { Database } from "bun:sqlite";
import { sql, typedIterate } from "@podible/database";
import type { Decision, Wake } from "@podible/engine/values/engine";
import { currentWork } from "@podible/lifecycle/engine-decision";
import { engineWorkSchema, restoreWork } from "@podible/lifecycle/engine-work";

// Prior installations have one action at the cursor, but may have armed
// several independent timers on earlier turns. Fold only committed wake
// changes. No engine input is evaluated and no action is dispatched here.
export function installEngineWork(db: Database) {
  if (!db.inTransaction) throw Error("Unfenced engine work upgrade");
  db.exec(engineWorkSchema);
  type Row = {owner:string; turn:number; event:string; decision:string|null};
  const rows=typedIterate(db,sql<Row>`
    SELECT acquisition_id AS owner,turn,event,decision FROM lifecycle_engine_events
    WHERE acquisition_id IS NOT NULL ORDER BY acquisition_id,turn`);
  const wakes=new Map<string,Wake>();
  let last:Row|undefined;
  let work:ReturnType<typeof currentWork>|null=null;
  function save(row:Row) {
    // A receipt awaiting its decision can still fence an earlier write.
    restoreWork(db,row.owner,row.turn,JSON.parse(row.event),
      row.decision ? work : null,row.decision ? null : work,[...wakes.values()]);
  }
  for (const row of rows) {
    if (last && last.owner!==row.owner) {
      save(last);
      last=undefined;
      work=null;
      wakes.clear();
    }
    if (row.turn!==(last ? last.turn+1 : 0) || (last && !last.decision))
      throw Error("Incomplete engine journal");
    if (row.decision) {
      const decision:Decision=JSON.parse(row.decision);
      for (const change of decision.changes) if (change.kind==="cancel-wake") wakes.delete(change.id);
      for (const wake of decision.wakes) wakes.set(wake.id,wake);
      work=currentWork(decision);
    }
    last=row;
  }
  if (last) save(last);
}
