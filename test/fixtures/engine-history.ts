import type { Database } from "bun:sqlite";
import type { EngineRow } from "@podible/lifecycle/engine-journal";

// Keep history access out of the production execution interface.
export function history(db:Database,owner:string,after=-1) {
  return db.query<EngineRow,[string,number]>(`SELECT event_id,turn,at,event,facts,metainfo,decision
    FROM lifecycle_engine_events WHERE acquisition_id=? AND turn>? ORDER BY turn`).all(owner,after);
}
