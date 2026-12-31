import type { Database } from "bun:sqlite";
import type { EngineRow } from "@podible/lifecycle/engine-commit";
import { observeEngine } from "@podible/lifecycle/engine-trace";

// Replay tests span worker processes, deliberate transaction rollbacks and
// SIGKILL. Record on the fixture connection so the observations committed by
// a child are available to its parent. Only throwaway test databases have
// this table. There are no links from application tables to the recorder.
export function traceFixture(db:Database) {
  db.exec(`CREATE TABLE IF NOT EXISTS engine_trace (
    id INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
    at TEXT NOT NULL, event TEXT NOT NULL, state TEXT, decision TEXT,
    facts TEXT, metainfo BLOB, acquisition_id TEXT, turn INTEGER,
    source_job_id INTEGER, target TEXT, UNIQUE(acquisition_id,turn)) STRICT`);
  observeEngine(db,entry=>{
    if (entry.kind==="forget") {
      db.run("DELETE FROM engine_trace WHERE acquisition_id IN (SELECT value FROM json_each(?))",[JSON.stringify(entry.owners)]);
    } else if (entry.kind==="input") {
      const {input,origin,turn}=entry;
      db.run(`INSERT INTO engine_trace
        (event_id,at,event,source_job_id,target,acquisition_id,turn,facts,metainfo,state)
        VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING`,
        [input.id,input.at,JSON.stringify(input.event),origin.sourceJobId ?? null,origin.target ?? null,
          turn?.acquisitionId ?? null,turn?.turn ?? null,turn?.facts ? JSON.stringify(turn.facts) : null,
          turn?.metainfo ?? origin.metainfo ?? null,origin.state ? JSON.stringify(origin.state) : null]);
    } else {
      const {input,decision,facts}=entry;
      // Acquisition replay stores only externally observed differences from
      // the preceding turn. Standalone decisions are replayed independently.
      const patch:{demands?:typeof facts.demands; audience?:typeof facts.demands; lostLocal?:string[]}={};
      if (input.event.kind==="receipt" && input.event.receipt.result.kind==="publication") {
        if (facts.importGrant) patch.audience=facts.demands;
        else patch.demands=facts.demands;
        const present=new Set(facts.local?.map(l=>l.revision));
        const lost=facts.versions.flatMap(v=>v.status==="private" && v.reusedFrom &&
          !present.has(v.reusedFrom.revision) ? [v.reusedFrom.revision] : []);
        if (lost.length) patch.lostLocal=lost;
      }
      db.run(`UPDATE engine_trace SET decision=?, state=CASE WHEN acquisition_id IS NULL THEN ? END,
        facts=CASE WHEN ? THEN json_patch(coalesce(facts,'{}'),?) ELSE facts END WHERE event_id=?`,
        [JSON.stringify(decision),JSON.stringify(facts),Object.keys(patch).length,JSON.stringify(patch),input.id]);
    }
  });
  return db;
}

export function history(db:Database,owner:string,after=-1) {
  return db.query<EngineRow,[string,number]>(`SELECT event_id,turn,at,event,facts,metainfo,decision
    FROM engine_trace WHERE acquisition_id=? AND turn>? ORDER BY turn`).all(owner,after);
}
