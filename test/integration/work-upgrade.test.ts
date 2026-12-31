import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { forgetExecution } from "@podible/lifecycle/engine-commit";
import { sql, typedGet } from "@podible/database";
import { openDatabase } from "../../src/db";
import { pendingWrite } from "../../src/db/lifecycle/reservations";
import { operations } from "../../src/runtime/persistence/operations";
import { fixture } from "../fixtures/audio-editions";
import { previousDatabase } from "../fixtures/operation-upgrade";

test("upgrading a two-part book keeps each outstanding transfer poll until its own cancellation",async()=>{
  const f=await fixture();
  try {
    const {jobId}=await f.queue("dramatized");
    await f.observing(jobId!);
    const owner=f.source(jobId!);
    const polls=(db:Database)=>db.query(`SELECT id,at,why,subject FROM lifecycle_engine_wakes
      WHERE acquisition_id=? ORDER BY id`).all(owner);
    for (const outstanding of [2,1]) {
      if (outstanding===1) {
        await f.complete("drama1");
        await f.until(()=>f.inspected(jobId!,"drama1"));
      }
      const expected=[...f.state(jobId!).wakes].sort((a,b)=>a.id<b.id ? -1 : a.id>b.id ? 1 : 0);
      expect(expected.filter(w=>w.why==="transfer-poll")).toHaveLength(outstanding);
      expect(polls(f.db)).toEqual(expected);
      const path=f.db.filename+"."+outstanding;
      previousDatabase(f.db,path,65).close();
      {
        using upgraded=openDatabase(path);
        expect(polls(upgraded)).toEqual(expected);
        // Once converted the scheduler can route completion without replay.
        expect(upgraded.query("SELECT name FROM sqlite_schema WHERE name IN ('lifecycle_engine_events','engine_trace')").all()).toEqual([]);
      }
      using reopened=openDatabase(path);
      const ops=operations(reopened);
      expect(ops.signalTransfers("torrent:"+f.hash("drama1"))).toBe(outstanding===2 ? 1 : 0);
      expect(ops.signalTransfers("torrent:"+f.hash("drama2"))).toBe(1);
    }
    expect(f.torrentClient.adds).toHaveLength(2);
  } finally { await f.close(); }
},20_000);

test("an undecided add receipt still protects its writer after an interrupted upgrade",async()=>{
  const f=await fixture();
  try {
    const {jobId}=await f.queue("narrated");
    await f.observing(jobId!);
    const owner=f.source(jobId!), path=f.db.filename+".receipt";
    {
      using old=previousDatabase(f.db,path,65);
      // Cut the actual writer's journal at receipt arrival, before the next decision.
      const {turn}=old.query<{turn:number},[string]>(`SELECT turn+1 AS turn FROM lifecycle_engine_events
        WHERE acquisition_id=? AND decision->>'$.effects[0].action.kind'='add'`).get(owner)!;
      old.run("DELETE FROM lifecycle_engine_events WHERE acquisition_id=? AND turn>?",[owner,turn]);
      expect(old.run(`UPDATE lifecycle_engine_events SET decision=NULL
        WHERE acquisition_id=? AND turn=? AND event->>'$.kind'='receipt'`,[owner,turn]).changes).toBe(1);
      old.exec(`CREATE TRIGGER interrupt_work BEFORE UPDATE ON lifecycle_installation
        BEGIN SELECT RAISE(ABORT,'Interrupted work upgrade'); END`);
    }
    expect(()=>openDatabase(path)).toThrow("Interrupted work upgrade");
    {
      using failed=new Database(path);
      expect(failed.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[65]]);
      expect(failed.query(`SELECT name FROM sqlite_schema WHERE name IN
        ('lifecycle_engine_work','lifecycle_engine_wakes')`).values()).toEqual([]);
      failed.exec("DROP TRIGGER interrupt_work");
    }
    using upgraded=openDatabase(path);
    expect(typedGet(upgraded,sql<{held:number;decided:number;action_kind:string|null}>`
      SELECT ${pendingWrite} AS held,e.decided,e.action_kind FROM lifecycle_acquisitions a
      JOIN lifecycle_engine_work e ON e.acquisition_id=a.id WHERE a.id=${owner}`))
      .toEqual({held:1,decided:0,action_kind:null});
    expect(()=>upgraded.transaction(()=>forgetExecution(upgraded,[owner]))()).toThrow("Unresolved acquisition effects");
  } finally { await f.close(); }
},20_000);
