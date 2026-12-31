import { expect, setSystemTime, test } from "bun:test";
import { step } from "@podible/engine/step";
import { forgetExecution } from "@podible/lifecycle/engine-commit";
import { acquisitionStore, decide } from "@podible/lifecycle/engine-decision";
import { openDatabase } from "../../src/db";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { receive } from "../../src/runtime/lifecycle-session";
import { restore } from "../../src/runtime/lifecycle-replay";
import { fixture } from "../fixtures/audio-editions";
import { history } from "../fixtures/engine-history";
import { previousDatabase } from "../fixtures/operation-upgrade";

test("a long book download resumes from bounded current facts with identical decisions and no historical replies",async()=>{
  const f=await fixture();
  try {
    const {jobId}=await f.queue("narrated");
    await f.observing(jobId!);
    const owner=f.source(jobId!);
    const store=acquisitionStore(f.db,owner);
    const counts=()=>f.db.query(`SELECT
      (SELECT count(*) FROM lifecycle_engine_checkpoints) AS checkpoints,
      (SELECT count(*) FROM lifecycle_engine_pending) AS pending,
      (SELECT count(*) FROM lifecycle_engine_receipts) AS receipts,
      (SELECT count(*) FROM lifecycle_engine_targets) AS targets`).get();
    const original=counts();
    const before=store.current()!;
    const record=f.torrentClient.records.get(f.hash("reading"))!;
    for (let poll=1;poll<=150;poll++) {
      record.snapshot.bytesDone=poll;
      setSystemTime(f.op(jobId!).due_ms+1);
      record.snapshot.observedAt=new Date().toISOString();
      await f.tick();
    }
    const saved=store.current()!;
    expect(counts()).toEqual(original);
    expect(f.db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_engine_events'").get()).toBeNull();
    expect(saved.turn).toBe(before.turn+300);
    expect(saved.state.intents).toEqual([]);
    expect(saved.state.receipts).toEqual([]);
    expect(saved.state.transfers[0]!.progress?.lastBytes).toBe(150);
    expect(JSON.stringify(saved).length).toBeLessThan(JSON.stringify(before).length+500);
    const {descriptors,...replayed}=restore(owner,history(f.db,owner));
    expect(replayed).toEqual(saved);
    expect(store.descriptors()).toEqual(descriptors);
    const wake=saved.state.wakes[0]!;
    const due={id:"test-wake",at:wake.at,event:{kind:"due" as const,wake}};
    const decision=step(saved.state,due);
    expect(decision).toEqual(step(replayed.state,due));
    expect(decision.effects[0]?.action.kind).toBe("observe-transfer");
    expect(step(saved.state,saved.input).reasons[0]?.reason).toBe("stale");

    // The real worker must finish even if its diagnostic recorder disappears.
    f.db.exec("DROP TABLE engine_trace");
    for (const delta of [-1,1]) {
      expect(()=>f.db.transaction(()=>{
        f.db.run("UPDATE lifecycle_engine_work SET turn=turn+? WHERE acquisition_id=?",[delta,owner]);
        forgetExecution(f.db,[owner]);
      })()).toThrow("Unresolved acquisition");
    }
    // Open a new worker connection without registering a diagnostic observer.
    using restarted=openDatabase(f.db.filename);
    expect(acquisitionStore(restarted,owner).current()).toEqual(saved);
    await f.complete("reading");
    setSystemTime(f.op(jobId!).due_ms+1);
    using ports=f.io.ports();
    const run=operationDispatcher({db:restarted,getSettings:()=>f.repo.settings.ensureSettings()});
    await run();
    expect(f.op(jobId!).status).toBe("done");
    expect((await f.status("narrated")).status).toBe("ready");
    expect(f.torrentClient.adds).toHaveLength(1);
    expect(f.io.searches).toBe(1);
  } finally { await f.close(); }
},30_000);

test("upgrading current work preserves the verified half of a book and fails closed on missing checkpoint facts",async()=>{
  const f=await fixture();
  try {
    const {jobId}=await f.queue("dramatized");
    await f.observing(jobId!);
    await f.complete("drama1");
    await f.until(()=>f.inspected(jobId!,"drama1"));
    const owner=f.source(jobId!);
    const prior=acquisitionStore(f.db,owner);
    const path=f.db.filename+".previous";
    previousDatabase(f.db,path,66).close();
    using db=openDatabase(path);
    const store=acquisitionStore(db,owner);
    expect(store.current()).toEqual(prior.current());
    expect(store.descriptors()).toEqual(prior.descriptors());
    expect(store.current()!.state.inspections).toHaveLength(1);
    expect(()=>db.transaction(()=>{
      db.run("DELETE FROM lifecycle_engine_facts WHERE acquisition_id=? AND field='transfers'",[owner]);
      store.current();
    })()).toThrow("Incomplete acquisition facts");
    expect(()=>db.transaction(()=>{
      db.run("UPDATE lifecycle_engine_checkpoints SET turn=turn-1 WHERE acquisition_id=?",[owner]);
      store.current();
    })()).toThrow("Missing current acquisition checkpoint");
    expect(store.current()).toEqual(prior.current());
  } finally { await f.close(); }
},20_000);


test("an interrupted checkpoint rolls back the decision and resumes the one pending input",async()=>{
  const f=await fixture();
  try {
    const {jobId}=await f.queue("narrated");
    await f.observing(jobId!);
    const owner=f.source(jobId!);
    const store=acquisitionStore(f.db,owner);
    const before=store.current()!;
    const wake=before.state.wakes[0]!;
    setSystemTime(Date.parse(wake.at)+1);
    f.db.transaction(()=>store.append(before.turn+1,{kind:"due",wake}))();
    const row=store.pending()!;
    const frame=receive(owner,row,{...before,descriptors:store.descriptors()});
    expect(()=>f.db.transaction(()=>{
      decide(f.db,frame.state,frame.input,(_decision,_next,commit)=>{
        store.checkpoint(commit,frame.setup,frame.discovery,before);
        expect(store.current()!.turn).toBe(before.turn+1);
        throw Error("Lost transaction");
      },{pending:true});
    })()).toThrow("Lost transaction");
    expect(store.current()).toEqual(before);
    expect(store.pending()).toEqual(row);
    await f.complete("reading");
    await f.published("narrated",jobId!);
    expect(store.pending()).toBeFalsy();
    expect(f.torrentClient.adds).toHaveLength(1);
    expect(f.io.searches).toBe(1);
  } finally { await f.close(); }
},20_000);
