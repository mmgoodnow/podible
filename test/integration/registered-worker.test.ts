import { expect, spyOn, test } from "bun:test";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { workerInvoker } from "../../src/worker/invoker";
import { albumOffers, albumRegistration } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { calls, external } from "../architecture/lifecycle-client";
import { scenario, requestAcrossFamilies } from "../architecture/lifecycle-library";

async function library(f:Awaited<ReturnType<typeof fixture>>) {
  const app = await scenario(f,"registered-worker",true);
  await app.present([
    {title:"Low Tide Reed M4B",path:"Low Tide Reed.m4b",media:"audio",file:"audio.m4b"},
    ...albumOffers.map(offer=>({...offer,media:"audio" as const,file:"audio.m4b"})),
  ]);
  await requestAcrossFamilies(app);
  const {db} = f;
  const rows = db.query<{id:string; work:string; family:string},[]>(`
    SELECT DISTINCT o.id,w.id AS work,w.family
    FROM operations o
    JOIN lifecycle_acquisition_items m ON o.id='acquisition:'||m.acquisition_id AND o.kind='acquisition'
    JOIN lifecycle_items i ON i.id=m.item_id JOIN lifecycle_works w ON w.id=i.work_id
    ORDER BY o.receipt`).all();
  expect(rows).toHaveLength(5);
  const host = {...f.context,lifecycleReaders:[albumRegistration],downloadNetworkAvailable:async()=>true};
  return {db,rows,host};
}

for (const resume of [false,true]) test("persisted work must still own every acquisition before "+
  (resume ? "resuming a registration" : "searching"), async () => {
  await using f = await fixture();
  const {db,rows,host} = await library(f);
  using disconnected = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network"));
  let submissions = 0;
  using ports = external(f.root,"finish",client=>{
    client.ensureAdded = async () => {submissions++; throw Error("interrupted registration");};
    return client;
  });
  const due = (id:string) => db.run("UPDATE operations SET due_ms=CASE WHEN id=? THEN 0 ELSE ? END",
    [id,Date.now()+3_600_000]);
  if (resume) {
    const first = operationDispatcher(host);
    for (const row of rows) {
      due(row.id);
      await expect(first()).rejects.toThrow("interrupted registration");
      expect(db.query(`SELECT decision->>'$.effects[0].action.kind' FROM lifecycle_engine_events
        WHERE 'acquisition:'||acquisition_id=? ORDER BY turn DESC LIMIT 1`).values(row.id)).toEqual([["add"]]);
    }
    expect(submissions).toBe(rows.length);
  }
  const tick = operationDispatcher(host);
  using invoke = spyOn(workerInvoker,"invoke");
  const previous = calls(f.root);
  expect(previous.filter(c=>c.kind==="search")).toHaveLength(resume ? rows.length : 0);
  for (const row of rows) {
    due(row.id);
    expect(db.run("UPDATE lifecycle_works SET family='unsupported' WHERE id=?",[row.work]).changes).toBe(1);
    await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
    db.run("UPDATE lifecycle_works SET family=? WHERE id=?",[row.family,row.work]);
  }
  expect(invoke).not.toHaveBeenCalled();
  expect(calls(f.root)).toEqual(previous);
  expect(submissions).toBe(resume ? rows.length : 0);
  expect(db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([]);
  expect(db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
  expect(disconnected).not.toHaveBeenCalled();
},30_000);

test("disk pressure parks fresh searches at each installed storage root",async () => {
  await using f = await fixture();
  const {db,rows,host} = await library(f);
  using disconnected = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network"));
  using ports = external(f.root,"no-client");
  expect(f.settings.retention.minimumFreeBytes).toBeGreaterThan(0);
  const roots:string[] = [];
  const tick = operationDispatcher(host,{
    observeDisk:async root=>{
      roots.push(root);
      return {state:"known",filesystem:"fixture",device:"fixture",availableBytes:0,totalBytes:100,
        observedAt:new Date().toISOString(),reason:"fixture pressure"};
    },
  });
  using invoke = spyOn(workerInvoker,"invoke");
  for (const _ of rows) expect(await tick()).toBe(true);
  expect(await tick()).toBe(false);
  // The registered family declares audio storage and shares the book root.
  expect(roots.sort()).toEqual([f.settings.libraryRoot,f.settings.libraryRoot,f.settings.libraryRoot,
    f.settings.movies.managedRoot,f.settings.tv.managedRoot].sort());
  expect(invoke).not.toHaveBeenCalled();
  expect(calls(f.root)).toEqual([]);
  for (const {id} of rows)
    expect(db.query("SELECT status,state_json IS NULL FROM operations WHERE id=?").values(id)).toEqual([["waiting",1]]);
  expect(disconnected).not.toHaveBeenCalled();
});
