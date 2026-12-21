import { expect, spyOn, test } from "bun:test";
import { indexerGateway } from "../../src/media/indexer-gateway";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { withLibrary } from "../architecture/application-integration-host";

type Library = Parameters<Parameters<typeof withLibrary>[0]>[0];

function queued({f:{db}}:Library) {
  const rows = db.query<{id:string; work:string; family:string},[]>(`
    SELECT DISTINCT e.run_id AS id,w.id AS work,w.family
    FROM job_executions e JOIN jobs j ON j.id=e.job_id
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=j.acquisition_id
    JOIN lifecycle_items i ON i.id=m.item_id JOIN lifecycle_works w ON w.id=i.work_id
    ORDER BY e.job_id`).all();
  expect(rows).toHaveLength(5);
  return rows;
}

for (const resume of [false,true]) test("persisted work must still own every acquisition before "+
  (resume ? "resuming a registration" : "searching"), async () => {
  await withLibrary(async app=>{
    const {db} = app.f;
    await app.request();
    const rows = queued(app);
    const due = (id:string) => db.run("UPDATE operations SET due_ms=CASE WHEN id=? THEN 0 ELSE ? END",
      [id,Date.now()+3_600_000]);
    if (resume) {
      const interrupted = Error("interrupted registration");
      using books = spyOn(app.books,"ensureAdded").mockRejectedValue(interrupted);
      using film = spyOn(app.movie.services.client,"ensureAdded").mockRejectedValue(interrupted);
      using show = spyOn(app.tv.services.client,"ensureAdded").mockRejectedValue(interrupted);
      using ordered = spyOn(app.disc.clients.client,"ensureAdded").mockRejectedValue(interrupted);
      const first = app.worker();
      for (const row of rows) {
        due(row.id);
        await expect(first()).rejects.toThrow();
        expect(db.query("SELECT state_json IS NOT NULL FROM operations WHERE id=?").values(row.id)).toEqual([[1]]);
      }
      expect([books,film,show,ordered].map(add=>add.mock.calls.length)).toEqual([2,1,1,1]);
    }
    const tick = app.worker();
    using calls = spyOn(workerInvoker,"invoke");
    using bookSearch = spyOn(indexerGateway,"search");
    using orderedSearch = spyOn(app.disc.clients.indexer,"search");
    const previous = bookSearch.mock.calls.length;
    expect(previous).toBe(resume ? 2 : 0);
    const baseline = [app.movie.stats.searches,app.tv.stats.searches];
    const transfers = db.query("SELECT * FROM lifecycle_transfers ORDER BY id");
    const saved = transfers.all();
    expect(saved).toHaveLength(resume ? 3 : 0);
    for (const row of rows) {
      due(row.id);
      expect(db.run("UPDATE lifecycle_works SET family='unsupported' WHERE id=?",[row.work]).changes).toBe(1);
      await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
      db.run("UPDATE lifecycle_works SET family=? WHERE id=?",[row.family,row.work]);
    }
    expect(calls).not.toHaveBeenCalled();
    expect(bookSearch).toHaveBeenCalledTimes(previous);
    expect(orderedSearch).not.toHaveBeenCalled();
    expect([app.movie.stats.searches,app.tv.stats.searches]).toEqual(baseline);
    expect(transfers.all()).toEqual(saved);
    expect(db.query("SELECT item_id FROM lifecycle_publications").all()).toEqual([]);
  });
},30_000);

test("disk pressure parks fresh searches at each installed storage root",async () => {
  await withLibrary(async app=>{
    const {f,families} = app;
    await app.request();
    const rows = queued(app);
    const bound = bindWorkerFamilies(families);
    const roots:string[] = [];
    const tick = operationDispatcher({...f.context,...bound},{
      observeDisk:async root=>{
        roots.push(root);
        return {state:"known",filesystem:"fixture",device:"fixture",availableBytes:0,totalBytes:100,
          observedAt:new Date().toISOString(),reason:"fixture pressure"};
      },
    });
    using calls = spyOn(workerInvoker,"invoke");
    for (const _ of rows) expect(await tick()).toBe(true);
    expect(await tick()).toBe(false);
    expect(roots.sort()).toEqual([f.settings.libraryRoot,f.settings.libraryRoot,f.settings.movies.managedRoot,
      f.settings.tv.managedRoot,bound.itemServices!.storage.contentRoot].sort());
    expect(calls).not.toHaveBeenCalled();
    for (const {id} of rows)
      expect(f.db.query("SELECT status,state_json IS NULL FROM operations WHERE id=?").values(id)).toEqual([["waiting",1]]);
  });
});
