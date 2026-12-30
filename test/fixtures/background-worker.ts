import { operationRow } from "./operation-row";
import { openDatabase } from "../../src/db";
import { spyOn } from "bun:test";
import { testStores } from "./stores";
import * as openLibrary from "../../src/library/openlibrary";
import { currentEffects } from "../../src/runtime/execution-effects";
import { bootBackgroundWorker } from "../../src/runtime/worker-bootstrap";
import { workerData } from "node:worker_threads";

using db = openDatabase(workerData.databasePath);
const fixture = testStores(db);
if (!fixture.catalog.findBookByTitleAuthor("Worker", "Fixture"))
  fixture.catalog.createBook({ title: "Worker", author: "Fixture" });

// Observe the actual guarded metadata publication, not the provider returning.
// Include the generation supplied by that lookup, never the current generation
// at commit time: a stale callback must not get credit for the new worker.
db.exec(`CREATE TRIGGER IF NOT EXISTS fixture_hydrated AFTER UPDATE OF description ON books
  WHEN NEW.description LIKE 'finished:%'
  BEGIN
    INSERT OR REPLACE INTO app_state(key,value_json,updated_at) VALUES(NEW.description,'true','fixture');
    INSERT OR REPLACE INTO app_state(key,value_json,updated_at)
      VALUES(substr(NEW.description,1,8+instr(substr(NEW.description,10),':')),'true','fixture');
  END`);
using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
  const id = currentEffects()!.jobId;
  if (id === undefined) throw Error("Metadata hydration requires a job");
  const payload = JSON.parse(fixture.jobs.getJob(id)!.payload_json ?? "{}");
  const generation = operationRow(fixture.db, id)?.generation;
  if (payload.op === "crash" && !fixture.settings.getJsonState(`crashed:${id}`)) {
    fixture.settings.setJsonState(`checkpoint:${id}`, true);
    fixture.settings.setJsonState(`crashed:${id}`, true);
    process.exit(7);
  }
  fixture.settings.setJsonState(`entered:${id}`, true);
  if (payload.op === "cpu" || payload.op === "lock") {
    const work = () => {
      const end = Date.now() + Number(payload.ms ?? 1000);
      while (Date.now() < end) { /* Deliberately block only the worker's JS thread. */ }
    };
    if (payload.op === "lock") db.transaction(() => {
      db.query("UPDATE app_state SET updated_at=updated_at WHERE key=?").run(`entered:${id}`);
      work();
    }).immediate();
    else work();
  } else if (payload.op === "wait") await Bun.sleep(Number(payload.ms ?? 5000));
  return { description: `finished:${id}:${generation}` };
});
await bootBackgroundWorker({ startupMaintenance: false, execution: { leaseMs: 4500 } });
