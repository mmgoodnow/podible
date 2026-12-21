import { forRecoveryService } from "../fixtures/inputs";
import * as activation from "@podible/engine/activation";
import { currentEffects } from "../../src/runtime/execution-effects";
import { expect, spyOn, test } from "bun:test";
import { readFile, rename, unlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { RecoveryService } from "../../src/media/recovery";
import { albumJourney, bookJourney } from "../fixtures/journeys";
import { fixture } from "../fixtures/pressure";

for (const kind of ["book","registered"] as const) test(kind+": approved shared object loss fences the mount and replays one admission",async()=>{
  await using f = await fixture();
  const prove = activation.destinationResult;
  let interrupted = false;
  using destination = spyOn(activation,"destinationResult").mockImplementation((bindings,evidence)=>{
    const result = prove(bindings,evidence);
    if (!interrupted && result.status==="ready") {
      interrupted = true;
      f.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'",[currentEffects()!.runId]);
    }
    return result;
  });
  const disc = kind==="registered" ? await albumJourney(f) : undefined;
  const journey = disc ?? await bookJourney(f);
  const services = disc?.disc.services;
  const key = {namespace:"item",id:journey.items[0]!} as const;
  const service = ()=>new RecoveryService(forRecoveryService(f.repo,services),services);
  const preview = ()=>service().preview({targets:[key]}).resources[0]!;
  const active = ()=>f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values().flat();
  expect(active()).toEqual([...journey.items].sort());
  const file = f.db.query<{path:string},[string]>(`SELECT f.path FROM lifecycle_publications p
    JOIN lifecycle_version_files m USING(item_id,version_id) JOIN lifecycle_files f ON f.id=m.file_id
    WHERE p.status='active' AND p.item_id=?`).get(key.id)!;
  expect(preview()).toMatchObject({action:"none",canonical:{state:"present"}});
  await unlink(file.path);
  const approved = preview();
  expect(approved).toMatchObject({action:"queue-acquisition",canonical:{state:"missing"}});
  const command = {operationId:crypto.randomUUID(),targets:[{key,expectedRevision:approved.revision,action:"queue-acquisition" as const}]};
  const marker = join(services?.storage.contentRoot ?? join(f.settings.libraryRoot,".podible","content"),".podible-content.json");
  const original = await readFile(marker);
  await rename(marker,marker+".saved");
  expect(service().recover(command).results[0]!.status).toBe("blocked");
  await writeFile(marker,JSON.stringify({id:crypto.randomUUID()}));
  expect(preview().action).toBe("blocked");
  expect(active()).toEqual([...journey.items].sort());
  await writeFile(marker,original);
  await f.reopen();
  if (disc) {
    f.db.exec("SAVEPOINT withdrawal");
    f.repo.itemJobs.change(disc.requestId,f.user.id,"withdraw");
    expect(preview().action).toBe("blocked");
    expect(active()).toEqual([...journey.items].sort());
    f.db.exec("ROLLBACK TO withdrawal; RELEASE withdrawal");
  }
  const renewed = {operationId:crypto.randomUUID(),targets:[{...command.targets[0]!,expectedRevision:preview().revision}]};
  expect(service().recover(command).results[0]!.reasons[0]!.code).toBe("stale-revision");
  f.db.exec("CREATE TEMP TRIGGER unavailable BEFORE INSERT ON job_executions BEGIN SELECT RAISE(ABORT,'outbox unavailable'); END");
  expect(()=>service().recover(renewed)).toThrow("outbox unavailable");
  expect(active()).toEqual([...journey.items].sort());
  expect(f.db.query("SELECT * FROM lifecycle_events WHERE event='content-lost'").all()).toEqual([]);
  await f.reopen();
  const result = service().recover(renewed);
  expect(result.results[0]!.status).toBe("queued");
  expect(result.results[0]!.jobIds).toHaveLength(1);
  expect(active()).toEqual([]);
  if (kind==="book") {
    const bookId = Number(key.id.split(":")[1]);
    expect(f.repo.assets.editions(bookId).options).toEqual([]);
    expect(f.repo.assets.listAssetsByBook(bookId)).toEqual([]);
    expect(f.repo.jobs.discoveryDecision(result.results[0]!.jobIds[0]!)).toMatchObject({edition:"narrated",bookId});
  }
  await f.reopen();
  expect(service().recover(renewed)).toEqual(result);
  expect(active()).toEqual([]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
},15000);
