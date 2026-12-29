import { rpcContext, rpcToken } from "../fixtures/rpc";
import { recoveryRouter } from "../../src/rpc/recovery-router";
import { itemsRouter } from "../../src/rpc/items-router";
import { expect, test } from "bun:test";
import { readFile, rename, unlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { albumCatalog, albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { scenario } from "../architecture/lifecycle-library";
import { bindCatalogs } from "../../src/runtime/family-host";
import { linkedFamilies } from "../../src/media/formats";
import { managedPaths } from "../../src/media/managed-storage";
import { bookJourney, interruptVerifiedPublication } from "../fixtures/journeys";
import { fixture } from "../fixtures/pressure";

async function registeredRecording(f: Awaited<ReturnType<typeof fixture>>) {
  const app = await scenario(f, "registered-content-loss", true);
  await app.tones(1);
  const title = "Sunburst Live Tracks 1-3 of 3";
  await app.present([{media:"audio",title:title+" M4B",path:title+".m4b",file:"part1.m4b"}]);
  const {requestId} = await app.rpc("items.request",albumRequest);
  await app.run("crash-before-activation");
  expect(app.active()).toEqual([]);
  await app.run();
  expect(app.count("accepted")).toBe(1);
  return {requestId,items:albumCatalog.items.map(item=>item.id)};
}

for (const kind of ["book","registered"] as const) test(kind+": approved shared object loss fences the mount and replays one admission",async()=>{
  await using f = await fixture();
  using destination = kind==="book" ? interruptVerifiedPublication(f) : undefined;
  const disc = kind==="registered" ? await registeredRecording(f) : undefined;
  const journey = disc ?? await bookJourney(f);
  const services = disc ? bindCatalogs(linkedFamilies,[albumRegistration]) : undefined;
  const key = {namespace:"item",id:journey.items[0]!} as const;
  const token = rpcToken(f.repo,f.user.id);
  const rpc = () => rpcContext(f.repo,token,{itemServices:services});
  const preview = async () => (await rpc().execute(recoveryRouter.routes.preview,{targets:[key]})).resources[0]!;
  const recover = (command:Record<string,unknown>) => rpc().execute(recoveryRouter.routes.recover,command);
  const active = ()=>f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values().flat();
  expect(active()).toEqual([...journey.items].sort());
  const file = f.db.query<{path:string},[string]>(`SELECT f.path FROM lifecycle_publications p
    JOIN lifecycle_version_files m USING(item_id,version_id) JOIN lifecycle_files f ON f.id=m.file_id
    WHERE p.status='active' AND p.item_id=?`).get(key.id)!;
  expect((await readFile(file.path)).length).toBeGreaterThan(0);
  expect(await preview()).toMatchObject({action:"none",canonical:{state:"present"}});
  await unlink(file.path);
  const approved = await preview();
  expect(approved).toMatchObject({action:"queue-acquisition",canonical:{state:"missing"}});
  const command = {operationId:crypto.randomUUID(),targets:[{key,expectedRevision:approved.revision,action:"queue-acquisition" as const}]};
  const marker = join(managedPaths("books",f.settings.libraryRoot).contentRoot,".podible-content.json");
  const original = await readFile(marker);
  await rename(marker,marker+".saved");
  expect((await recover(command)).results[0]!.status).toBe("blocked");
  await writeFile(marker,JSON.stringify({id:crypto.randomUUID()}));
  expect((await preview()).action).toBe("blocked");
  expect(active()).toEqual([...journey.items].sort());
  await writeFile(marker,original);
  await f.reopen();
  if (disc) {
    f.db.exec("SAVEPOINT withdrawal");
    await rpc().execute(itemsRouter.routes.withdraw,{requestId:disc.requestId});
    expect((await preview()).action).toBe("blocked");
    expect(active()).toEqual([...journey.items].sort());
    f.db.exec("ROLLBACK TO withdrawal; RELEASE withdrawal");
  }
  const renewed = {operationId:crypto.randomUUID(),targets:[{...command.targets[0]!,expectedRevision:(await preview()).revision}]};
  expect((await recover(command)).results[0]!.reasons[0]!.code).toBe("stale-revision");
  f.db.exec("CREATE TEMP TRIGGER unavailable BEFORE INSERT ON operations WHEN NEW.kind='acquisition' BEGIN SELECT RAISE(ABORT,'outbox unavailable'); END");
  await expect(recover(renewed)).rejects.toThrow("outbox unavailable");
  expect(active()).toEqual([...journey.items].sort());
  expect(f.db.query("SELECT * FROM lifecycle_events WHERE event='content-lost'").all()).toEqual([]);
  await f.reopen();
  const result = await recover(renewed);
  expect(result.results[0]!.status).toBe("queued");
  expect(result.results[0]!.acquisitionIds).toHaveLength(1);
  const acquisition = result.results[0]!.acquisitionIds![0]!;
  expect(f.repo.operations.get("acquisition:"+acquisition)?.status).toBe("ready");
  expect(active()).toEqual([]);
  if (kind==="book") {
    const bookId = Number(key.id.split(":")[1]);
    expect(f.repo.assets.editions(bookId).options).toEqual([]);
    expect(f.repo.assets.listAssetsByBook(bookId)).toEqual([]);
    expect(f.db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1")
      .values(acquisition).flat().sort()).toEqual([...journey.items].sort());
  }
  await f.reopen();
  expect(await recover(renewed)).toEqual(result);
  expect(active()).toEqual([]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
},30_000);
