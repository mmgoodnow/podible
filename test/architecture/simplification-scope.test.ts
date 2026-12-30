import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import { renameSync } from "node:fs";
import { readRequest } from "../../src/runtime/persistence/engine-request";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { Setup } from "../../src/runtime/lifecycle-session";
import type { RecoveryResource, RecoveryResult } from "../../src/media/recovery-types";
import { albumOffers, albumRegistration } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { part, requestAcrossFamilies, scenario } from "./lifecycle-library";
import { worker } from "./lifecycle-probes";

type Host = Awaited<ReturnType<typeof fixture>>;

async function mixed(f: Host) {
  const app = await scenario(f,"scopes",true);
  await app.tones(2);
  await app.present([
    part(1," of 2"),part(2," of 2"),
    ...albumOffers.map((o,i)=>({...o,media:"audio" as const,file:"part"+(i+1)+".m4b"})),
    ...["S01E01-E02","S01E03"].map(label=>{
      const title="A Work "+label+" 1080p";
      return {media:"tv" as const,title,path:title+".mkv",file:"video.mkv"};
    }),
  ]);
  const {volume,film} = await requestAcrossFamilies(app);
  await app.run();
  // The worker fixture runs at most 40 scheduler turns per process.
  await app.run();
  expect(app.active()).toHaveLength(7);
  return {app,volume,film};
}

test("S1 persisted scopes drive acquisition across families", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const {app,film} = await mixed(f);
  const initial = f.db.query<{id:string;facts:string},[]>(`
    SELECT a.id,e.facts FROM lifecycle_acquisitions a JOIN lifecycle_engine_events e ON a.id=e.acquisition_id
    WHERE a.reason='initial' AND e.turn=0`).all();
  expect(initial).toHaveLength(5);
  for (const {id,facts} of initial) {
    const setup:Setup = JSON.parse(facts);
    const items = f.db.query<{id:string;work:string;format:string},[string]>(`
      SELECT i.id,i.work_id AS work,i.format FROM lifecycle_items i
      JOIN lifecycle_acquisition_items a ON a.item_id=i.id WHERE a.acquisition_id=? ORDER BY i.id`).all(id);
    expect(items.length).toBeGreaterThan(0);
    expect(setup.catalog.items.map(i=>i.id).sort()).toEqual(items.map(i=>i.id));
    expect(setup.demands.map(d=>d.item).sort()).toEqual(items.map(i=>i.id));
    expect(setup.demands.every(d=>d.state==="wanted" && d.actor===String(f.user.id))).toBe(true);
    expect(setup.policy.maxBatch).toBeGreaterThan(0);
    expect(setup.active).toEqual([]);
    for (const item of items) expect(app.active()).toContain(item.id);
  }
  const item = "movie:"+film.targetId;
  const active = f.db.query<{version:string;path:string},[string]>(`
    SELECT p.version_id AS version,f.path FROM lifecycle_publications p
    JOIN lifecycle_version_files v USING(item_id,version_id) JOIN lifecycle_files f ON f.id=v.file_id
    WHERE p.status='active' AND p.item_id=?`).get(item)!;
  const {id} = f.repo.jobs.admit({kind:"movie",targetId:film.targetId,reason:"recovery"}).primary!.acquisition;
  await f.reopen();
  const current = readRequest(f.db,id);
  expect(current.demands.map(d=>d.item)).toEqual([item]);
  expect(current.active).toMatchObject([{status:"active",item}]);
  expect(current.files.map(file=>file.pathRef)).toEqual([join(f.settings.movies.managedRoot,"objects",active.path)]);
  // Do not silently turn an incomplete incumbent into an empty collection.
  f.db.run("UPDATE lifecycle_versions SET file_manifest='[]' WHERE id=?", [active.version]);
  expect(() => readRequest(f.db,id)).toThrow();
  expect(offline).not.toHaveBeenCalled();
}, 30_000);

test("S1 content loss reopens book and ordered workers with recovery intent", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const {app,volume} = await mixed(f);
  const items = ["audio:"+volume.id,"ebook:"+volume.id,"album:sunburst:recording"].sort();
  for (const id of items) {
    const {path} = f.db.query<{path:string},[string]>(`
      SELECT f.path FROM lifecycle_publications p JOIN lifecycle_version_files v USING(item_id,version_id)
      JOIN lifecycle_files f ON f.id=v.file_id WHERE p.status='active' AND p.item_id=? ORDER BY v.sequence`).get(id)!;
    expect(path.startsWith(f.root + "/")).toBe(true);
    renameSync(path,path+".lost");
  }
  const targets = items.map(id=>({namespace:"item",id}));
  const {resources}:{resources:RecoveryResource[]} = await app.rpc("recovery.preview",{targets});
  const {results}:{results:RecoveryResult[]} = await app.rpc("recovery.recover",{
    operationId:crypto.randomUUID(), targets:resources.map(({key,revision}) =>
      ({key,expectedRevision:revision,action:"queue-acquisition"})),
  });
  expect(results.map(r=>r.status)).toEqual(["queued","queued","queued"]);
  await f.reopen();
  const queued = f.db.query<{id:string;item:string},[]>(`
    SELECT a.id,m.item_id AS item FROM lifecycle_acquisitions a
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
    WHERE a.status='open' AND m.reserved=1 AND a.reason='recovery' ORDER BY m.item_id`).all();
  expect(queued.map(q=>q.item)).toEqual(items);
  for (const {id} of queued) expect(f.repo.operations.get("acquisition:"+id)?.status).toBe("ready");
  // Observe what each worker actually passed to the reducer after restart.
  expect(await worker(f.root,"stop")).toBeNull();
  for (const {id,item} of queued) {
    const row = f.db.query<{facts:string},[string]>(
      "SELECT facts FROM lifecycle_engine_events WHERE acquisition_id=? AND turn=0").get(id);
    expect(row, item).toBeDefined();
    const setup: Setup = JSON.parse(row!.facts);
    expect(setup.demands.map(d=>d.item)).toEqual([item]);
    expect(setup.demands[0]!.actor).toBe(String(f.user.id));
  }
  expect(offline).not.toHaveBeenCalled();
}, 30_000);

test("S1 stale scopes cannot start acquisition", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const app = await scenario(f,"stale",true);
  await requestAcrossFamilies(app);
  await f.reopen();
  const tick = operationDispatcher({...f.context,lifecycleReaders:[albumRegistration]});
  const ids = f.db.query<{id:string},[]>("SELECT id FROM lifecycle_acquisitions").all();
  expect(ids).toHaveLength(5);
  f.db.run("UPDATE lifecycle_acquisitions SET reservation_manifest='[]'");
  for (const {id} of ids) expect(() => readRequest(f.db,id)).toThrow("Empty catalog scope");
  for (let i=0;i<ids.length;i++) await expect(tick()).rejects.toThrow("Incomplete acquisition authorization");
  expect(f.db.query("SELECT id FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL").values()).toEqual([]);
  expect(f.db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([]);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
  expect(offline).not.toHaveBeenCalled();
}, 30_000);
