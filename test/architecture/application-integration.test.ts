import { expect, spyOn, test } from "bun:test";
import { renameSync } from "node:fs";
import { join } from "node:path";
import * as identities from "@podible/application/formats";
import * as availability from "../../src/db/lifecycle/availability";
import * as library from "../../src/db/lifecycle/library";
import * as registry from "../../src/media/formats";
import { workerInvoker } from "../../src/worker/invoker";
import type { RecoveryResource, RecoveryResult } from "../../src/media/recovery-types";
import * as readers from "../../src/runtime/lifecycle-readers";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixtureMovie } from "../fixtures/movie-services";
import { families, type LibraryRequests, offers, withCapturedFeed, withLibrary, withPendingFeed } from "./application-integration-host";
import { calls } from "./lifecycle-client";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { queuePeriodic } from "../../src/worker/periodic";

function webReads({ book, filmRequest, show, episodes }: LibraryRequests, lost?: string) {
  const audio = lost !== "audio:" + book.id;
  const ebook = lost !== "ebook:" + book.id;
  const volume = {
    id: book.id, audioStatus: audio ? "imported" : "wanted", ebookStatus: ebook ? "imported" : "wanted",
    playback: {
      audio: audio ? { mimeType: "audio/mp4", streamUrl: expect.stringContaining("/stream/") } : null,
      audioOptions: audio ? [{ mimeType: "audio/mp4" }] : [],
      ebook: ebook ? { mimeType: "application/epub+zip", downloadUrl: expect.stringContaining("/ebook/") } : null,
    },
  };
  const available = lost !== "movie:" + filmRequest.targetId;
  const film = { id: filmRequest.id, targetId: filmRequest.targetId, available };
  const ready = lost !== "tv:" + show.targetId + ":" + episodes[0];
  const card = { requestId: show.requestId, availableEpisodes: ready ? 1 : 0 };
  const episodeStates = episodes.map((id, i) => ({ id, state: i ? "upcoming" : ready ? "ready" : "waiting" }));
  return [
    ["book", "library.list", { q: "Tide", limit: 48 }, { items: [volume] }],
    ["book", "library.get", { bookId: book.id }, { book: volume }],
    ["movie", "requests.list", {}, { requests: [film] }],
    ["movie", "requests.get", { requestId: film.id }, { request: film }],
    ["movie", "movies.get", { tmdbId: fixtureMovie.tmdbId }, {
      requests: [film], availableInLibrary: available, availableCopies: available ? [{ width: 1920, height: 1080 }] : [],
    }],
    ["tv", "tv.requestCards", {}, { requests: [{ ...card, episodeStates }] }],
    ["tv", "tv.myRequest", { requestId: show.requestId }, { request: { ...card, progress: { episodeStates } } }],
    ["tv", "tv.details", { tmdbId: 70 }, {
      seasons: expect.arrayContaining([expect.objectContaining({ number: 1, available: card.availableEpisodes })]),
    }],
  ] as const;
}

test("A4.1 trace registered admission discovery feeds execution and publication for every family", async () => {
  await withPendingFeed(async (app,{items})=>{
    await app.finish(items);
    const arrivals=app.sql(`SELECT DISTINCT e.source_job_id FROM engine_trace e
      JOIN lifecycle_engine_receipts r USING(event_id,source_job_id)
      JOIN operations o ON o.receipt=e.source_job_id WHERE e.event->>'$.kind'='arrived'
      AND e.decision->>'$.effects[0].action.kind'='lookup' AND o.status='done'`);
    expect(arrivals).toHaveLength(4);
    const paths=app.f.db.query<{item:string;hash:string;id:string;status:string},[]>(`
      SELECT p.item_id item,t.native_id hash,p.publisher_id id,op.status FROM lifecycle_publications p
      JOIN lifecycle_version_origins o USING(version_id) JOIN lifecycle_transfers t ON t.id=o.transfer_id
      JOIN operations op ON op.id='acquisition:'||p.publisher_id AND op.kind='acquisition'
      WHERE p.status='active'`).all();
    expect(paths).toHaveLength(items.length);
    expect(new Set(paths.map(p=>p.id)).size).toBe(items.length);
    for (const {itemId,hash} of items) {
      const row=paths.find(p=>p.item===itemId)!;
      expect(row).toMatchObject({hash,status:"done"});
      const actions=app.f.db.query(`SELECT effect.value->>'$.action.kind' FROM engine_trace e,
        json_each(e.decision,'$.effects') effect WHERE e.acquisition_id=? OR (
          effect.value->>'$.action.kind'='read-listings' AND e.source_job_id IN (
            SELECT source_job_id FROM lifecycle_engine_deliveries WHERE acquisition_id=?))
        ORDER BY e.id`).values(row.id,row.id).flat();
      let index=-1;
      for (const action of ["read-listings","get-file-list","read-files","add","inspect","read-files","publish"]) {
        index=actions.indexOf(action,index+1);
        expect(index,itemId+" "+action).toBeGreaterThanOrEqual(0);
      }
      expect(app.f.db.query(`SELECT c.value->>'$.item' FROM engine_trace e,json_each(e.decision,'$.changes') c
        WHERE e.acquisition_id=? AND c.value->>'$.kind'='activate'`).values(row.id)).toEqual([[itemId]]);
    }
    expect(app.count("file-list")).toBe(items.length);
    expect(app.count("plex")).toBe(2);
  });
},30_000);

test("A4.1 reject removed registrations and dispatch bypasses before effects", async () => {
  await withLibrary(async app=>{
    const {db}=app.f;
    await app.request();
    const rows=db.query<{work:string;family:string},[]>("SELECT id work,family FROM lifecycle_works").all();
    expect(rows).toHaveLength(4);
    const before=app.sql("SELECT id,status,failures FROM operations ORDER BY id");
    for (const row of rows) {
      db.run("UPDATE lifecycle_works SET family='unregistered' WHERE id=?",[row.work]);
      expect(()=>operationDispatcher({...app.f.context,lifecycleReaders:[albumRegistration]})).toThrow("Unsupported");
      db.run("UPDATE lifecycle_works SET family=? WHERE id=?",[row.family,row.work]);
      expect(app.sql("SELECT id,status,failures FROM operations ORDER BY id")).toEqual(before);
    }
    expect(calls(app.f.root)).toEqual([]);
  });
  for (const mode of ["missing","mismatched"]) {
    await withCapturedFeed(async app=>{
      const {db}=app.f;
      const pending=app.sql("SELECT receipt FROM operations WHERE kind IN ('movie_feed_match','tv_feed_match','book_feed_match')").flat();
      expect(pending).toHaveLength(4);
      using reader=spyOn(readers,"registrationFor").mockImplementation(()=>{
        if(mode==="missing") throw Error("Unsupported media format");
        return albumRegistration;
      });
      for (const receipt of pending) {
        db.run("UPDATE operations SET due_ms=CASE WHEN receipt=? THEN 0 ELSE ? END",[receipt,Date.now()+3_600_000]);
        await expect(app.tick()).rejects.toThrow(mode==="missing"?"Unsupported media format":"Mismatched feed reader");
        expect(db.query("SELECT failures FROM operations WHERE receipt=?").values(receipt)).toEqual([[1]]);
      }
      expect(reader).toHaveBeenCalledTimes(4);
      expect(app.sql("SELECT acquisition_id FROM lifecycle_engine_deliveries")).toEqual([]);
      expect(app.sql("SELECT event_id FROM lifecycle_engine_receipts")).toEqual([]);
      expect(app.sql("SELECT id FROM lifecycle_transfers")).toEqual([]);
      expect(app.sql("SELECT item_id FROM lifecycle_publications")).toEqual([]);
    });
  }
},30_000);

test("A4.2 trace verified production reads through each registered family", async () => {
  await withLibrary(async app=>{
    const request=await app.request();
    await app.finish(request.items);
    using verified=spyOn(availability,"verifiedSelection");
    async function verifyWeb(lost?:string) {
      for(const [owner,method,params,data] of webReads(request,lost)) {
        verified.mockClear();
        expect(await app.browser(method,params),method).toMatchObject({status:200,body:{result:{data}}});
        expect(verified.mock.calls.some(([db,binding])=>db===app.f.db && binding.family===owner),method).toBe(true);
      }
    }
    await verifyWeb();
    using select=spyOn(library,"librarySelections");
    for (const family of families) {
      const ids=request.items.filter(i=>i.family===family).map(i=>i.itemId);
      select.mockClear();
      verified.mockClear();
      const page=await app.rpc("library.list",{family});
      const detail={family,workId:page.catalog[0].workId};
      const ready=(p:{catalog:{itemId:string;ready:boolean}[]})=>p.catalog.filter(i=>i.ready).map(i=>i.itemId);
      expect(ready(page)).toEqual(ids);
      expect(ready(await app.rpc("library.get",detail))).toEqual(ids);
      expect(ready(await app.rpc("requests.list",{family}))).toEqual(ids);
      expect(select.mock.calls.map(([,binding,user,,mine])=>[binding.family,user,mine])).toEqual(
        [false,false,true].map(mine=>[family,app.f.user.id,mine]));
      expect(verified.mock.calls.map(([,binding])=>binding.family)).toEqual([family,family,family]);
      // Break one version at a time and check all unrelated playback remains available.
      const {db}=app.f;
      for (const id of ids) {
        db.exec("SAVEPOINT damage");
        try {
          expect(db.run(`UPDATE lifecycle_versions SET file_manifest=NULL WHERE id=(
            SELECT version_id FROM lifecycle_publications WHERE item_id=? AND status='active')`,[id]).changes).toBe(1);
          if (family!==albumRequest.family) await verifyWeb(id);
          const remaining=ids.filter(item=>item!==id);
          expect(ready(await app.rpc("library.list",{family}))).toEqual(remaining);
          for (const result of [await app.rpc("library.get",detail),await app.rpc("requests.list",{family})]) {
            expect(ready(result)).toEqual(remaining);
            expect(result.catalog).toContainEqual(expect.objectContaining({itemId:id,ready:false,files:[],requestedByMe:true}));
          }
        } finally { db.exec("ROLLBACK TO damage; RELEASE damage"); }
      }
    }
  });
},30_000);

test("A4.2 reject missing or mismatched registrations without fallback reads", async () => {
  await withLibrary(async app=>{
    const request=await app.request();
    await app.finish(request.items);
    const lookup=registry.familyById;
    // Product surfaces use the linked descriptors. Test the installed reader's
    // missing declaration separately through the ordinary server in A4.2.
    for(const {family} of registry.linkedFamilies.descriptors) {
      const {catalog}=await app.rpc("library.list",{family});
      expect(catalog[0].ready).toBe(true);
      for(const mode of ["missing","mismatched"]) {
        using select=spyOn(library,"librarySelections");
        using resolve=spyOn(registry,"familyById").mockImplementation((key,entries=registry.linkedFamilies.descriptors)=>{
          if (key!==family) return lookup(key,entries);
          return lookup(key,entries.flatMap(entry=>entry.family!==family?[entry]:
            mode==="missing"?[]:[{...entry,identity:{...entry.identity,family:"unrelated"}} as registry.FamilyRegistration]));
        });
        await expect(app.rpc("library.list",{family})).rejects.toThrow("not_found");
        await expect(app.rpc("library.get",{family,workId:catalog[0].workId})).rejects.toThrow("not_found");
        await expect(app.rpc("requests.list",{family})).rejects.toThrow("not_found");
        expect(resolve.mock.calls.map(([id])=>id)).toEqual([family,family,family]);
        for (const [owner,method,params] of webReads(request)) {
          if(owner!==family)continue;
          resolve.mockClear();
          const {body}=await app.browser(method,params);
          expect(resolve.mock.calls.map(([id])=>id),method).toContain(family);
          expect(body,method).not.toHaveProperty("result");
          expect(body,method).toMatchObject({error:{data:{path:method,code:expect.any(String)}}});
        }
        expect(select).not.toHaveBeenCalled();
      }
      expect((await app.rpc("library.list",{family})).catalog).toEqual(catalog);
    }
  });
},30_000);

test("A4.3 trace identity recovery reuse and cleanup through each registered family", async () => {
  await withLibrary(async app=>{
    const mirrors=offers.map(o=>({...o,path:o.path.replace("."," Mirror."),provider:"Mirror"}));
    await app.present([...offers,...mirrors]);
    const {items,ordered,targets}=await app.request();
    await app.run();
    await app.run();
    const {f}=app;
    const ids=items.map(i=>i.itemId).sort();
    expect(app.active()).toEqual(ids);
    expect(app.count("linked-add")).toBe(5);
    expect(app.count("accepted")).toBe(10);
    // Each redundant registration must refer to the same selected managed file.
    const seeds=()=>app.sql(`SELECT p.item_id,s.operation_id,s.file_id FROM lifecycle_publications p
      JOIN lifecycle_version_files v USING(version_id,item_id) JOIN lifecycle_seed_files s ON s.file_id=v.file_id
      JOIN operations o ON o.id='reuse:'||s.operation_id AND o.kind='reuse' AND o.status='done'
      WHERE p.status='active' ORDER BY p.item_id`);
    const saved=seeds();
    expect(saved.map(([item])=>item)).toEqual(ids);
    expect(new Set(saved.map(([,id])=>id)).size).toBe(items.length);
    await app.rpc("items.reuse",{requestId:ordered.requestId});
    expect(seeds()).toEqual(saved);
    const registrations=()=>app.sql("SELECT transfer_id,file_id FROM lifecycle_seed_files ORDER BY transfer_id,file_id");
    const before=registrations();
    const preview=async ():Promise<RecoveryResource[]> => (await app.rpc("recovery.preview",{targets})).resources;
    const healthy=await preview();
    expect(healthy.map(row=>row.key)).toEqual([...targets]);
    const books=join(f.root,"books/.podible/content");
    const roots=[books,books,f.contentRoot,join(f.root,"tv/objects"),books];
    for(const [index,row] of healthy.entries()) {
      expect(row).toMatchObject({action:"none",canonical:{state:"present"}});
      const file=join(roots[index]!,row.canonical.files[0]!.relativePath);
      expect(file.startsWith(f.root+"/")).toBe(true);
      renameSync(file,file+".lost");
    }
    using storage=spyOn(identities,"familyByStorage");
    const loss=await preview();
    expect(new Set(storage.mock.calls.map(([id])=>id))).toEqual(new Set(["books","movies","tv",albumRequest.family]));
    expect(loss.map(row=>row.action)).toEqual(targets.map(()=>"queue-acquisition"));
    const command={operationId:crypto.randomUUID(),targets:loss.map(({key,revision})=>
      ({key,expectedRevision:revision,action:"queue-acquisition"}))};
    const recovery:{results:RecoveryResult[]}=await app.rpc("recovery.recover",command);
    expect(recovery.results.map(r=>[r.key,r.status])).toEqual(targets.map(key=>[key,"queued"]));
    expect(await app.rpc("recovery.recover",command)).toEqual(recovery);
    const reservations=app.sql(`SELECT m.item_id FROM lifecycle_acquisition_items m
      JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
      JOIN operations op ON op.id='acquisition:'||a.id AND op.kind='acquisition'
      WHERE a.status='open' AND m.reserved=1 AND a.reason='recovery' ORDER BY m.item_id`);
    expect(reservations.flat()).toEqual(ids);
    expect(registrations()).toEqual(before);
    expect(app.active()).toEqual([]);
    // Cleanup after the recovery transaction must leave all transfers reserved.
    f.db.run("UPDATE operations SET due_ms=? WHERE status='ready'",[Date.now()+3_600_000]);
    const job=queuePeriodic(f.repo.jobs,{type:"retention_cleanup",idempotencyKey:"retention-pressure:1"});
    using pressure=spyOn(workerInvoker,"invoke");
    const tick=operationDispatcher({...f.context,lifecycleReaders:[albumRegistration],
      retentionAdapters:{...f.adapters,observeDisk:observeRetentionDisk}});
    expect(await tick()).toBe(true);
    expect(pressure.mock.calls.map(([kind])=>kind)).toEqual(["retention_cleanup"]);
    expect(f.db.query("SELECT status FROM operations WHERE receipt=?").values(job.id)).toEqual([["done"]]);
    expect(app.sql("SELECT * FROM lifecycle_evictions")).toEqual([]);
    expect(registrations()).toEqual(before);
  });
},30_000);

test("A4.3 reject missing families without alternate lifecycle routing", async () => {
  await withLibrary(async app=>{
    const {items,ordered,targets}=await app.request();
    await app.finish(items);
    const {db}=app.f;
    const before=()=>app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id");
    const published=before();
    const lookup=identities.familyByStorage;
    for (const [i,key] of targets.entries()) {
      const missing=["books","books","movies","tv",albumRequest.family][i]!;
      function remove<T extends identities.FamilyIdentity>(id:string,entries:readonly T[]):T;
      function remove(id:string,entries?:readonly identities.FamilyIdentity[]):identities.FamilyIdentity;
      function remove(id:string,entries:readonly identities.FamilyIdentity[]=identities.builtinIdentities) {
        return lookup(id,entries.filter(e=>e.storageFamily!==missing));
      }
      using resolve=spyOn(identities,"familyByStorage").mockImplementation(remove);
      const preview=await app.rpc("recovery.preview",{targets:[key]});
      expect(preview).toMatchObject({resources:[{key,action:"blocked",canonical:{state:"unknown"}}]});
      const result=await app.rpc("recovery.recover",{operationId:crypto.randomUUID(),targets:[{
        key,expectedRevision:preview.resources[0].revision,action:"queue-acquisition",
      }]});
      expect(result).toMatchObject({results:[{key,status:"blocked"}]});
      expect(resolve.mock.calls.map(([id])=>id)).toContain(missing);
      expect(before()).toEqual(published);
    }
    await expect(app.rpc("items.reuse",{requestId:ordered.requestId},1)).rejects.toThrow("Active request not found");
    using pressure=spyOn(workerInvoker,"invoke");
    const tick=operationDispatcher({...app.f.context,lifecycleReaders:[albumRegistration]});
    const resolve=registry.familyByStorage;
    for(const {storageFamily} of registry.linkedFamilies.descriptors) {
      const job=app.f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
      using missing=spyOn(registry,"familyByStorage").mockImplementation((key,entries)=>
        resolve(key,entries?.filter(e=>e.storageFamily!==storageFamily)));
      await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
      expect(db.query("SELECT failures FROM operations WHERE receipt=?").values(job.id)).toEqual([[1]]);
    }
    expect(pressure).not.toHaveBeenCalled();
    expect(before()).toEqual(published);
    expect(app.sql("SELECT id FROM operations WHERE kind='reuse'")).toEqual([]);
    expect(app.sql("SELECT * FROM lifecycle_evictions")).toEqual([]);
    expect(app.count("accepted")).toBe(items.length);
  });
},30_000);
