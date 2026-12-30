import { expect } from "bun:test";
import { readFileSync, renameSync } from "node:fs";
import { dirname, join } from "node:path";
import { observeRetentionDisk } from "../../src/media/retention-filesystem";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { queuePeriodic } from "../../src/worker/periodic";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixtureMovie } from "../fixtures/movie-services";
import { orderedItem, withLibrary } from "./application-integration-host";
import { assertAssemblyReplay } from "./lifecycle-assembly-replay";
import { worker } from "./lifecycle-probes";

async function mixed(interrupt:boolean) {
  await withLibrary(async app=>{
    const {f}=app;
    const {items,book,filmRequest,ordered,show,episodes}=await app.request();
    const {request:joined}=await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId},1);
    const other=await app.rpc("items.request",albumRequest,1);
    expect(joined.id).not.toBe(filmRequest.id);
    expect(joined.targetId).toBe(filmRequest.targetId);
    expect(other.requestId).not.toBe(ordered.requestId);
    expect(other.acquisitionId).toBe(ordered.acquisitionId);
    expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toHaveLength(items.length);
    const claims=()=>app.sql("SELECT item_id,user_id FROM lifecycle_demands WHERE withdrawn_at IS NULL ORDER BY item_id,user_id");
    async function denyForeign() {
      const before=claims();
      await expect(app.rpc("requests.get",{requestId:joined.id})).rejects.toThrow("Movie request not found");
      await expect(app.rpc("requests.withdraw",{requestId:joined.id})).rejects.toThrow("Movie request not found");
      await expect(app.rpc("tv.myRequest",{requestId:show.requestId},1)).rejects.toThrow("TV request not found");
      await expect(app.rpc("items.withdraw",{requestId:other.requestId})).rejects.toThrow("Active request not found");
      expect(await app.rpc("library.get",{bookId:book.id},1)).toMatchObject({
        requestedByMe:false,book:{addedByUserId:null,addedByUser:null},
      });
      expect(claims()).toEqual(before);
    }
    await denyForeign();
    expect(app.active()).toEqual([]);
    if(interrupt) {
      const run="acquisition:"+ordered.acquisitionId;
      f.db.run("UPDATE operations SET due_ms=? WHERE kind='acquisition' AND id<>?",[Date.now()+3_600_000,run]);
      await app.run("crash-before-activation");
      expect(app.count("interrupted-activation")).toBe(1);
      expect(app.count("accepted")).toBe(1);
      expect(app.active()).toEqual([]);
      expect(f.repo.operations.get(run)?.status).toBe("running");
      await app.rpc("items.withdraw",{requestId:ordered.requestId});
      // A replacement claim or a different file cannot inherit the saved proof.
      const {created_at}=f.db.query<{created_at:string},[string]>(
        "SELECT created_at FROM lifecycle_requests WHERE id=?").get(other.requestId)!;
      const generation=(at:string)=>f.db.run("UPDATE lifecycle_requests SET created_at=? WHERE id=?",[at,other.requestId]);
      const retry=()=>f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
      generation("2001-01-01T00:00:00Z");
      await expect(worker(f.root,"one-turn")).rejects.toThrow("Request changed before effect");
      expect(app.active()).toEqual([]);
      generation(created_at);
      retry();
      const {path}=f.db.query<{path:string},[string]>(`SELECT
          json_extract(event->>'$.receipt.result.value.result.proof','$.outputs[0].path') path
        FROM lifecycle_engine_events WHERE acquisition_id=? AND decision IS NULL`).get(ordered.acquisitionId)!;
      expect(path.startsWith(f.root+"/")).toBe(true);
      const dir=dirname(path);
      renameSync(dir,dir+".missing");
      try {
        await expect(worker(f.root,"one-turn")).rejects.toThrow(/ENOENT|unsafe publication source|Missing ordered content/);
        expect(app.active()).toEqual([]);
      } finally { renameSync(dir+".missing",dir); }
      retry();
      // Complete the interrupted publication for the remaining viewer before
      // cleanup can acquire the lease on this storage root.
      await app.run("one-turn");
      expect(app.active()).toEqual([orderedItem]);
      expect(app.count("accepted")).toBe(1);
      const task=queuePeriodic(f.repo.jobs,{type:"retention_cleanup",idempotencyKey:"retention-pressure:1"});
      let withdrawn=false;
      const tick=operationDispatcher({...f.context,lifecycleReaders:[albumRegistration],
        retentionAdapters:{...f.adapters,async observeDisk(path) {
          if (!withdrawn) {
            withdrawn=true;
            expect(f.db.inTransaction).toBe(false);
            expect(f.db.query("SELECT status FROM operations WHERE receipt=?").values(task.id)).toEqual([["running"]]);
            await app.rpc("requests.withdraw",{requestId:filmRequest.id});
          }
          return observeRetentionDisk(path);
        }},
      });
      f.db.run("UPDATE operations SET due_ms=? WHERE kind='acquisition' AND status='ready'",[Date.now()+3_600_000]);
      expect(await tick()).toBe(true);
      expect(withdrawn).toBe(true);
      expect(f.db.query("SELECT status FROM operations WHERE receipt=?").values(task.id)).toEqual([["done"]]);
      expect(app.sql("SELECT * FROM lifecycle_evictions")).toEqual([]);
      expect(app.count("accepted")).toBe(1);
      f.db.run("UPDATE operations SET due_ms=0 WHERE kind='acquisition' AND status='ready'");
    } else {
      // Two independent workers race for the same pending work.
      await Promise.all([app.run(),app.run()]);
    }
    await app.finish(items);
    await denyForeign();
    const users=app.sql("SELECT DISTINCT user_id FROM lifecycle_demands ORDER BY user_id").flat();
    expect(users).toHaveLength(2);
    expect(users[0]).toBe(f.user.id);
    const future=episodes.slice(1).map(id=>({family:"tv",itemId:"tv:"+show.targetId+":"+id}));
    expect(claims()).toEqual([...items,...future].sort((a,b)=>a.itemId.localeCompare(b.itemId)).flatMap(({family,itemId})=>
      (family==="movie" || family===albumRequest.family ? (interrupt ? users.slice(1) : users) : users.slice(0,1))
        .map(id=>[itemId,id])));
    expect(await app.rpc("requests.list",{},1)).toMatchObject({requests:[{id:joined.id,state:"available",available:true}]});
    expect(await app.rpc("requests.get",{requestId:filmRequest.id})).toMatchObject({
      request:{id:filmRequest.id,state:interrupt?"withdrawn":"available"},
    });
    expect(await app.rpc("tv.myRequest",{requestId:show.requestId})).toMatchObject({
      request:{availableEpisodes:1,progress:{episodeStates:[{state:"ready"},{state:"upcoming"},{state:"upcoming"}]}},
    });
    for (const [person,requestIds] of [[0,interrupt?[]:[ordered.requestId]],[1,[other.requestId]]] as const) {
      expect(await app.rpc("library.list",{family:albumRequest.family},person)).toMatchObject({
        catalog:[{itemId:orderedItem,ready:true,requestedByMe:!!requestIds.length,requestIds}],
      });
    }
    const {playback}=(await app.rpc("library.get",{bookId:book.id})).book;
    expect(await app.download(playback.ebook.downloadUrl)).toEqual(readFileSync(join(f.root,"book.epub")));
    expect(await app.download(playback.audio.streamUrl)).toEqual(readFileSync(join(f.root,"audio.m4b")));
    expect(app.count("add-request")).toBe(items.length);
    expect(app.sql("SELECT item_id FROM lifecycle_publications")).toHaveLength(items.length);
    expect(app.sql("SELECT id FROM operations WHERE kind='acquisition' AND status='done'")).toHaveLength(items.length);
    expect(app.count("client-removed")).toBe(0);
    expect(app.sql("PRAGMA foreign_key_check")).toEqual([]);
    if (interrupt) {
      const replay=await assertAssemblyReplay(f.db);
      expect(replay.journals.find(j=>j.acquisitionId===ordered.acquisitionId))
        .toMatchObject({phase:"satisfied",adds:1,activated:[orderedItem],delivered:1});
    }
  });
}

export const serveMixed=()=>mixed(false);
export const restartMixed=()=>mixed(true);
