import { expect, setSystemTime, test } from "bun:test";
import { journal } from "@podible/lifecycle/engine-journal";
import { projectSharedPublications, stagedShares } from "@podible/lifecycle/shared-publications";
import { typedAll } from "@podible/database";
import type { Decision } from "@podible/engine/values/engine";
import { previousDatabase } from "../fixtures/operation-upgrade";
import { openDatabase } from "../../src/db";
import { step } from "@podible/engine/step";
import { restore } from "../../src/runtime/lifecycle-session";
import { join } from "node:path";
import { lstatSync, realpathSync } from "node:fs";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { tvRoots, tvViewEntries } from "../../src/tv/publication";
import { LifecycleStore } from "@podible/lifecycle/store";
import { projectContinuation } from "../../src/runtime/persistence/engine-feed-storage";
import { builtinIdentities } from "@podible/application/formats";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { videoSamples } from "../../src/runtime/persistence/video";
import { fixture } from "../fixtures/pressure";
import { videoProviders } from "../fixtures/video-providers";
import { catalog, fixtureServices } from "../fixtures/tv-services";

function series(f: Awaited<ReturnType<typeof fixture>>) {
  const root=f.settings.tv.managedRoot=join(f.root,"tv");
  f.settings.tv.plexViewPath="/fixture/tv";
  f.repo.settings.updateSettings(f.settings);
  const tv=fixtureServices(root);
  const show=catalog(), keys=show.episodes.slice(0,3).map(e=>e.key);
  const alternate={...policy,preferredCodecs:["h264"]};
  function request(episodes:string[], profile=policy) {
    const r=f.repo.tv.request(f.user.id,show,profile,episodes);
    f.repo.jobs.admit({kind:"tv",requestId:r.requestId,reason:"initial",seasons:true});
    return r.targetId;
  }
  const episodes=(target:number)=>f.repo.tv.activeEpisodes(target);
  async function run(target:number,count:number) {
    const tick=operationDispatcher({...f.context,tvServices:tv.services});
    for (let n=0;n<12 && episodes(target).length<count;n++) {
      f.repo.operations.signalTransfers();
      await tick();
    }
    expect(episodes(target)).toHaveLength(count);
  }
  function proofs(target:number) {
    return f.repo.db.query<{publisher:string;object:string;link:string},[string]>(`
      SELECT p.publisher_id publisher,r.publication->>'$.result.proof'->>'$.output.object' object,
        r.publication->>'$.result.proof'->>'$.output.link' link
      FROM lifecycle_publications p JOIN lifecycle_playback_records r USING(item_id,version_id,publisher_id)
      WHERE p.status='active' AND p.item_id GLOB ? ORDER BY p.item_id`).all("tv:"+target+":*");
  }
  return {tv,keys,alternate,request,episodes,run,proofs,
    providers:()=>videoProviders({tv:tv.services,entry:()=>f.repo.tv.entries()[0]!})};
}

test("TV progress retains every outstanding episode poll while a sibling is being observed",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  const keys=s.keys.slice(0,2);
  const hashes=keys.map((key,i)=>s.tv.addRelease("part"+i,[key],{stalled:true}).infoHash!).sort();
  s.request(keys);
  const tick=()=>operationDispatcher({...f.context,tvServices:s.tv.services})();
  await tick();
  expect(s.tv.sourceAdds).toBe(2);
  const owner=f.repo.tv.showDownloadingAcquisitions(f.repo.tv.entries()[0]!.id)[0]!.id;
  const samples=()=>videoSamples(f.db,"tv",[owner]).get(owner)?.managed?.map(t=>t.native_id).sort();
  expect(samples()).toEqual(hashes);
  await f.reopen();
  const inspect=s.tv.services.client.inspect.bind(s.tv.services.client);
  let observed=false;
  s.tv.services.client.inspect=async ref=>{
    expect(ref.nativeId).toBe(hashes[0]!);
    expect(samples()).toEqual(hashes);
    observed=true;
    return inspect(ref);
  };
  expect(f.repo.operations.signalTransfers("torrent:"+hashes[0])).toBe(1);
  await tick();
  expect(observed).toBe(true);
  await f.reopen();
  // A stale timer cannot signal a newer poll. Neither a cached list on
  // the timer nor the original decision payload supplies the live set.
  const id="acquisition:tv:"+owner;
  const cursor=f.repo.operations.get(id)!.state_json!;
  expect(JSON.parse(cursor)).not.toHaveProperty("polls");
  f.db.run("UPDATE operations SET state_json=json_set(state_json,'$.turn',-1) WHERE id=?",[id]);
  expect(f.repo.operations.signalTransfers("torrent:"+hashes[1])).toBe(0);
  f.db.run("UPDATE operations SET state_json=? WHERE id=?",[cursor,id]);
  expect(f.db.run("UPDATE lifecycle_engine_events SET decision='{}' WHERE acquisition_id=?",["tv:"+owner]).changes)
    .toBeGreaterThan(0);
  expect(samples()).toEqual(hashes);
  expect(f.repo.operations.signalTransfers("torrent:"+hashes[1])).toBe(1);
});

test("a second TV policy publishes its own verified season from a measured pack without another transfer",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  s.tv.addPack("first",s.keys);
  const first=s.request(s.keys);
  await s.run(first,3);
  const initial=s.proofs(first);
  expect(initial).toHaveLength(3);
  const {searches,snatches,probes}=s.tv.stats;
  s.tv.clearOffers();
  const second=s.request(s.keys,s.alternate);
  expect(second).not.toBe(first);
  await s.run(second,3);
  await f.reopen();
  expect(s.tv.stats).toMatchObject({searches,snatches,probes});
  expect(s.tv.sourceAdds).toBe(1);
  expect(s.episodes(second)).toEqual(s.episodes(first));
  expect(s.proofs(first)).toEqual(initial);
  const current=s.proofs(second);
  expect(current).toHaveLength(3);
  const store=new LifecycleStore(f.repo.db);
  const sharedVersion="tv:"+s.episodes(first)[0]!.version_id;
  expect(store.versionSources(sharedVersion,initial[0]!.publisher)).toHaveLength(1);
  const db=f.repo.db;
  const alias="tv:"+second+":"+s.episodes(second)[0]!.episode_id;
  const rollback=Error("restore alias proof");
  expect(()=>db.transaction(()=>{
    expect(db.run("DELETE FROM lifecycle_acquisition_items WHERE acquisition_id=? AND item_id=? AND reserved=0",
      [initial[0]!.publisher,alias]).changes).toBe(1);
    expect(()=>store.versionSources(sharedVersion,initial[0]!.publisher)).toThrow("Unrelated staged source");
    throw rollback;
  })()).toThrow(rollback);
  expect(f.repo.tv.requestCards(f.user.id).map(c=>c.availableEpisodes)).toEqual([3,3]);
  for (const [i,proof] of current.entries()) {
    expect(proof.publisher).not.toBe(initial[i]!.publisher);
    expect(proof.object).toBe(initial[i]!.object);
    expect(proof.link).not.toBe(initial[i]!.link);
    expect(lstatSync(proof.link).isSymbolicLink()).toBe(true);
    expect(realpathSync(proof.link)).toBe(proof.object);
    expect(realpathSync(initial[i]!.link)).toBe(proof.object);
  }
});

test("pending shared publication keeps its exact grant across restart and upgrade",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  const keys=s.keys.slice(0,1);
  s.tv.addPack("first",keys);
  const first=s.request(keys);
  await s.run(first,1);
  expect(f.db.query("SELECT * FROM lifecycle_shared_publications").all()).toEqual([]);
  s.tv.clearOffers();
  const second=s.request(keys,s.alternate);
  let checked=0;
  s.tv.services.library.verify=async()=>{ checked++; return false; };
  const tick=operationDispatcher({...f.context,tvServices:s.tv.services});
  for (let i=0;i<10 && !checked;i++) await tick();
  expect(checked).toBeGreaterThan(0);
  expect(s.episodes(second)).toHaveLength(0);
  const pending=typedAll(f.db,stagedShares());
  expect(pending).toHaveLength(1);
  const {publisher,version,item,storage}=pending[0]!;
  const original=s.episodes(first)[0]!;
  expect(item).toBe("tv:"+second+":"+original.episode_id);
  expect(storage).toBe("tv:"+original.version_id);
  expect(publisher).not.toBe(s.proofs(first)[0]!.publisher);

  const path=join(f.root,"pending.sqlite");
  previousDatabase(f.db,path).close();
  using upgraded=openDatabase(path);
  const stages=journal(upgraded,publisher).read().flatMap(row=>row.decision ?
    (JSON.parse(row.decision) as Decision).changes : []);
  const stage=stages.find(c=>c.kind==="stage-version" && c.version.id===version);
  if (stage?.kind!=="stage-version" || !stage.version.reusedFrom) throw Error("Missing shared stage");
  // A completed decision can disappear without losing private publication authority.
  expect(upgraded.run("UPDATE lifecycle_engine_events SET decision='{}' WHERE acquisition_id=?",[publisher]).changes)
    .toBeGreaterThan(0);
  expect(typedAll(upgraded,stagedShares(publisher))).toEqual(pending);
  upgraded.transaction(()=>{
    const retire={kind:"retire",version} as const;
    projectSharedPublications(upgraded,s.proofs(first)[0]!.publisher,[retire]);
    expect(typedAll(upgraded,stagedShares(publisher))).toEqual(pending);
    projectSharedPublications(upgraded,publisher,[retire]);
    expect(typedAll(upgraded,stagedShares())).toEqual([]);
    projectSharedPublications(upgraded,publisher,[stage]);
    expect(typedAll(upgraded,stagedShares())).toEqual(pending);
    const crossed={...stage,version:{...stage.version,reusedFrom:{...stage.version.reusedFrom!,publication:"another"}}};
    expect(()=>projectSharedPublications(upgraded,publisher,[crossed])).toThrow("Changed shared publication");
    expect(typedAll(upgraded,stagedShares())).toEqual(pending);
    upgraded.run("UPDATE lifecycle_acquisition_items SET reserved=0 WHERE acquisition_id=? AND item_id=?",[publisher,item]);
    expect(typedAll(upgraded,stagedShares())).toEqual([]);
  })();

  await f.reopen();
  expect(typedAll(f.db,stagedShares(publisher))).toEqual(pending);
  s.tv.services.library.verify=async()=>true;
  try {
    setSystemTime(Date.now()+60_000);
    await s.run(second,1);
  } finally { setSystemTime(); }
  expect(s.episodes(second)).toEqual(s.episodes(first));
  expect(s.tv.sourceAdds).toBe(1);
  expect(f.db.query("SELECT * FROM lifecycle_shared_publications").all()).toEqual([]);
});

test("a TV request combines already verified episodes and a remote remainder under one publisher",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  s.tv.addPack("first",s.keys.slice(0,2));
  const first=s.request(s.keys.slice(0,2));
  await s.run(first,2);
  s.tv.clearOffers();
  const last=s.tv.addPack("last",s.keys.slice(2));
  const second=s.request(s.keys,s.alternate);
  await s.run(second,3);
  const versions=s.episodes(second);
  expect(versions.slice(0,2)).toEqual(s.episodes(first));
  expect(versions[2]!.version_id).not.toBe(versions[0]!.version_id);
  const current=s.proofs(second);
  expect(current).toHaveLength(3);
  expect(new Set(current.map(p=>p.publisher)).size).toBe(1);
  expect(s.tv.stats).toMatchObject({snatches:2,probes:3});
  expect(s.tv.sourceAdds).toBe(2);
  expect(s.tv.inspectedHashes).toContain(last.infoHash);
  const store=new LifecycleStore(f.repo.db);
  const remote="tv:"+versions[2]!.version_id;
  const owner=current[2]!.publisher;
  const db=f.repo.db;
  expect(store.versionSources(remote,owner)).toHaveLength(1);
  const items=versions.map(v=>"tv:"+second+":"+v.episode_id);
  const expected={items:items.slice(2),remainingItems:[],sharedItems:items.slice(0,2)};
  const grant=db.query<{handoff:string},[string]>("SELECT handoff FROM lifecycle_publish_grants WHERE acquisition_id=?").get(owner)!;
  expect(JSON.parse(grant.handoff)).toEqual(expected);
  for (const sharedItems of [[items[0]], [items[0],items[0]], items, "wrong"]) {
    const rollback=Error("restore handoff");
    expect(()=>db.transaction(()=>{
      db.run("UPDATE lifecycle_publish_grants SET handoff=? WHERE acquisition_id=?",[JSON.stringify({...expected,sharedItems}),owner]);
      expect(()=>store.versionSources(remote,owner)).toThrow("Unrelated staged source");
      throw rollback;
    })()).toThrow(rollback);
  }
});

test("a missing TV receipt cannot borrow another episode's evidence and a wrong quality cannot authorize sharing",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  const keys=s.keys.slice(0,2);
  s.tv.addPack("first",keys);
  const first=s.request(keys);
  await s.run(first,2);
  s.tv.clearOffers();
  const damaged="tv:"+first+":"+s.episodes(first)[0]!.episode_id;
  expect(f.repo.db.run("DELETE FROM lifecycle_playback_records WHERE item_id=?",[damaged]).changes).toBe(1);
  const second=s.request(keys,s.alternate);
  await s.run(second,1);
  expect(s.episodes(second)).toEqual(s.episodes(first).slice(1));
  const before=s.tv.stats.searches;
  const strict=s.request(keys,{...policy,tiers:policy.tiers.filter(t=>t.resolution===1080)});
  await operationDispatcher({...f.context,tvServices:s.tv.services})();
  expect(s.tv.stats.searches).toBeGreaterThan(before);
  expect(s.episodes(strict)).toEqual([]);
  expect(s.tv.sourceAdds).toBe(1);
});

test("a TV handoff revalidates earlier episodes when the last destination verifies",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  const keys=s.keys.slice(0,2);
  s.tv.addPack("first",keys);
  const first=s.request(keys);
  await s.run(first,2);
  s.tv.clearOffers();
  const damaged="tv:"+first+":"+s.episodes(first)[0]!.episode_id;
  let checked=0;
  s.tv.services.library.verify=async()=>{
    if (++checked===2)
      expect(f.repo.db.run("DELETE FROM lifecycle_playback_records WHERE item_id=?",[damaged]).changes).toBe(1);
    return true;
  };
  const second=s.request(keys,s.alternate);
  await s.run(second,1);
  expect(checked).toBe(2);
  expect(s.episodes(second)).toEqual(s.episodes(first).slice(1));
  expect(s.proofs(second)).toHaveLength(1);
  const owner=s.proofs(second)[0]!.publisher;
  const db=f.repo.db;
  expect(db.query("SELECT handoff,continuation FROM lifecycle_publish_grants WHERE acquisition_id=?").get(owner))
    .toEqual({handoff:null,continuation:JSON.stringify(["tv:"+second+":"+s.episodes(first)[0]!.episode_id])});
  // The original acquisition must explain the lost source without
  // reading today's library or using the stored decision as its own input.
  const rows=journal(db,owner).read();
  for (const [index,row] of rows.entries()) {
    const {state,input}=restore(owner,[...rows.slice(0,index),{...row,decision:null}]);
    expect(step(state,input)).toEqual(JSON.parse(row.decision!));
  }
  // The current retirement alone explains why the handoff narrowed. It is
  // never permission to stage the sibling's files, even after a restart.
  const retired=typedAll(db,stagedShares(owner,true));
  expect(retired).toHaveLength(1);
  expect(retired[0]!.item).toBe("tv:"+second+":"+s.episodes(first)[0]!.episode_id);
  const path=join(f.root,"retired.sqlite");
  previousDatabase(db,path).close();
  using upgraded=openDatabase(path);
  upgraded.run("UPDATE lifecycle_engine_events SET decision='{}' WHERE acquisition_id=?",[owner]);
  expect(typedAll(upgraded,stagedShares(owner,true))).toEqual(retired);
  expect(typedAll(upgraded,stagedShares(owner))).toEqual([]);
  // Without the direct fact the same handoff is unsafe, even with its entire journal.
  expect(()=>db.transaction(()=>{
    expect(db.run("DELETE FROM lifecycle_shared_publications WHERE acquisition_id=?",[owner]).changes).toBe(1);
    projectContinuation(db,{familyIdentities:builtinIdentities},owner);
  })()).toThrow("Missing or mixed continuation grant");
  expect(s.tv.sourceAdds).toBe(1);
});

test("a shared episode and two fresh transfers retain independently provable origins",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  s.tv.addPack("first",s.keys.slice(0,1));
  const first=s.request(s.keys.slice(0,1));
  await s.run(first,1);
  s.tv.clearOffers();
  s.tv.addPack("middle",s.keys.slice(1,2));
  s.tv.addPack("final",s.keys.slice(2));
  const second=s.request(s.keys,s.alternate);
  await s.run(second,3);
  const versions=s.episodes(second);
  expect(versions[0]).toEqual(s.episodes(first)[0]!);
  expect(versions[1]!.version_id).toBe(versions[2]!.version_id);
  expect(versions[1]!.version_id).not.toBe(versions[0]!.version_id);
  expect(s.tv.sourceAdds).toBe(3);
  const store=new LifecycleStore(f.repo.db);
  const remote="tv:"+versions[1]!.version_id;
  expect(store.versionSources(remote,s.proofs(second)[1]!.publisher)).toHaveLength(2);
  const files=store.reuseFiles(versions.map(v=>"tv:"+second+":"+v.episode_id));
  expect(files.size).toBe(3);
});

test("a combined episode file keeps one stable Plex link per sharing policy",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  const keys=s.keys.slice(0,2);
  s.tv.addRelease("combined",keys);
  const first=s.request(keys);
  await s.run(first,2);
  const before=s.proofs(first);
  expect(before[0]!.link).toBe(before[1]!.link);
  expect(before[0]!.link).toContain("S02E01-E02");
  s.tv.clearOffers();
  const second=s.request(keys,s.alternate);
  await s.run(second,2);
  const after=s.proofs(second);
  expect(after[0]!.link).toBe(after[1]!.link);
  expect(after[0]!.link).toContain("S02E01-E02");
  expect(after[0]!.link).not.toBe(before[0]!.link);
  expect(realpathSync(after[0]!.link)).toBe(before[0]!.object);
  const roots=tvRoots(f.settings.tv.managedRoot,f.settings.tv.plexViewPath);
  expect(tvViewEntries(f.repo.tv,roots).map(v=>join(roots.viewRoot,v.relativePath))).toEqual([before[0]!.link,after[0]!.link]);
  expect(s.tv.sourceAdds).toBe(1);
});

test("one requested episode cannot authorize a combined file that also exposes a sibling",async()=>{
  await using f=await fixture();
  const s=series(f);
  using ports=s.providers();
  const keys=s.keys.slice(0,2);
  s.tv.addRelease("combined",keys);
  const first=s.request(keys);
  await s.run(first,2);
  const before=s.proofs(first);
  s.tv.clearOffers();
  const searches=s.tv.stats.searches;
  const second=s.request(keys.slice(1),s.alternate);
  await operationDispatcher({...f.context,tvServices:s.tv.services})();
  expect(s.tv.stats.searches).toBeGreaterThan(searches);
  expect(s.episodes(second)).toEqual([]);
  expect(s.proofs(first)).toEqual(before);
  expect(s.tv.sourceAdds).toBe(1);
});
