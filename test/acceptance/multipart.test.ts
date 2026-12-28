import { forBookAdmission, forPreferredAudioManifestationsForBooks } from "../fixtures/inputs";
import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import { readFile } from "node:fs/promises";
import { provenFiles } from "@podible/lifecycle/store";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import * as service from "../../src/library/service";
import { tvRoots, tvViewEntries } from "../../src/tv/publication";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { threeVolumes } from "../fixtures/three-volumes";
import { catalog, fixtureServices } from "../fixtures/tv-services";
import { model } from "../fixtures/model";
import { preferredAudioManifestationsForBooks } from "../../src/library/media";
import { createPodibleFetchHandler } from "../../src/http";
import { hashSessionToken } from "../../src/auth";

function expectProgress(f:ReturnType<typeof threeVolumes>, owner:number, completed:number[]) {
  const downloads = f.repo.downloads.listDownloads(owner);
  expect(f.db.query("SELECT receipt,kind FROM operations WHERE kind='acquisition' AND id LIKE 'acquisition:discovery:%'").values()).toEqual([[owner,"acquisition"]]);
  expect(downloads.map(row=>row.info_hash)).toEqual(f.hashes);
  expect(downloads.map(row=>JSON.parse(f.repo.transfers.byId(row.registration_id!)!.observation_json!).complete))
    .toEqual(f.hashes.map((_,i)=>completed.includes(i)));
  for (const row of downloads) {
    const output = f.repo.assets.findAssetByProducer(owner,row.part);
    if (completed.includes(row.part)) expect(output?.source_release_id).toBe(row.release_id);
    else expect(output).toBeNull();
  }
  if (completed.length === f.hashes.length) {
    expect(f.repo.jobs.getJob(owner)).toMatchObject({type:"acquisition",status:"succeeded"});
  } else {
    const run = f.repo.jobs.getJobExecution(owner)!.run_id;
    expect(f.repo.operations.get(run)).toMatchObject({stage:"observe-transfer",status:"waiting"});
  }
}

test("the reader hears each part once in edition order after the middle transfer returns", async () => {
  const audio = [220,440,660].map(frequency=>{
    const result = Bun.spawnSync(["ffmpeg","-loglevel","error","-f","lavfi","-i",
      "sine=frequency="+frequency+":duration=0.3","-c:a","libmp3lame","-f","mp3","pipe:1"]);
    expect(result.exitCode).toBe(0);
    return result.stdout;
  });
  using f = threeVolumes(audio);
  f.settings.agents.apiKey = "fixture";
  f.repo.settings.updateSettings(f.settings);
  const search = spyOn(service,"runSearchBatch").mockResolvedValue({
    results:f.parts.map(({torrentBytes,...part},i)=>({...part,guid:part.providerGuid,
      title:"Three volumes An Author English "+part.title+" MP3",mediaType:"audio" as const,
      sizeBytes:audio[i]!.length,seeders:10-i,leechers:0,raw:{}})),failures:[],
  });
  const review = model([
    {primaryQuery:"Three volumes An Author",alternateQuery:null},
    {selections:[{parts:[0,1,2]}],confidence:1,reason:"Three volumes of the same recording"},
    ...audio.map(()=>({selectedIndices:[0],confidence:1,reason:"Single MP3"})),
  ]);
  const tick = () => operationDispatcher({db: f.repo.db,getSettings:()=>f.settings,
    bookTorrentClient:f.client,modelProvider:review.provider,downloadNetworkAvailable:async()=>true,onLog(){}})();
  try {
    const owner = f.repo.jobs.acquisitionReceipt(service.admitBookFormats(forBookAdmission(f.repo),f.book.id,["audio"]).acquisitionId!);
    expect(await tick()).toBe(true);
    f.reopen();
    const completed:number[] = [];
    for (const i of [2,0,1]) {
      expect(preferredAudioManifestationsForBooks(forPreferredAudioManifestationsForBooks(f.repo))).toHaveLength(0);
      f.complete(i);
      expect(f.signal(i)).toBe(1);
      expect(await tick()).toBe(true);
      f.reopen();
      completed.push(i);
      expectProgress(f,owner,completed);
    }
    const available = preferredAudioManifestationsForBooks(forPreferredAudioManifestationsForBooks(f.repo));
    expect(available).toHaveLength(1);
    const {manifestation,containers} = available[0]!;
    expect(containers).toHaveLength(3);
    f.repo.identity.createSession(f.reader.id,hashSessionToken("fixture"),new Date(Date.now()+60000).toISOString());
    const handle = createPodibleFetchHandler(f.repo.db,Date.now());
    const listen = (range?:string) => handle(new Request("http://localhost/stream/m/"+manifestation.id+".mp3",
      {headers:{cookie:"podible_session=fixture",...range ? {range} : {}}}));
    const stream = await listen();
    expect(stream.ok).toBe(true);
    const body = Buffer.from(await stream.arrayBuffer());
    for (const range of ["bytes=0-31","bytes=32-63"]) expect((await (await listen(range)).arrayBuffer()).byteLength).toBe(32);
    const store = f.repo.itemJobs.store, item = "audio:"+f.book.id;
    expect(store.usage(item,"book:"+manifestation.id).days).toBe(1);
    expect(store.history(item).filter(e=>e.event==="accessed")).toHaveLength(1);
    let end = 0;
    for (const volume of audio) {
      // The reader replaces the MP3 tags, not the encoded audio.
      const frames = volume.subarray(256);
      const offset = body.indexOf(frames);
      expect(offset).toBeGreaterThanOrEqual(end);
      expect(body.lastIndexOf(frames)).toBe(offset);
      end = offset + frames.length;
    }
    expect(search).toHaveBeenCalledTimes(1);
    expect(f.client.adds).toEqual(f.hashes);
  } finally {search.mockRestore();}
});

test("three torrents supply one edition while one pack supplies ten episodes across restart", async () => {
  using f = threeVolumes();
  const root = join(f.root,"tv");
  const tv = fixtureServices(root);
  f.settings.tv = {...f.settings.tv,managedRoot:root,plexViewPath:"/data/views/plex/tv"};
  f.settings.agents.apiKey = "fixture";
  f.repo.settings.updateSettings(f.settings);
  const entry = catalog();
  entry.episodes = Array.from({length:10},(_,i)=>({
    key:"tvdb:"+(201+i),title:"Episode "+(i+1),airDate:"2019-01-01",runtimeMinutes:24,
    numbering:[{scheme:"tvdb:aired",season:2,episode:i+1,absolute:13+i,source:"fixture"}],
  }));
  const keys = entry.episodes.map(ep=>ep.key);
  const pack = tv.addPack("season",keys);
  const review = model([
    {primaryQuery:"Three volumes An Author",alternateQuery:null},
    {selections:[{parts:[0,1,2]}],confidence:1,reason:"Three volumes in reading order"},
    ...f.parts.map(()=>({selectedIndices:[0],confidence:1,reason:"Single PDF"})),
  ]);
  const search = spyOn(service,"runSearchBatch").mockResolvedValue({
    results:f.parts.map(({torrentBytes,...part},i)=>({...part,guid:part.providerGuid,
      title:"Three volumes An Author English "+part.title+" PDF",mediaType:"ebook" as const,
      sizeBytes:100,seeders:10-i,leechers:0,raw:{}})),failures:[],
  });
  const tick = () => operationDispatcher({db: f.repo.db,getSettings:()=>f.settings,
    tvServices:tv.services,bookTorrentClient:f.client,modelProvider:review.provider,
    downloadNetworkAvailable:async()=>true,onLog(){}})();
  const drain = async () => {
    for (let i=0;i<30;i++) if (!await tick()) return;
    throw new Error("Unexpected repeated dispatch");
  };
  try {
    const owner = f.repo.jobs.acquisitionReceipt(service.admitBookFormats(forBookAdmission(f.repo),f.book.id,["ebook"]).acquisitionId!);
    const submitted:string[] = [];
    f.client.beforeAdd = hash => {
      submitted.push(hash);
      if (hash === f.hashes[1]) f.client.failAddReplyOnce = true;
    };
    await expect(tick()).rejects.toThrow("Lost add acknowledgment");
    expect(submitted).toEqual(f.hashes.slice(0,2));
    f.reopen();
    const snapshot = f.client.records.get(f.hashes[1]!)!.snapshot;
    const expected = snapshot.location;
    snapshot.location = {...expected,relativePath:"unrelated"};
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[f.repo.jobs.getJobExecution(owner)!.run_id]);
    await expect(tick()).rejects.toThrow("Interrupted registration changed identity or layout");
    expect(submitted).toEqual(f.hashes.slice(0,2));
    snapshot.location = expected;
    f.reopen();
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[f.repo.jobs.getJobExecution(owner)!.run_id]);
    const request = f.repo.tv.request(f.reader.id,entry,defaultVideoQualityPolicy,keys);
    const batches = f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", seasons: true }).all;
    expect(batches).toHaveLength(1);
    await drain();
    expect(f.client.adds).toEqual(f.hashes);
    expect(tv.sourceAdds).toBe(1);
    f.reopen();
    const completed:number[] = [];
    for (const i of [2,0,1]) {
      expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
      f.complete(i);
      expect(f.signal(i)).toBe(1);
      await drain();
      f.reopen();
      completed.push(i);
      expectProgress(f,owner,completed);
    }
    const edition = f.repo.assets.editions(f.book.id).ebook!;
    expect(edition.containers).toHaveLength(3);
    const version = "book:"+edition.manifestation.id;
    expect(f.db.query(`SELECT c.owner_job_id,p.position,p.writer_job_id
      FROM lifecycle_choices c JOIN lifecycle_choice_parts p ON p.choice_id=c.id
      WHERE c.version_id=? ORDER BY p.position`).values(version))
      .toEqual(f.hashes.map((_,i)=>[owner,i,owner]));
    expect(f.db.query(`SELECT j.id,j.type,o.status FROM jobs j JOIN job_executions e ON e.job_id=j.id
      JOIN operations o ON o.id=e.run_id WHERE j.type IN ('acquire','download','import')`).values())
      .toEqual([[owner,"acquire","done"]]);
    expect(f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE version_id=? AND status='active'")
      .values(version)).toEqual([["discovery:"+owner]]);
    const origins = () => f.db.query(`SELECT item_id,file_id,native_id FROM (${provenFiles})
      WHERE version_id=? ORDER BY position`).values(version);
    expect(origins()).toEqual(edition.containers.map((asset,i) => [
      "ebook:"+f.book.id,"asset:"+f.repo.assets.getAssetFiles(asset.id)[0]!.id,f.hashes[i]!,
    ]));
    const episodes = f.repo.tv.activeEpisodes(request.targetId);
    expect(episodes).toHaveLength(10);
    const mappings = f.db.query(`SELECT item_id,file_id,native_id FROM (${provenFiles})
      WHERE version_acquisition_id=? ORDER BY item_id`).values(batches[0]!.acquisition.id);
    expect(mappings).toHaveLength(10);
    expect(new Set(mappings.map(row=>row[1])).size).toBe(10);
    expect(mappings.map(row=>[row[0],row[2]])).toEqual(request.episodeIds
      .map(id=>"tv:"+request.targetId+":"+id).sort().map(item=>[item,pack.infoHash]));
    const roots = tvRoots(root,f.settings.tv.plexViewPath);
    const views = tvViewEntries(f.repo.tv,roots);
    expect(views).toHaveLength(keys.length);
    for (const [i,id] of request.episodeIds.entries()) {
      const view = views.find(v=>v.itemIds.includes("tv:"+request.targetId+":"+id))!;
      expect(await readFile(join(roots.viewRoot,view.relativePath),"utf8")).toBe("synthetic whole episode "+keys[i]);
    }
    expect(submitted).toEqual(f.hashes);
    expect(search).toHaveBeenCalledTimes(1);
    expect(f.client.adds).toEqual(f.hashes);
    expect(tv.sourceAdds).toBe(1);
    expect(f.db.run("DELETE FROM lifecycle_file_sources WHERE version_id=? AND file_id=?",
      [version,origins()[1]![1]!]).changes).toBe(1);
    expect(origins()).toEqual([]);
  } finally {search.mockRestore();}
});
