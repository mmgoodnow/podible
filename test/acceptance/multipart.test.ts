import { forBookAdmission, forPreferredAudioManifestationsForBooks } from "../fixtures/inputs";
import { expect, test, setSystemTime } from "bun:test";
import { join } from "node:path";
import { readFile } from "node:fs/promises";
import { journal } from "@podible/lifecycle/engine-journal";
import { restore } from "../../src/runtime/lifecycle-session";
import { provenFiles } from "@podible/lifecycle/store";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import * as service from "../../src/library/service";
import { tvRoots, tvViewEntries } from "../../src/tv/publication";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { recording, threeVolumes } from "../fixtures/three-volumes";
import { catalog, fixtureServices } from "../fixtures/tv-services";
import { videoProviders } from "../fixtures/video-providers";
import { preferredAudioManifestationsForBooks } from "../../src/library/media";
import { createPodibleFetchHandler } from "../../src/http";
import { hashSessionToken } from "../../src/auth";
import { exercise, originalParts, replacement } from "../architecture/lifecycle-book-upgrade";
import { listeningKey, resumeAt, savePosition } from "../../web/src/listening";

function stateOf(f:ReturnType<typeof threeVolumes>, source:string) {
  return restore(source,journal(f.db,source).read()).state;
}

function expectProgress(f:ReturnType<typeof threeVolumes>, owner:number, completed:number[]) {
  const source = f.owner(0);
  const state = stateOf(f,source);
  const registrations = f.db.query<{id:string;hash:string;offer:string},[string]>(`
    SELECT t.id,t.native_id AS hash,t.offer_key AS offer FROM lifecycle_source_pairs p
    JOIN lifecycle_transfers t ON t.id=p.transfer_id WHERE p.acquisition_id=?
    ORDER BY t.registration_id`).all(source);
  expect(f.db.query("SELECT receipt,kind FROM operations WHERE kind='acquisition' AND id LIKE 'acquisition:discovery:%'").values()).toEqual([[owner,"acquisition"]]);
  expect(registrations.map(r => r.hash)).toEqual(f.hashes);
  expect(state.transfers).toHaveLength(f.hashes.length);
  for (const [i, row] of registrations.entries()) {
    const done = completed.includes(i);
    expect(state.transfers.find(t => t.id === row.id)).toMatchObject({
      release:row.offer, state:done ? "seeding" : "receiving", members:[{index:0,complete:done}],
    });
    const inspections = state.inspections.filter(o => o.transfer === row.id);
    expect(inspections).toHaveLength(done ? 1 : 0);
    if (done) {
      const proof = inspections[0]!;
      expect(proof.input.release).toBe(row.offer);
      const binding = proof.bindings[0]!;
      const file = state.files.find(file => file.id === binding.file && file.revision === binding.revision);
      expect(file?.pathRef).toBe(f.client.records.get(row.hash)!.files[0]!.path);
    }
  }
  if (completed.length === f.hashes.length) {
    expect(f.op(0).status).toBe("done");
    const version = state.versions.find(v => v.status === "active")!;
    expect(f.db.query(`SELECT native_id FROM (${provenFiles}) WHERE version_acquisition_id=?
      ORDER BY position`).values(source).flat()).toEqual(f.hashes);
    expect(version.content.kind).toBe("parts");
  } else {
    expect(f.op(0)).toMatchObject({stage:"run",status:"waiting"});
    expect(state.publications).toEqual([]);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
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
  const owner = await f.automatic();
  f.expectGroup();
  f.reopen();
  const completed:number[] = [];
  expectProgress(f,owner,completed);
  for (const i of [2,0,1]) {
    expect(preferredAudioManifestationsForBooks(forPreferredAudioManifestationsForBooks(f.repo))).toHaveLength(0);
    f.complete(i);
    const wake = stateOf(f,f.owner(i)).wakes.find(w => w.subject === "torrent:"+f.client.id+":"+f.hashes[i]);
    setSystemTime(Date.parse(wake!.at)+1);
    expect(await f.tick()).toBe(true);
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
  expect(f.searches).toBe(1);
  expect(f.client.adds).toEqual(f.hashes);
});

test("three torrents supply one edition while one pack supplies ten episodes across restart", async () => {
  using f = recording();
  const root = join(f.root,"tv");
  f.settings.tv = {...f.settings.tv,managedRoot:root,plexViewPath:"/data/views/plex/tv"};
  f.repo.settings.updateSettings(f.settings);
  const entry = catalog();
  entry.episodes = Array.from({length:10},(_,i)=>({
    key:"tvdb:"+(201+i),title:"Episode "+(i+1),airDate:"2019-01-01",runtimeMinutes:24,
    numbering:[{scheme:"tvdb:aired",season:2,episode:i+1,absolute:13+i,source:"fixture"}],
  }));
  const tv = fixtureServices(root,undefined,entry);
  const keys = entry.episodes.map(ep=>ep.key);
  const pack = tv.addPack("season",keys);
  using ports = videoProviders({tv:tv.services,entry:()=>f.repo.tv.entries()[0]!},f.provider);
  const tick = () => operationDispatcher({db: f.repo.db,getSettings:()=>f.settings,tvServices:tv.services,onLog(){}})();
  const drain = async () => {
    for (let i=0;i<30;i++) if (!await tick()) return;
    throw new Error("Unexpected repeated dispatch");
  };
  const source = service.admitBookFormats(forBookAdmission(f.repo),f.book.id,["audio"]).acquisitionId!;
  const owner=f.repo.jobs.acquisitionReceipt(source);
  const submitted:string[] = [];
  f.client.beforeAdd = hash => {
    submitted.push(hash);
    if (hash === f.hashes[1]) f.client.failAddReplyOnce = true;
  };
  const advance = () => setSystemTime(f.repo.operations.get("acquisition:"+source)!.due_ms+1);
  const finish = (index:number) => {
    expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
    f.complete(index);
    const wake = stateOf(f,source).wakes.find(w => w.subject === "torrent:"+f.client.id+":"+f.hashes[index]);
    setSystemTime(Date.parse(wake!.at)+1);
  };
  // Part two must be submitted before part one finishes. Losing its reply
  // must not allow part three to start until reconciliation succeeds.
  await expect(tick()).rejects.toThrow("Lost add acknowledgment");
  expect(submitted).toEqual(f.hashes.slice(0,2));
  f.reopen();
  const snapshot = f.client.records.get(f.hashes[1]!)!.snapshot;
  const expected = snapshot.location;
  snapshot.location = {...expected,relativePath:"unrelated"};
  advance();
  await expect(tick()).rejects.toThrow("Transfer identity or destination mismatch");
  expect(submitted).toEqual(f.hashes.slice(0,2));
  snapshot.location = expected;
  f.reopen();
  advance();
  const request = f.repo.tv.request(f.reader.id,entry,defaultVideoQualityPolicy,keys);
  const batches = f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", seasons: true }).all;
  expect(batches).toHaveLength(1);
  await drain();
  expect(submitted).toEqual(f.hashes);
  expect(f.client.resumes.filter(hash=>hash===f.hashes[1])).toHaveLength(1);
  f.reopen();
  for (const i of [2,0,1]) {
    finish(i);
    await drain();
    f.reopen();
  }
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.client.resumes).toEqual(f.hashes);
  const transfers = f.db.query(`SELECT t.native_id FROM lifecycle_source_pairs p
    JOIN lifecycle_transfers t ON t.id=p.transfer_id WHERE p.acquisition_id=?
    ORDER BY t.registration_id`).values(source);
  expect(transfers).toEqual(f.hashes.map(hash=>[hash]));
  const edition = f.repo.assets.editions(f.book.id).audio!;
  expect(edition.containers).toHaveLength(3);
  const version = "book:"+edition.manifestation.id;
  expect(f.db.query(`SELECT c.owner_acquisition_id,p.position,p.writer_acquisition_id
    FROM lifecycle_choices c JOIN lifecycle_choice_parts p ON p.choice_id=c.id
    WHERE c.version_id=? ORDER BY p.position`).values(version))
    .toEqual(f.hashes.map((_,i)=>[source,i,source]));
  expect(f.db.query("SELECT receipt,kind,status FROM operations WHERE id=?").values("acquisition:"+source))
    .toEqual([[owner,"acquisition","done"]]);
  expect(f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE version_id=? AND status='active'")
    .values(version)).toEqual([[source]]);
  const origins = () => f.db.query(`SELECT item_id,file_id,native_id FROM (${provenFiles})
    WHERE version_id=? ORDER BY position`).values(version);
  expect(origins()).toEqual(edition.containers.map((asset,i) => [
    "audio:"+f.book.id,"asset:"+f.repo.assets.getAssetFiles(asset.id)[0]!.id,f.hashes[i]!,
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
  expect(f.searches).toBe(1);
  expect(f.client.adds).toEqual(f.hashes);
  expect(tv.sourceAdds).toBe(1);
  expect(f.db.run("DELETE FROM lifecycle_file_sources WHERE version_id=? AND file_id=?",
    [version,origins()[1]![1]!]).changes).toBe(1);
  expect(origins()).toEqual([]);
});


test("the reader resumes the same performance after a verified multipart replacement and restart", () =>
  exercise("multipart-resume", async ({app, id, poll, unchanged, baseline}, f) => {
    const positions = new Map<string,string>();
    const storage = {
      getItem: (key:string) => positions.get(key) ?? null,
      setItem: (key:string, value:string) => { positions.set(key,value); },
    };
    const audio = async () => (await app.rpc("library.get",{bookId:id})).book.playback.audio;
    const old = await audio();
    expect(old.recordingKey).toBeString();
    const key = listeningKey(f.user.id,id,old);
    savePosition(key,42.5,storage);
    expect(await app.stream(old.streamUrl,"before-resume",[42.5],"mp3")).toEqual([4]);
    await poll(replacement,"crash-before-extension");
    await unchanged();
    expect(listeningKey(f.user.id,id,await audio())).toBe(key);
    await app.run();
    const current = await audio();
    expect(current.streamUrl).not.toBe(old.streamUrl);
    expect(current.manifestationId).not.toBe(old.manifestationId);
    const restored = listeningKey(f.user.id,id,current);
    expect(restored).toBe(key);
    const position = resumeAt(restored,current.durationMs / 1000,storage);
    expect(position).toBe(42.5);
    expect(await app.stream(current.streamUrl,"after-resume",[position])).toEqual([2]);
    expect(app.count("accepted")).toBe(baseline.accepted+2);
    expect(app.notices()).toBe(baseline.notices);
    expect(resumeAt(listeningKey(f.user.id+1,id,current),60,storage)).toBe(0);
    expect(resumeAt(listeningKey(f.user.id,id,{manifestationId:current.manifestationId+1}),60,storage)).toBe(0);
    // At the old end a completed book starts over. If another part appears,
    // the same saved position resumes at the beginning of that new part.
    savePosition(key,60,storage);
    expect(resumeAt(key,60,storage)).toBe(0);
    expect(resumeAt(key,90,storage)).toBe(60);
  }, {original:originalParts}),45_000);
