import { afterEach, expect, test, setSystemTime } from "bun:test";
import { copyFileSync, readFileSync, realpathSync, readdirSync, renameSync, statSync, lstatSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { requestGrace } from "@podible/engine/retention";
import { exercise, first, originalParts, replacement } from "../architecture/lifecycle-book-upgrade";
import { part, scenario } from "../architecture/lifecycle-library";
import { fixture } from "../fixtures/pressure";
import { albumUpgrade } from "../fixtures/album-upgrade";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { worker } from "../architecture/lifecycle-probes";
import { sourceRow, type Offering } from "../architecture/lifecycle-client";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { privateRetirementDaemon } from "../../src/media/torrent-retirement-transmission";
import { retirementDigest } from "../../src/media/torrent-retirement-evidence";

afterEach(()=>setSystemTime());

function maintenance(f:Parameters<Parameters<typeof exercise>[1]>[1], offers:Offering[], onClaim?:()=>void, lifecycleReaders?:typeof albumRegistration[]) {
  const { repo } = f;
  const identity={id:"11111111-1111-4111-8111-111111111111",username:"fixture",password:"fixture"};
  const records = new Map(offers.map((offer,index)=>{
    const infoHash=sourceRow(f.root,offer).infoHash!;
    const saved = JSON.parse(readFileSync(join(f.root,infoHash+".json"),"utf8"));
    const directory=join(realpathSync(f.settings.libraryRoot),".podible","downloads",saved.location.relativePath);
    const files = readdirSync(directory).map(name=>{
      const length=statSync(join(directory,name)).size;
      return {name,length,bytesCompleted:length};
    });
    const totalSize=files.reduce((n,file)=>n+file.length,0);
    return [infoHash,{id:index+10,hashString:infoHash,downloadDir:directory,labels:["Podible Books"],
      status:6,leftUntilDone:0,secondsSeeding:30*86400,totalSize,sizeWhenDone:totalSize,haveValid:totalSize,haveUnchecked:0,error:0,
      trackerStats:[{id:1,announce:"https://tracker.invalid/announce",hasAnnounced:true,lastAnnounceSucceeded:true,
        lastAnnounceTimedOut:false,lastAnnounceTime:Math.floor(Date.now()/1000),lastAnnounceResult:"Success"}],
      files,fileStats:files.map(()=>({wanted:true}))}];
  }));
  const removed:number[]=[];
  const fetcher=Object.assign(async(_url:unknown,init?:RequestInit)=>{
    const {method,arguments:args}=JSON.parse(String(init?.body));
    if (method==="session-get") return Response.json({result:"success",arguments:{"session-id":"fixture-session-for-client"}});
    if (method==="torrent-get") {
      const row=records.get(args.ids[0]);
      if (row) row.trackerStats[0]!.lastAnnounceTime=Math.floor(Date.now()/1000);
      return Response.json({result:"success",arguments:{torrents:row ? [row] : []}});
    }
    expect(method).toBe("torrent-remove");
    expect(args).toEqual({ids:[expect.any(Number)],"delete-local-data":false});
    removed.push(args.ids[0]);
    for (const [hash,row] of records) if (row.id===args.ids[0]) records.delete(hash);
    return Response.json({result:"success"});
  },{preconnect:fetch.preconnect}) as typeof fetch;
  const retirement={daemon:privateRetirementDaemon({readIdentity:()=>identity,fetcher}),readIdentityDigest:()=>retirementDigest(identity),
    afterCheckpoint:async(stage:string)=>{ if (stage==="intent-committed") onClaim?.(); }};
  const run=operationDispatcher({...f.context,lifecycleReaders,stewardshipAdapters:{connection:null,retirement}});
  async function review() {
    const operation=repo.jobs.schedule({type:"torrent_stewardship_collect",maxAttempts:1});
    for(let i=0;i<12 && repo.jobs.getJobStatus(operation.id)==="queued";i++) await run();
    expect(repo.jobs.getJob(operation.id)?.status).toBe("succeeded");
  }
  return { review, removed, records };
}

test("a multipart audiobook retires old and withdrawn registrations without changing playback files", () =>
  exercise("retire-book-source", async ({ app, id, poll, active, listen, old, sources }, f) => {
    await poll(replacement);
    expect(await listen()).toEqual([1,2]);
    const selected = active(), current = sources();
    const paths = [...old,...current].map(file=>file.path);
    const inodes = () => paths.map(path=>statSync(path).ino);
    const initial = inodes();
    // The current selection and each earlier source must stand on their own
    // even after the original decisions are no longer available for replay.
    f.db.exec("CREATE TEMP TABLE archived_decisions AS SELECT id,decision FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL");
    expect(f.db.run("UPDATE lifecycle_engine_events SET decision=NULL WHERE acquisition_id IS NOT NULL").changes)
      .toBeGreaterThan(0);
    const { review,removed }=maintenance(f,[...originalParts,...replacement]);
    const part = current[1]!.path;
    // Simulate a missing volume without modifying the immutable object
    // itself. Renaming the payload and back changes its ctime.
    const volume = dirname(part);
    renameSync(volume,volume+".missing");
    await review(); await review();
    expect(removed).toEqual([]);
    renameSync(volume+".missing",volume);
    const version=selected[0]!.version;
    const records=f.db.query<{seal:string},[string]>("SELECT seal FROM lifecycle_playback_records WHERE version_id=?").all(version);
    expect(records).toHaveLength(1);
    f.db.run("UPDATE lifecycle_playback_records SET seal='corrupt' WHERE version_id=?",[version]);
    await review(); await review(); await review();
    expect(removed).toEqual([]);
    f.db.run("UPDATE lifecycle_playback_records SET seal=? WHERE version_id=?",[records[0]!.seal,version]);
    for(let n=0;n<5 && removed.length<2;n++) await review();
    expect(removed.slice().sort()).toEqual([10,11]);
    expect(await listen()).toEqual([1,2]);
    expect((await app.rpc("library.withdraw",{bookId:id})).withdrawn).toBe(true);
    const at=Date.now();
    setSystemTime(at+requestGrace-5_000);
    await review();
    expect(removed).toHaveLength(2);
    setSystemTime(at+requestGrace+5_000);
    for(let n=0;n<6 && removed.length<4;n++) await review();
    expect(removed.slice().sort()).toEqual([10,11,12,13]);
    expect(inodes()).toEqual(initial);
    expect(active()).toEqual(selected);
    // The test harness also replays the entire acquisition for comparison.
    f.db.exec("UPDATE lifecycle_engine_events SET decision=a.decision FROM archived_decisions a WHERE a.id=lifecycle_engine_events.id");
  }, { original:originalParts }), 60_000);

function thirdPart(root: string) {
  const third = part(3);
  const tone = Bun.spawnSync(["ffmpeg","-v","error","-nostdin","-f","lavfi","-i",
    "sine=frequency=900:sample_rate=16000","-t","30","-c:a","aac","-b:a","32k",join(root,third.file)]);
  expect(tone.exitCode).toBe(0);
  return third;
}

test("a later recording extension retains every earlier source until withdrawal", () =>
  exercise("retire-book-extension", async ({ app, id, active, original, sources }, f) => {
    const third = thirdPart(f.root);
    const offers=[part(1),part(2),third];
    await app.present(offers);
    await app.rpc("library.acquire",{bookId:id,media:["audio"]});
    await app.run();
    const selected=active(), current=sources();
    expect(selected[0]!.version).toBe(original.version);
    expect(selected[0]!.owner).not.toBe(original.owner);
    expect(current).toHaveLength(3);
    const {review,removed}=maintenance(f,offers);
    await review();
    expect(removed).toEqual([]);
    expect((await app.rpc("library.withdraw",{bookId:id})).withdrawn).toBe(true);
    setSystemTime(Date.now()+requestGrace+5000);
    for(let n=0;n<5 && removed.length<3;n++) await review();
    expect(removed.slice().sort()).toEqual([10,11,12]);
    expect(active()).toEqual(selected);
    for(const [index,file] of current.entries())
      expect(readFileSync(file.path).equals(readFileSync(join(f.root,offers[index]!.file)))).toBe(true);
  }, { original:[part(1),part(2)] }),60_000);

for (const changed of [false,true]) test(changed
  ? "a changed managed file blocks extension after the original transfers retire"
  : "a verified recording can grow from managed files after its original transfers retire", () =>
  exercise("retire-then-extend", async ({ app, id, old, sources, baseline, active, original }, f) => {
    const originals = [part(1),part(2)];
    const {review,removed,records} = maintenance(f,originals);
    const downloads = [...records.values()].map(row=>row.downloadDir);
    expect((await app.rpc("library.withdraw",{bookId:id})).withdrawn).toBe(true);
    setSystemTime(Date.now()+requestGrace+5000);
    for (let n=0;n<5 && removed.length<2;n++) await review();
    expect(removed.slice().sort()).toEqual([10,11]);
    for (const directory of downloads) renameSync(directory,directory+".retired");
    setSystemTime();
    const third = thirdPart(f.root);
    await app.present([...originals,third]);
    f.repo.catalog.recordRequest(id,f.user.id);
    await app.rpc("library.acquire",{bookId:id,media:["audio"]});
    await app.run("crash-before-extension");
    expect(active()).toEqual([original]);
    if (changed) {
      const path = old[0]!.path;
      renameSync(path,path+".saved");
      copyFileSync(path+".saved",path);
      await expect(worker(f.root,"finish")).rejects.toThrow("Changed or unsafe publication source");
      expect(active()).toEqual([original]);
      expect(sources()).toEqual(old);
      expect(app.count("accepted")).toBe(baseline.accepted+1);
      return;
    }
    await app.run();
    const current = sources();
    expect(current).toHaveLength(3);
    expect(current.slice(0,2)).toEqual(old);
    expect(readFileSync(current[2]!.path).equals(readFileSync(join(f.root,third.file)))).toBe(true);
    expect(app.count("accepted")).toBe(baseline.accepted+1);
  }, { original:[part(1),part(2)],pending:changed }),60_000);

test("unrelated files and late use of a second replacement source protect a single book torrent", () =>
  exercise("retire-single-book", async ({ poll, listen }, f) => {
    await poll(replacement);
    const {db,repo}=f;
    const infoHash=sourceRow(f.root,first).infoHash!;
    const anchor={clientId:"transmission:11111111-1111-4111-8111-111111111111",infoHash:sourceRow(f.root,replacement[1]!).infoHash!};
    let token:string|undefined;
    let claimed=0;
    const {review,removed,records}=maintenance(f,[first,...replacement],()=>{
      if (!claimed++) token=repo.jobs.transaction(()=>repo.registrations.admit(anchor,crypto.randomUUID()));
    });
    const original=records.get(infoHash)!;
    // Cold maintenance has neither tracker history nor a publisher nomination.
    // Missing and short seed counters must both stop before registration claim.
    const minimum=original.secondsSeeding;
    Reflect.deleteProperty(original,"secondsSeeding");
    await review(); await review();
    expect(claimed).toBe(0);
    original.secondsSeeding=minimum-1;
    await review(); await review();
    expect(claimed).toBe(0);
    original.secondsSeeding=minimum;
    // This independent catalog entry outside the acquired edition also
    // points into the download directory, so no claim can be issued.
    const other=db.query<{id:number; source:string|null},[]>(
      "SELECT k.id,k.source_path source FROM asset_file_keys k JOIN lifecycle_file_sources s ON s.file_id=k.inventory_id WHERE s.item_id LIKE 'ebook:%' LIMIT 1").get()!;
    db.run("UPDATE asset_file_keys SET source_path=? WHERE id=?",[join(original.downloadDir,"additional.epub"),other.id]);
    await review(); await review();
    expect(claimed).toBe(0);
    expect(removed).toEqual([]);
    db.run("UPDATE asset_file_keys SET source_path=? WHERE id=?",[other.source,other.id]);
    await review(); await review();
    expect(claimed).toBe(1);
    expect(removed).toEqual([]);
    expect(repo.registrations.review({clientId:anchor.clientId,infoHash}).status).toBe("idle");
    repo.jobs.transaction(()=>repo.registrations.release(anchor,token!));
    await review(); await review();
    expect(removed).toEqual([10]);
    expect(records.has(anchor.infoHash)).toBe(true);
    expect(await listen()).toEqual([1,2]);
  }), 60_000);

test("a registered upgrade retires only its old registration while the verified replacement still seeds", async()=>{
  await using f=await fixture();
  const app=await scenario(f,"registered-retirement",true);
  const {original,upgrade}=await albumUpgrade(f.root,app);
  await app.present([original]);
  const request=await app.rpc("items.request",albumRequest);
  await app.run();
  await app.present([{...original,visible:false},upgrade]);
  const next=await app.rpc("items.upgrade",{requestId:request.requestId});
  await app.run();
  const active=()=>f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE status='active'").values();
  expect(active()).toEqual([[next.acquisitionId]]);
  const {review,removed,records}=maintenance(f,[original,upgrade],undefined,[albumRegistration]);
  const hash=sourceRow(f.root,upgrade).infoHash!;
  const anchor=records.get(hash)!;
  const source=join(anchor.downloadDir,anchor.files[0]!.name);
  expect(lstatSync(source).isSymbolicLink()).toBe(true);
  const bytes=readFileSync(source);
  // Transmission still claims it is seeding, but the member was replaced.
  renameSync(source,source+".original");
  writeFileSync(source,Buffer.alloc(bytes.length));
  await review(); await review();
  expect(removed).toEqual([]);
  renameSync(source+".original",source);
  for(let n=0;n<5 && !removed.length;n++) await review();
  expect(removed).toEqual([10]);
  expect([...records.keys()]).toEqual([hash]);
  expect(readFileSync(source)).toEqual(bytes);
  expect(active()).toEqual([[next.acquisitionId]]);
},30_000);
