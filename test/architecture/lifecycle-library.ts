import { expect, spyOn } from "bun:test";
import { join } from "node:path";
import { mkdir, writeFile, readFile, copyFile } from "node:fs/promises";
import { createPodibleFetchHandler } from "../../src/http";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { calls, prepare, type Offering } from "./lifecycle-client";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { assertAssemblyReplay } from "./lifecycle-assembly-replay";
import * as openLibrary from "../../src/library/openlibrary";
import { worker } from "./lifecycle-probes";

export const book={title:"Low Tide",author:"Reed",openLibraryKey:"/works/OL42W"};
export const part=(n:number,of="",performance="GraphicAudio"):Offering=>{
  const title="Low Tide Reed "+performance+" Part "+n+of;
  return {media:"audio",title:title+" M4B",path:title+".m4b",file:"part"+n+".m4b"};
};
export async function scenario(f:Awaited<ReturnType<typeof fixture>>,name:string,register=false) {
  const {root,repo,settings,db}=f;
  const tv=fixtureTvCatalog(),entry=tv.entry();
  entry.episodes=entry.episodes.filter(ep=>ep.key!=="tvdb:7000");
  for(const ep of entry.episodes)ep.airDate="2020-01-01";
  tv.setEntry(entry);
  const other=repo.identity.upsertUser({provider:"local",providerUserId:"second",username:"second",isAdmin:false});
  const tokens=[rpcToken(repo,f.user.id),rpcToken(repo,other.id)];
  settings.libraryRoot=join(root,"books");
  settings.torznab=[{name:"Fixture",baseUrl:"https://tracker.invalid/api"}];
  Object.assign(settings.tv,{managedRoot:join(root,"tv"),plexSectionId:"9",plexViewPath:"/fixture/tv"});
  settings.movies.tmdbAccessToken="fixture";
  settings.notifications.delivery="live";
  Object.assign(settings.notifications.email,{host:"smtp.invalid",from:"podible@example.test",
    recipients:f.user.id+"=one@example.test\n"+other.id+"=two@example.test"});
  repo.settings.updateSettings(settings);
  for(const dir of [settings.tv.managedRoot,settings.libraryRoot])await mkdir(dir,{recursive:true});
  await prepare(root);
  if (register)await writeFile(join(root,"catalog-enabled"),"true");
  const serve=createPodibleFetchHandler(db,Date.now(),null,{
    rpcProviders:{tv},movieServices:createFixtureMovieServices(settings.movies.managedRoot).services,
    lifecycleReaders:register?[albumRegistration]:[],
  });
  async function rpc(method:string,params:object,person=0) {
    const response=await serve(new Request("https://podible.invalid/rpc",{method:"POST",
      headers:{authorization:"Bearer "+tokens[person],"content-type":"application/json"},
      body:JSON.stringify({jsonrpc:"2.0",id:1,method,params})}));
    const body=await response.json() as {result:any,error?:unknown};
    if(body.error || !response.ok)throw Error(method+" "+JSON.stringify(body.error));
    return body.result;
  }
  const sql=(s:string)=>db.query(s).values();
  const active=()=>sql("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").flat();
  const notices=()=>sql("SELECT key FROM app_state WHERE key LIKE 'notifications:delivery:v1:pending:%'").length;
  const count=(kind:string)=>calls(root).filter(c=>c.kind===kind).length;
  const present=(entries:Offering[])=>writeFile(join(root,"offerings.json"),JSON.stringify(entries));
  const turns=()=>sql("SELECT acquisition_id,turn, json_extract(decision,'$.effects[0].action.kind'),json_extract(decision,'$.reasons[0].reason') FROM lifecycle_engine_events ORDER BY acquisition_id,turn");
  async function run(mode="finish"){
    let signal;
    try { signal=await worker(root,mode); }
    catch(error) {
      console.error(name,{actions:turns().slice(-12),last:calls(root).slice(-4),active:active()});
      throw error;
    }
    expect(signal==="SIGKILL").toBe(mode.startsWith("crash"));
    if (signal==="SIGKILL")await Bun.sleep(810);
  }
  async function tones(n:number){
    // Distinct calibration tones make a swapped, truncated or repeated file
    // audible to the independent decoder, even when all labels look correct.
    for(let i=1;i<=n;i++){
      const result=Bun.spawnSync(["ffmpeg","-v","error","-nostdin","-f","lavfi","-i",
        "sine=frequency="+i*300+":sample_rate=16000","-t","30","-c:a","aac","-b:a","32k",
        join(root,"part"+i+".m4b")]);
      if(result.exitCode!==0)throw Error(result.stderr.toString());
    }
  }
  async function download(url:string, fullRange=false) {
    const response=await serve(new Request(new URL(url,"https://podible.invalid").href,{headers:{authorization:"Bearer "+tokens[0]}}));
    expect(response.status).toBe(fullRange ? 206 : 200);
    const bytes=Buffer.from(await response.arrayBuffer());
    if (fullRange) {
      expect(response.headers.get("Content-Range")).toBe("bytes 0-"+(bytes.length-1)+"/"+bytes.length);
      expect(response.headers.get("Content-Length")).toBe(String(bytes.length));
    }
    return bytes;
  }
  async function stream(url:string,tag:string,seconds:number[], format:"mp3"|"m4b"="m4b") {
    const path=join(root,tag+"."+format);
    await writeFile(path,await download(url,format==="mp3"));
    return seconds.map(time=>{
      const read=Bun.spawnSync(["ffmpeg","-nostdin","-v","error","-i",path,"-ss",String(time),
        "-t","0.25","-ac","1","-ar","8000","-f","s16le","pipe:1"]);
      if (read.exitCode!==0)throw Error(read.stderr.toString());
      const samples=read.stdout;
      let rising=0;
      for(let n=2;n<samples.length;n+=2)
        if(samples.readInt16LE(n-2)<0 && samples.readInt16LE(n)>=0)rising++;
      return Math.round(rising*4/300);
    });
  }
  async function save(observed:object,reverseFeedProfiles=false){
    const replay=await assertAssemblyReplay(db,reverseFeedProfiles);
    const evidence={name,observed,replay,active:active(),notices:notices(),turns:turns(),accepted:count("accepted"),
      files:sql("SELECT item_id,file_id,sequence FROM lifecycle_version_files ORDER BY item_id,sequence"),
      registrations:sql("SELECT native_id,registration_id FROM lifecycle_transfers")};
    console.log(JSON.stringify(evidence));
    if (process.env.STAGE1_CAPTURE) {
      const target=join(process.env.STAGE1_CAPTURE,name);
      await mkdir(target,{recursive:true});
      await writeFile(join(target,"observations.json"),JSON.stringify(evidence,null,2));
      for(const file of ["decisions.jsonl","external.jsonl"])await copyFile(join(root,file),join(target,file));
    }
    expect(count("model")).toBe(0);
    return replay;
  }
  return {tv,serve,rpc,active,notices,count,present,run,tones,stream,download,save,sql,turns};
}

export async function requestAcrossFamilies(app:Awaited<ReturnType<typeof scenario>>) {
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const [{book:volume},{request:film},{request:show}]=await Promise.all([
    app.rpc("library.create",{openLibraryKey:book.openLibraryKey}),
    app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId}),
    app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]}),
    app.rpc("items.request",albumRequest),
  ]);
  return {volume,film,show};
}
