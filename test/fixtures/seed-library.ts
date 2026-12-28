import { expect } from "bun:test";
import { join } from "node:path";
import { readFile, writeFile } from "node:fs/promises";
import { calls, external, sourceRow, type Offering } from "../architecture/lifecycle-client";
import { scenario } from "../architecture/lifecycle-library";
import { fixture } from "./pressure";
import { fixtureMovie } from "./movie-services";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { managedClient } from "../../src/media/managed-transmission";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";

type Library = Awaited<ReturnType<typeof fixture>>;
const title = "A Fixture Film 2024 1080p WEB";
export function film(provider: string, visible=false): Offering {
  return {media:"movie",provider,title,path:title+" "+provider+".mkv",file:"video.mkv",visible};
}
export const original = film("Original",true);
export const mirror = film("Mirror");
export function retain(f: Library, offer: Offering) {
  const now=new Date().toISOString();
  const provider=offer.provider!;
  const feed=f.repo.releaseInbox.ensureFeed("retained-"+provider,provider,offer.media,now);
  return f.repo.releaseInbox.retainSearchResults(feed.id,[sourceRow(f.root,offer,provider)],now)[0]!.id;
}

// Establish an actual publication, including its file proof and the first
// tracker registration. A hand-built catalog row cannot authorize reuse.
export async function seedLibrary(f: Library, offers: Offering[]=[mirror], mode="finish") {
  const app=await scenario(f,"seed-library");
  const {root,repo,db}=f;
  const candidates=[original,...offers];
  await app.present(candidates);
  await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  await app.run(mode);
  const playback=()=>app.sql(`SELECT p.item_id,p.version_id,p.publisher_id,f.file_id,c.path
    FROM lifecycle_publications p JOIN lifecycle_version_files f USING(version_id,item_id)
    JOIN lifecycle_files c ON c.id=f.file_id WHERE p.status='active' ORDER BY f.file_id`);
  const before=playback();
  expect(before).toHaveLength(1);
  const canonical=join(f.contentRoot,String(before[0]![4]));
  const assertPlayback=async()=>{
    expect(playback()).toEqual(before);
    expect(await readFile(canonical)).toEqual(await readFile(join(root,original.file)));
    expect(app.count("plex")).toBe(1);
    expect(app.notices()).toBe(1);
    expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toHaveLength(1);
    expect(app.sql("SELECT id FROM operations WHERE kind='torrent_reuse'")).toEqual([]);
  };
  const scope={media:"movie" as const,targetId:Number(String(before[0]![0]).split(":")[1])};
  const input=(offer:Offering)=>crossSeedCommandSchema.parse({
    operationId:crypto.randomUUID(),scope,releaseId:retain(f,offer),
  });
  const submit=(command:ReturnType<typeof input>)=>app.rpc("crossSeed.create",command);
  const hash=(offer:Offering)=>sourceRow(root,offer,offer.provider).infoHash!;
  const file=(offer:Offering)=>join(root,hash(offer)+".json");
  const daemon=async(offer:Offering)=>JSON.parse(await readFile(file(offer),"utf8"));
  const subjects=(kind:string)=>calls(root).filter(c=>c.kind===kind).map(c=>c.subject);
  const receipt=(command:ReturnType<typeof input>)=>repo.crossSeed.receipt(command.operationId)!;
  const owner=(command:ReturnType<typeof input>)=>repo.operations.get("reuse:"+command.operationId)!;
  const mismatch=(offer:Offering)=>writeFile(join(root,hash(offer)+".mismatch"),"");
  return {...app,db,root,canonical,scope,assertPlayback,submit,input,receipt,owner,hash,file,daemon,subjects,mismatch};
}

// The same external daemon fixture as the process tests, with direct access
// to its client so a test can interrupt a particular I/O call.
export function seedPorts(f: Library) {
  let shared: ReturnType<typeof managedClient> | undefined;
  const io=external(f.root,"finish",client=>shared ??= client);
  const client=managedClient("movies",join(f.settings.movies.managedRoot,"downloads"));
  const tick=operationDispatcher({...f.context,stewardshipAdapters:{
    connection:null,retirement:{daemon:null},optimistic:{client:()=>client},
  }});
  async function collect() {
    const job=f.repo.jobs.schedule({type:"torrent_stewardship_collect",maxAttempts:1});
    for (let i=0;i<10 && f.repo.jobs.getJobStatus(job.id)!=="succeeded";i++) {
      expect(await tick()).toBe(true);
    }
    expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  }
  return {client,tick,collect,[Symbol.dispose]:()=>io[Symbol.dispose]()};
}
