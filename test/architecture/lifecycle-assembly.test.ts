import { test, expect, spyOn } from "bun:test";
import { join } from "node:path";
import { readFile } from "node:fs/promises";
import * as openLibrary from "../../src/library/openlibrary";
import { fixture } from "../fixtures/pressure";
import type { Offering } from "./lifecycle-client";
import { albumRequest, albumOffers, albumCatalog } from "../fixtures/album-family/lifecycle";
import { LifecycleStore } from "@podible/lifecycle/store";
import { fixtureMovie } from "../fixtures/movie-services";
import { book, part, scenario } from "./lifecycle-library";
import { stoppedCopy } from "./lifecycle-probes";

const episode=(label:string):Offering=>{
  const title="A Work "+label+" 1080p";
  return {media:"tv",title,path:title+".mkv",file:"video.mkv"};
};
const recordings:Offering[]=albumOffers.map((o,i)=>({...o,media:"audio",file:"part"+(i+1)+".m4b"}));

test("An open recording grows from three downloads to four after restart and keeps the original stream",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const previous=process.env.PODIBLE_DERIVED_DIR;
  process.env.PODIBLE_DERIVED_DIR=join(f.root,"derived");
  try {
    const app=await scenario(f,"extend");
    await app.tones(4);
    await app.present([part(3),part(1),part(2)]);
    const volume=await app.rpc("library.create",{openLibraryKey:book.openLibraryKey});
    const bookId=volume.book.id;
    await app.run("crash");
    await app.run();
    const audio=async()=> (await app.rpc("library.get",{bookId})).book.playback.audio;
    const url=(await audio()).streamUrl;
    expect(app.active()).toEqual(["audio:"+bookId,"ebook:"+bookId]);
    expect(app.count("accepted")).toBe(4);
    const before=await app.stream(url,"initial",[3,42,83,98]);
    expect(before).toEqual([1,2,3,0]);
    expect(app.notices()).toBe(2);
    await app.present([part(4),part(2),part(4),part(1),part(3)]);
    await app.rpc("library.acquire",{bookId,media:["audio"]});
    await app.run("crash-four");
    expect((await audio()).streamUrl).toBe(url);
    expect(await app.stream(url,"during",[3,42,83,98])).toEqual(before);
    await app.run();
    expect((await audio()).streamUrl).toBe(url);
    const after=await app.stream(url,"extended",[3,42,83,98]);
    expect(after).toEqual([1,2,3,4]);
    expect(app.count("accepted")).toBe(5);
    expect(app.notices()).toBe(2);
    const item="audio:"+bookId;
    expect(new LifecycleStore(f.db).reuseFiles([item]).get(item)).toHaveLength(4);
    expect(offline).not.toHaveBeenCalled();
    await app.save({before,after,unchangedUrl:true});
  } finally {
    if(previous===undefined)delete process.env.PODIBLE_DERIVED_DIR;
    else process.env.PODIBLE_DERIVED_DIR=previous;
  }
},60000);

test("A late fifth part cannot replace the first three while the matching fourth is missing",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const previous=process.env.PODIBLE_DERIVED_DIR;
  process.env.PODIBLE_DERIVED_DIR=join(f.root,"derived");
  try {
    const app=await scenario(f,"gap");
    await app.tones(5);
    await app.present([part(1),part(3),part(2)]);
    const volume=await app.rpc("library.create",{openLibraryKey:book.openLibraryKey});
    const bookId=volume.book.id;
    await app.run();
    const audio=async()=> (await app.rpc("library.get",{bookId})).book.playback.audio;
    const url=(await audio()).streamUrl;
    const competing=part(4,"","Narrated by Taylor");
    await app.present([part(5),competing,part(2)]);
    await app.rpc("library.acquire",{bookId,media:["audio"]});
    await app.run();
    expect(app.count("accepted")).toBe(5);
    expect(app.turns().some(row=>row[3]==="gap")).toBe(true);
    const before=await app.stream(url,"gap",[3,42,83,98,128]);
    expect(before).toEqual([1,2,3,0,0]);
    expect(app.notices()).toBe(2);
    await app.present([{...part(5),visible:false},part(4),part(4),competing]);
    await app.run("next-search");
    expect((await audio()).streamUrl).toBe(url);
    const after=await app.stream(url,"filled",[3,42,83,98,128]);
    expect(after).toEqual([1,2,3,4,5]);
    expect(app.count("accepted")).toBe(6);
    expect(app.notices()).toBe(2);
    const item="audio:"+bookId;
    expect(new LifecycleStore(f.db).reuseFiles([item]).get(item)).toHaveLength(5);
    await app.save({before,after});
    expect(offline).not.toHaveBeenCalled();
  } finally {
    if(previous===undefined)delete process.env.PODIBLE_DERIVED_DIR;
    else process.env.PODIBLE_DERIVED_DIR=previous;
  }
},60000);

async function incompleteRecording(name:string,initial:number[],missing:number[],ending:string) {
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const previous=process.env.PODIBLE_DERIVED_DIR;
  process.env.PODIBLE_DERIVED_DIR=join(f.root,"derived");
  try {
    const app=await scenario(f,name);
    const length=initial.length+missing.length;
    await app.tones(length);
    const first=initial.map(n=>part(n,ending));
    await app.present(first);
    const {book:volume}=await app.rpc("library.create",{openLibraryKey:book.openLibraryKey});
    await app.run();
    expect(app.active()).toEqual(["ebook:"+volume.id]);
    expect(app.count("accepted")).toBe(initial.length+1);
    expect(app.notices()).toBe(1);
    expect(app.turns().some(turn=>turn[3]==="gap")).toBe(true);
    await app.present([...first.map(row=>({...row,visible:false})),...missing.map(n=>part(n,ending))]);
    await app.run("next-search");
    const audio=(await app.rpc("library.get",{bookId:volume.id})).book.playback.audio;
    const order=await app.stream(audio.streamUrl,name,[3,42,83,98,128].slice(0,length));
    expect(order).toEqual(Array.from({length},(_,i)=>i+1));
    expect(app.count("accepted")).toBe(length+1);
    expect(app.notices()).toBe(2);
    expect(offline).not.toHaveBeenCalled();
    await app.save({initial,missing,order});
  } finally {
    if(previous===undefined)delete process.env.PODIBLE_DERIVED_DIR;
    else process.env.PODIBLE_DERIVED_DIR=previous;
  }
}

test("Parts two and three without a stated end wait for the start of the recording",
  ()=>incompleteRecording("start",[3,2],[1],""),60000);

test("A five-part recording stays private when the middle and the stated ending are missing",
  ()=>incompleteRecording("declared",[3,1],[5,2,4]," of 5"),60000);

test("One complete pack beats five individual releases and plays shuffled files in recording order",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const previous=process.env.PODIBLE_DERIVED_DIR;
  process.env.PODIBLE_DERIVED_DIR=join(f.root,"derived");
  try {
    const app=await scenario(f,"pack");
    await app.tones(5);
    const title="Low Tide Reed GraphicAudio Parts 1-5 of 5 M4B";
    const members=[2,5,1,4,3].map(n=>part(n," of 5"));
    await app.present([...members,{media:"audio",file:"",path:title,title,members},members[1]!]);
    const {book:volume}=await app.rpc("library.create",{openLibraryKey:book.openLibraryKey});
    await app.run();
    const audio=(await app.rpc("library.get",{bookId:volume.id})).book.playback.audio;
    const order=await app.stream(audio.streamUrl,"packed",[3,42,83,98,128]);
    expect(order).toEqual([1,2,3,4,5]);
    // One file list and registration for audio, and one for the separate ebook.
    expect(app.count("file-list")).toBe(2);
    expect(app.count("accepted")).toBe(2);
    const item="audio:"+volume.id;
    expect(new LifecycleStore(f.db).reuseFiles([item]).get(item)).toHaveLength(5);
    await app.save({order,sourceOrder:[2,5,1,4,3]});
    expect(offline).not.toHaveBeenCalled();
  } finally {
    if(previous===undefined)delete process.env.PODIBLE_DERIVED_DIR;
    else process.env.PODIBLE_DERIVED_DIR=previous;
  }
},60000);

test("A single dispatcher serves the four library formats and an added catalog after the same stop",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const app=await scenario(f,"mixed",true);
  await app.tones(2);
  await app.present([part(2," of 2"),...recordings,episode("S01E01-E02"),part(1," of 2"),episode("S01E03")]);
  const [{book:volume},{request:film},{request:show}]=await Promise.all([
    app.rpc("library.create",{openLibraryKey:book.openLibraryKey}),
    app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId}),
    app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]}),
    app.rpc("items.request",albumRequest),
  ]);
  const jobs=app.sql("SELECT id FROM jobs WHERE type IN ('acquire','movie_acquire','tv_acquire','item_lifecycle')");
  expect(jobs).toHaveLength(5);
  const stopped=await stoppedCopy(f.db,f.root,"stopped");
  expect(stopped.every(c=>c.kind==="step")).toBe(true);
  for (const [id] of jobs) expect(stopped.some(c=>c.subject.startsWith(id+":"))).toBe(true);
  expect(app.active()).toEqual([]);
  await app.run("crash");
  await app.run();
  expect(app.count("accepted")).toBe(8);
  expect(app.active()).toHaveLength(7);
  expect(app.notices()).toBe(5);
  const {playback}=(await app.rpc("library.get",{bookId:volume.id})).book;
  expect(playback.audio.streamUrl).toBeString();
  expect(playback.ebook.downloadUrl).toBeString();
  expect((await app.rpc("requests.get",{requestId:film.id})).request.available).toBe(true);
  expect((await app.rpc("tv.myRequest",{requestId:show.requestId})).request.availableEpisodes).toBe(3);
  expect((await app.rpc("library.list",{family:albumRequest.family})).catalog[0].ready).toBe(true);
  for (const [id] of jobs) {
    const actions=app.turns().filter(row=>row[0]===id).map(row=>row[2]);
    for (const action of ["read-listings","get-file-list","add","inspect","publish","notify"])
      expect(actions).toContain(action);
    expect(actions).not.toContain("assist");
  }
  await app.save({jobs:jobs.length,stopped});
  expect(offline).not.toHaveBeenCalled();
},60000);

test("Two viewers share one double episode and only the missing episodes need additional transfers",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const app=await scenario(f,"overlap");
  await app.present([episode("S01E03"),episode("S01E01-E02"),episode("S02E01")]);
  const request=async(n:number,seasons:number[])=>(await app.rpc("tv.request",{tmdbId:70,seasonNumbers:seasons},n)).request.requestId;
  const first=await request(0,[1]),second=await request(1,[1,2]);
  const view=async(requestId:number,person:number)=>(await app.rpc("tv.myRequest",{requestId},person)).request;
  await app.run("crash");
  await app.run();
  const one=await view(first,0),two=await view(second,1);
  expect(one.availableEpisodes).toBe(3);
  expect(two.availableEpisodes).toBe(4);
  expect(app.count("accepted")).toBe(3);
  const files=app.sql("SELECT item_id,file_id FROM lifecycle_version_files ORDER BY item_id");
  expect(files).toHaveLength(4);
  expect(files[0][1]).toBe(files[1][1]);
  expect(new Set(files.map(row=>row[1])).size).toBe(3);
  const items=files.map(row=>String(row[0]));
  const playback=new LifecycleStore(f.db).reuseFiles(items);
  for(const item of items)expect(playback.get(item)).toHaveLength(1);
  await app.rpc("tv.withdraw",{requestId:first});
  expect((await view(second,1)).availableEpisodes).toBe(4);
  expect(app.count("accepted")).toBe(3);
  expect(app.notices()).toBe(2);
  expect(offline).not.toHaveBeenCalled();
  await app.save({viewer1:3,viewer2:4,afterWithdrawal:4});
},60000);

test("The double episode stays playable while a later job searches only for the missing episode",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const app=await scenario(f,"partial");
  const pack=episode("S01E01-E02");
  await app.present([pack]);
  const {request}=await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
  const episodes=async()=> (await app.rpc("tv.myRequest",{requestId:request.requestId})).request.availableEpisodes;
  await app.run();
  expect(await episodes()).toBe(2);
  const prior=app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id");
  expect(prior).toHaveLength(2);
  expect(app.count("accepted")).toBe(1);
  const scopes=app.sql(`SELECT json_extract(facts,'$.catalog.items') FROM lifecycle_engine_events
    WHERE job_id IS NOT NULL AND turn=0 ORDER BY job_id`).map(([value])=>
      (JSON.parse(String(value)) as {subject:string}[]).map(item=>item.subject));
  expect(scopes).toEqual([["tvdb:7001","tvdb:7002","tvdb:7003"],["tvdb:7003"]]);
  await app.present([pack,episode("S01E03")]);
  await app.run("next-search");
  expect(await episodes()).toBe(3);
  expect(app.count("accepted")).toBe(2);
  expect(app.count("file-list")).toBe(2);
  expect(app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id LIMIT 2")).toEqual(prior);
  const items=app.active().map(String);
  const playback=new LifecycleStore(f.db).reuseFiles(items);
  for(const item of items)expect(playback.get(item)).toHaveLength(1);
  expect(app.notices()).toBe(1);
  expect(offline).not.toHaveBeenCalled();
  await app.save({scopes,before:2,after:3});
},60000);

test("A registered ordered work waits for its missing track and plays a shared file once",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const app=await scenario(f,"ordered",true);
  await app.tones(2);
  await app.present([recordings[0]!]);
  const {jobId}=await app.rpc("items.request",albumRequest);
  expect(jobId).toBeNumber();
  await app.run("crash");
  await app.run();
  expect(app.active()).toEqual([]);
  expect(app.count("accepted")).toBe(1);
  expect(app.notices()).toBe(0);
  const scope={family:albumRequest.family};
  expect((await app.rpc("library.list",scope)).catalog).toEqual([]);
  await app.present([{...recordings[0]!,visible:false},recordings[1]!]);
  await app.run("next-search");
  const item=albumCatalog.items[0]!.id;
  expect(app.active()).toEqual([item]);
  expect((await app.rpc("library.list",scope)).catalog).toMatchObject([{itemId:item,title:"Sunburst",ready:true}]);
  const [change]=app.sql(`SELECT json_extract(c.value,'$.version.content.parts')
    FROM lifecycle_engine_events e,json_each(e.decision,'$.changes') c
    WHERE c.value->>'$.kind'='stage-version'`);
  const positions=JSON.parse(String(change![0])) as {position:number;content:{file:string}[]}[];
  expect(positions.map(p=>p.position)).toEqual([1,2,3]);
  expect(positions[0]!.content[0]!.file).toBe(positions[1]!.content[0]!.file);
  expect(positions[1]!.content[0]!.file).not.toBe(positions[2]!.content[0]!.file);
  const files=new LifecycleStore(f.db).reuseFiles([item]).get(item)!;
  expect(files).toHaveLength(2);
  for (const [i,file] of files.entries())
    expect((await readFile(file.path)).equals(await readFile(join(f.root,recordings[i]!.file)))).toBe(true);
  expect(app.count("accepted")).toBe(2);
  expect(app.notices()).toBe(1);
  expect(offline).not.toHaveBeenCalled();
  await app.save({positions:positions.map(p=>p.position),physicalFiles:files.length});
},60000);

test("A changed prefix or withdrawn recording grant cannot append an already verified part",async()=>{
  await using f=await fixture();
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup=spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({...book,identifiers:{openlibrary:book.openLibraryKey},series:[]});
  using metadata=spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const app=await scenario(f,"withdraw-extension");
  await app.tones(4);
  await app.present([part(1),part(2),part(3)]);
  const bookId=(await app.rpc("library.create",{openLibraryKey:book.openLibraryKey})).book.id;
  await app.run();
  const item="audio:"+bookId;
  const store=new LifecycleStore(f.db);
  const original=store.reuseFiles([item]).get(item)!;
  expect(original).toHaveLength(3);
  const before=app.notices();
  await app.present([part(4)]);
  await app.rpc("library.acquire",{bookId,media:["audio"]});
  await app.run("crash-before-extension");
  const active=f.db.query<{version:string;publisher:string},[string]>(
    "SELECT version_id AS version,publisher_id AS publisher FROM lifecycle_publications WHERE status='active' AND item_id=?"
  ).get(item)!;
  const sources=f.db.query<{writer:number;acquisition:string;release:string;transfer:string;offer:string},[string]>(`
    SELECT j.id AS writer,s.acquisition_id AS acquisition,s.release_id AS release,s.transfer_id AS transfer,t.offer_key AS offer
    FROM lifecycle_source_pairs s JOIN jobs j USING(acquisition_id) JOIN lifecycle_transfers t ON t.id=s.transfer_id
    JOIN lifecycle_acquisition_items m USING(acquisition_id)
    LEFT JOIN lifecycle_choice_parts p ON p.release_id=s.release_id AND p.transfer_id=s.transfer_id
    WHERE m.item_id=? AND s.release_id LIKE 'book:%' ORDER BY j.id,p.position`).all(item);
  expect(sources).toHaveLength(4);
  const {writer,...added}=sources[3]!;
  const append=(prefix:typeof sources)=>f.db.transaction(()=>f.repo.jobs.acquisitionParts.appendRecording({
    ...active,item,writer,prefix,additions:[added],
  }))();
  const prefix=sources.slice(0,3);
  expect(()=>append([...prefix].reverse())).toThrow("Changed recording prefix");
  expect((await app.rpc("library.withdraw",{bookId})).withdrawn).toBe(true);
  expect(()=>append(prefix)).toThrow("Stale recording extension grant");
  await app.run();
  expect(store.reuseFiles([item]).get(item)).toEqual(original);
  expect(app.notices()).toBe(before);
  expect(offline).not.toHaveBeenCalled();
},60000);
