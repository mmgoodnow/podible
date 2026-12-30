import assert from "node:assert/strict";
import path from "node:path";
import { readFile } from "node:fs/promises";
import { reuseId } from "@podible/application/reuse-command";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { manualEvidence } from "../../src/runtime/persistence/engine-feed";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { manualSeed } from "../../src/runtime/persistence/engine-seed";
import { crossSeedCommandSchema, type CrossSeedScope } from "../../src/media/cross-seed-state";
import { inspectMetainfo } from "../../src/media/metainfo";
import type { TorrentClient } from "../../src/media/torrent-client";
import { queueMovieAcquisition } from "../../src/movies/service";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { forMovieAdmission } from "./inputs";
import { createFixtureMovieServices, fixtureMovie } from "./movie-services";
import { videoProviders } from "./video-providers";
import { transferPorts } from "./transfer-ports";
import { manualSnatch } from "./snatch";
import type { TestStores } from "./stores";

// A hand-built publication lacks the inspection and ownership evidence the
// engine requires. Acquire the original through the normal worker first.
export async function acquireLabSource(repo:TestStores,media:"movie"|"audio"|"ebook",data:Buffer) {
  const {db}=repo;
  const getSettings=()=>repo.settings.ensureSettings();
  const settings=getSettings();
  const host={db,getSettings,downloadNetworkAvailable:async()=>true};
  const person=repo.identity.upsertUser({provider:"local",providerUserId:"lab",username:"lab",isAdmin:true});
  const selected=()=>db.query<{item:string;version:string;path:string},[]>(`
    SELECT p.item_id AS item,p.version_id AS version,f.path FROM lifecycle_publications p
    JOIN lifecycle_version_files m USING(item_id,version_id) JOIN lifecycle_files f ON m.file_id=f.id
    WHERE p.status='active'`).all();
  let targetId:number,associationId:number,title:string;
  if (media==="movie") {
    const movie=createFixtureMovieServices(settings.movies.managedRoot);
    title="A Fixture Film 2024 1080p WEB";
    movie.addOffer("original",1920,false,undefined,title,Buffer.from(data));
    const request=repo.movies.request(person.id,fixtureMovie,settings.movies.qualityPolicy);
    targetId=request.targetId;
    associationId=queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial").acquisition.id;
    using ports=videoProviders({movie:movie.services});
    const tick=operationDispatcher({...host,movieServices:movie.services});
    for(let i=0;i<16 && !selected().length;i++) {
      repo.operations.signalTransfers();
      if (!await tick()) break;
    }
  } else {
    const client=new MockBookTorrentClient(path.join(settings.libraryRoot,".podible","downloads"));
    const name="Synthetic Book."+(media==="audio"?"mp3":"pdf");
    const bytes=bookTorrentMetainfo(name,data);
    using ports=transferPorts(client,async()=>bytes);
    title="Synthetic Book Synthetic Author "+(media==="audio"?"MP3":"PDF");
    targetId=repo.catalog.createBook({title:"Synthetic Book",author:"Synthetic Author",addedByUserId:person.id}).id;
    const {release}=await manualSnatch(repo,settings,{bookId:targetId,title,mediaType:media,
      provider:"First",url:"https://fixture.invalid/source",sizeBytes:data.length});
    associationId=release.id;
    const record=client.records.get(release.info_hash)!;
    await Bun.write(record.files[0]!.path,data);
    Object.assign(record.snapshot,{state:"seeding",complete:true,bytesDone:data.length});
    const tick=operationDispatcher(host);
    for(let i=0;i<16 && !selected().length;i++) {
      repo.operations.signalTransfers();
      if (!await tick()) break;
    }
  }
  const before=selected();
  assert.equal(before.length,1,"Worker must publish the fixture before attempting reuse");
  const canonical=path.resolve(media==="movie" ? path.join(settings.movies.managedRoot,"objects") : settings.libraryRoot,before[0]!.path);
  assert.ok((await readFile(canonical)).equals(data));
  const scope:CrossSeedScope={media,targetId};
  return {canonical,scope,associationId,title,assertSelection:()=>assert.deepEqual(selected(),before)};
}

export async function reuseLabSource(repo:TestStores,source:Awaited<ReturnType<typeof acquireLabSource>>,
  client:TorrentClient,bytes:Uint8Array,via:"selection"|"rss") {
  const {scope,title,associationId}=source;
  const {infoHash,size:sizeBytes}=inspectMetainfo(bytes);
  const offer={key:infoHash,title,provider:"Second",sizeBytes,infoHash,seeders:1,attributes:{},
    url:"https://fixture.invalid/"+infoHash};
  const operationId=crypto.randomUUID();
  const reader=registrationFor(scope.media==="audio"?"audiobook":scope.media);
  const command=repo.jobs.transaction(()=>{
    if (via==="selection") {
      const original={...offer,key:"original",provider:"First",infoHash:null,url:"https://fixture.invalid/original"};
      const {copies}=repo.selections.remember(scope,associationId,original,[offer]);
      return crossSeedCommandSchema.parse({scope,operationId,selectionCopyId:copies.find(c=>c.offer.key===offer.key)!.id});
    }
    const now=new Date().toISOString();
    repo.releaseInbox.ensureFeed("lab",offer.provider,scope.media,now);
    const [releaseId]=repo.releaseInbox.ingest("lab",[{...offer,mediaType:scope.media,guid:offer.key,leechers:0,raw:{}}],now);
    return crossSeedCommandSchema.parse({scope,operationId,releaseId});
  });
  repo.jobs.transaction(()=>manualSeed(repo.db,command,row=>manualEvidence(repo.db,reader,scope,row)));
  using ports=transferPorts(client,async row=>{assert.equal(row.infoHash,infoHash);return bytes;});
  const tick=operationDispatcher({db:repo.db,getSettings:()=>repo.settings.ensureSettings()});
  const operation=()=>repo.operations.get(reuseId(operationId))!;
  const deadline=Date.now()+90_000;
  while (operation().status!=="done") {
    if (operation().status==="failed" || Date.now()>deadline) throw Error("Reuse failed: "+JSON.stringify(operation()));
    if (!await tick()) await Bun.sleep(100);
  }
  source.assertSelection();
  return repo.crossSeed.receipt(operationId)!.outcome;
}
