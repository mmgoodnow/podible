import { createHash } from "node:crypto";
import { appendFileSync, existsSync, lstatSync, readFileSync, writeFileSync } from "node:fs";
import { join, dirname } from "node:path";
import { appendFile, mkdir, rename, stat, writeFile } from "node:fs/promises";
import bencode from "bencode";
import JSZip from "jszip";
import { spyOn } from "bun:test";
import * as managed from "../../src/media/managed-transmission";
import { TorrentNotFoundError, type TorrentClient } from "../../src/media/torrent-client";
import { inspectMetainfo } from "../../src/media/metainfo";
import { indexerGateway } from "../../src/media/indexer-gateway";
import * as offers from "../../src/media/offers";
import type { IndexerMedia, SearchResult } from "../../src/media/indexer-gateway";
import type { DiscoveryProviders } from "../../src/worker/bindings/discovery";

export type Offering = { title:string; path:string; media:IndexerMedia; file:string; visible?:boolean;
  incomplete?:boolean; provider?:string;
  members?: readonly { path:string; file:string }[] };
// Keep the playback tie distinct from a valid extra seed. Re-encode the
// same clip with every frame a keyframe, preserving source and resolution.
// The cross-seeding suite separately exercises byte-identical renames.
export function alternateEncoding(root: string, offer: Offering): Offering {
  const file = "alternate-" + offer.file;
  const encoded = Bun.spawnSync(["ffmpeg", "-nostdin", "-v", "error", "-i", join(root, offer.file),
    "-c:v", "libx264", "-threads", "1", "-g", "1", "-c:a", "copy", join(root, file)]);
  if (encoded.exitCode !== 0) throw Error(encoded.stderr.toString());
  const alternative = { ...offer, file };
  if (!(sourceRow(root, alternative).sizeBytes! > sourceRow(root, offer).sizeBytes! * 1.25))
    throw Error("Fixture must be a distinct encoding, outside the reuse budget");
  return alternative;
}

export async function prepare(root:string) {
  const generate=(file:string,inputs:string[])=>{
    const result=Bun.spawnSync(["ffmpeg","-v","error","-nostdin",...inputs,"-threads","1","-t","1",join(root,file)]);
    if (result.exitCode!==0) throw Error(result.stderr.toString());
  };
  const silence=["-f","lavfi","-i","anullsrc=r=44100:cl=mono","-c:a","aac"];
  generate("audio.m4b",silence);
  generate("video.mkv",["-f","lavfi","-i","color=c=black:s=1920x1080:r=5",...silence,"-c:v","libx264"]);
  generate("small.mkv",["-f","lavfi","-i","color=c=blue:s=1280x720:r=5",...silence,"-c:v","libx264"]);
  const zip=new JSZip();
  zip.file("mimetype","application/epub+zip",{compression:"STORE"});
  zip.file("META-INF/container.xml",'<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="content.opf" media-type="application/oebps-package+xml"/></rootfiles></container>');
  zip.file("content.opf",'<package xmlns="http://www.idpf.org/2007/opf" version="2.0" unique-identifier="id"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Low Tide</dc:title><dc:language>en</dc:language><dc:identifier id="id">1</dc:identifier></metadata><manifest><item href="book.xhtml" id="text" media-type="application/xhtml+xml"/></manifest><spine><itemref idref="text"/></spine></package>');
  zip.file("book.xhtml",'<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Low Tide</title></head><body><p>Low Tide by Reed</p></body></html>');
  await writeFile(join(root,"book.epub"),await zip.generateAsync({type:"nodebuffer"}));
}

export function record(root:string,kind:string,subject:string) {
  appendFileSync(join(root,"external.jsonl"),JSON.stringify({pid:process.pid,kind,subject,
    clockMs:Date.now(), realMs:performance.timeOrigin+performance.now()})+"\n");
}
export function calls(root:string):{pid:number,kind:string,subject:string,clockMs:number,realMs:number}[] {
  const file=join(root,"external.jsonl");
  // The worker can still be appending the final record. A newline commits it.
  return existsSync(file)?readFileSync(file,"utf8").split("\n").slice(0,-1).map(x=>JSON.parse(x)):[];
}

export function release(root:string, candidate:Offering) {
  const members=candidate.members?.map(member=>readFileSync(join(root,member.file)));
  const data=members ? Buffer.concat(members) : readFileSync(join(root,candidate.file));
  const pieces=[];
  for(let offset=0;offset<data.length;offset+=16384)
    pieces.push(createHash("sha1").update(data.subarray(offset,offset+16384)).digest());
  const fields=members ? {files:members.map((member,index)=>({
    length:member.length,path:[candidate.members![index]!.path],
  }))} : {length:data.length};
  const meta=Buffer.from(bencode.encode({info:{name:candidate.path,...fields,
    "piece length":16384,pieces:Buffer.concat(pieces)}}));
  const {infoHash,size}=inspectMetainfo(meta);
  return {infoHash,size,meta,data,members};
}

export function sourceRow(root:string, candidate:Offering, provider="Fixture"):SearchResult<IndexerMedia> {
  const {infoHash,size}=release(root,candidate);
  return {mediaType:candidate.media,title:candidate.title,infoHash,provider,
    guid:provider+":"+infoHash,url:"https://tracker.invalid/"+infoHash,sizeBytes:size,seeders:1,leechers:0,raw:{}};
}

export async function completeTransfer(root:string, candidate:Offering) {
  const {infoHash,data}=release(root,candidate);
  const path=readFileSync(join(root,infoHash+".partial"),"utf8");
  const prefix=readFileSync(path);
  if(!path.startsWith(root+"/") || prefix.length!==Math.floor(data.length/2) ||
    !prefix.equals(data.subarray(0,prefix.length)))throw Error("Wrong partial file");
  await appendFile(path,data.subarray(prefix.length));
  record(root,"completed-client",infoHash);
}

type FeedPage={media:IndexerMedia;provider:string;rows:SearchResult<IndexerMedia>[];hold:boolean};
// Only the external indexer changes. The real sync and match jobs own the
// inbox, cursor, delivery and wake. Search visibility is configured separately.
export async function presentFeed(root:string, media:IndexerMedia, rows:readonly Offering[], provider="Fixture", hold=false) {
  // Mixed provider pages retain the media tags returned for each row.
  const page:FeedPage={media,provider,rows:rows.map(r=>sourceRow(root,r,provider)),hold};
  await writeFile(join(root,"feed-page.json"),JSON.stringify(page));
}

export function feedSource(root:string):Pick<DiscoveryProviders,"indexerFeedMediaSources"|"indexerFeedGateway"> {
  const path=join(root,"feed-page.json");
  if(!existsSync(path))return {};
  const {media,provider,rows,hold}:FeedPage=JSON.parse(readFileSync(path,"utf8"));
  return {
    async indexerFeedMediaSources(type) {
      if(type!==media)return [];
      return (hold ? ["Slow",provider] : [provider]).map(name=>({
        name,baseUrl:"https://tracker.invalid/"+encodeURIComponent(name)+"/api",supportsPagination:false,
      }));
    },
    indexerFeedGateway:{
      async page(source,mediaType,offset=0) {
        if(mediaType!==media || offset!==0)throw Error("Unexpected RSS page");
        if(source.name==="Slow") {
          record(root,"indexer-blocked",source.name);
          while(!existsSync(join(root,"release-indexer")))await Bun.sleep(10);
          record(root,"indexer-released",source.name);
          return {offset,total:0,count:0,results:[]};
        }
        record(root,"rss-page",source.name);
        return {offset,total:rows.length,count:rows.length,results:rows};
      },
    },
  };
}

// Independent, restart-persistent client. A duplicate add is recorded even if
// it would return the same reference. No application database is accessible.
export function external(root:string, mode:string, connect?:(client:ReturnType<typeof managed.managedClient>)=>ReturnType<typeof managed.managedClient>) {
  const partial=new Set<string>();
  const sets:Record<IndexerMedia,SearchResult<IndexerMedia>[]>={audio:[],ebook:[],movie:[],tv:[]};
  const releases=new Map<string,{meta:Buffer;data:Buffer;members?:Buffer[]}>();
  const file = join(root,"offerings.json");
  const extra: Offering[] = existsSync(file) ? JSON.parse(readFileSync(file,"utf8")) : [];
  for (const candidate of extra) {
    const {meta,data,members,infoHash,size}=release(root,candidate);
    if(candidate.incomplete)partial.add(infoHash);
    releases.set(infoHash,{meta,data,members});
    if (candidate.visible === false) continue;
    sets[candidate.media].push({mediaType:candidate.media,title:candidate.title,infoHash,provider:candidate.provider ?? "Fixture",
      guid:infoHash,url:"https://tracker.invalid/"+infoHash,sizeBytes:size,seeders:1,leechers:0,raw:{}});
  }
  for (const media of ["audio","ebook","movie","tv"] as const) {
    if (extra.some(entry=>entry.media===media)) continue;

    for(const quality of media==="audio"?["m4b","mp3"]:media==="ebook"?["epub","pdf"]:["1080p","720p"]) {
      if (media==="movie" && mode==="baseline" && quality==="1080p")continue;
      const data=readFileSync(join(root,media==="audio"?"audio.m4b":media==="ebook"?"book.epub":quality==="720p"?"small.mkv":"video.mkv"));
      const title=media==="tv"?"A Work S01E01-E02 "+quality:
        media==="movie"?"A Fixture Film 2024 "+quality:"Low Tide Reed "+quality;
      const single=media==="movie"?title+".mkv":"Low Tide Reed."+quality;
      const files=media==="tv"?[1,2].map(ep=>({length:data.length,path:["A Work S01E0"+ep+" "+quality+".mkv"]})):null;
      const contents=files?Buffer.concat([data,data]):data;
      const pieces=[];
      for(let offset=0;offset<contents.length;offset+=16384)
        pieces.push(createHash("sha1").update(contents.subarray(offset,offset+16384)).digest());
      const meta=Buffer.from(bencode.encode({info:{name:files?title:single,"piece length":16384,
        pieces:Buffer.concat(pieces),...(files?{files}:{length:data.length})}}));
      const {infoHash,size}=inspectMetainfo(meta);
      releases.set(infoHash,{meta,data});
      sets[media].push({mediaType:media,title,infoHash,provider:"Fixture",guid:infoHash,
        url:"https://tracker.invalid/"+infoHash,sizeBytes:size,seeders:1,leechers:0,raw:{}});
    }
  }
  const search=spyOn(indexerGateway,"search").mockImplementation(async (_sources,query,media)=>{
    record(root,"search",media);
    if(mode==="search-gate" || (mode==="movie-search-gate" && media==="movie")) {
      record(root,"search-blocked",media);
      while(!existsSync(join(root,"release-search")))await Bun.sleep(10);
      record(root,"search-released",sets[media].map(row=>row.title).join());
    }
    return {results:sets[media].filter(o=>!extra.length || media!=="audio" ||
      o.title.startsWith(String(query))).map(o=>({...o,mediaType:media})),failures:[]};
  });
  const metainfo=spyOn(offers,"fetchReleaseMetainfo").mockImplementation(async o=>{
    record(root,"file-list",o.key);
    // Autobrr supplies a download locator but no torrent hash.
    const infoHash=o.infoHash ?? new URL(o.url).pathname.split("/").at(-1)!;
    return releases.get(infoHash)!.meta;
  });
  const managedClient=spyOn(managed,"managedClient").mockImplementation((_rootId,downloadRoot)=>{
    if(mode==="no-client") {
      record(root,"client-open","unavailable");
      throw Error("This operation must not require a download client");
    }
    const id="transmission:11111111-1111-4111-8111-111111111111";
    const client:Pick<TorrentClient,"id"|"capabilities"|"ensureAdded"|"inspect"|"resume"|"recheck"|"resumeSeedOnly"|"quiesce"|"removeRecord">={
      id, capabilities:{pausedAdd:true, recheck:true, derivedLayouts:true, metainfoVersions:[1],
        readOnlySeeding:true, optimisticSeeding:true},
      async ensureAdded({metainfo,location,seedOnly}) {
        const {infoHash,files}=inspectMetainfo(metainfo);
        record(root,"add-request",infoHash);
        const release=releases.get(infoHash)!;
        const ref={clientId:id,nativeId:infoHash};
        const layout:string[]=[];
        for(const [index,member] of files.entries()) {
          const file=join(downloadRoot,location.relativePath,member.path);
          if(seedOnly) {
            if (!existsSync(file)) throw Error("Missing isolated prefill");
            layout.push(file);
            continue;
          }
          await mkdir(dirname(file),{recursive:true});
          const bytes=release.members?.[index] ?? release.data;
          if(partial.has(infoHash)) {
            if(files.length!==1)throw Error("Expected a single incomplete test file");
            await writeFile(file,bytes.subarray(0,Math.floor(bytes.length/2)),{flag:"wx"});
            writeFileSync(join(root,infoHash+".partial"),file,{flag:"wx"});
          } else await writeFile(file,bytes,{flag:"wx"});
        }
        // A read-only link can be offered immediately. An ordinary private
        // prefill still needs the client's separate piece verification.
        const optimistic=seedOnly && !location.relativePath.startsWith("release-") && layout.length>0 && layout.every(file=>lstatSync(file).isSymbolicLink());
        const registrationDigest=createHash("sha256").update(JSON.stringify([ref,location,process.pid])).digest("hex");
        writeFileSync(join(root,infoHash+".json"),JSON.stringify({ref,location,registrationDigest,
          ...(mode==="crash-paused-add" && {paused:true}),
          ...(seedOnly && {seedOnly,layout,optimistic})}),{flag:"wx"});
        record(root,"accepted",infoHash);
        if(optimistic) {
          record(root,"linked-add",infoHash);
          if(mode==="crash-linked-add")process.kill(process.pid,"SIGKILL");
        }
        if(mode==="crash" || mode==="crash-paused-add" || (mode==="crash-four" && files.some(f=>f.path.includes("Part 4."))))
          process.kill(process.pid,"SIGKILL");
        return ref;
      },
      async inspect(ref) {
        const entry=join(root,ref.nativeId+".json");
        if(!existsSync(entry)) throw new TorrentNotFoundError();
        record(root,"inspect-client",ref.nativeId);
        const {size}=inspectMetainfo(releases.get(ref.nativeId)!.meta);
        const row=JSON.parse(readFileSync(entry,"utf8"));
        if(mode.startsWith("progress-") && ref.nativeId===mode.split("-")[1])
          return {...row,state:"downloading",complete:false,bytesDone:Number(mode.split("-")[2]),
            sizeBytes:size,downloadBytesPerSecond:1,message:null,observedAt:new Date().toISOString()};
        if(row.paused && !row.started) return {...row,state:"inactive",complete:false,bytesDone:0,
          sizeBytes:size,downloadBytesPerSecond:0,message:null,observedAt:new Date().toISOString()};
        if(row.optimistic) {
          return {ref,location:row.location,seedOnly:true,registrationDigest:row.registrationDigest,
            state:row.started?"seeding":"inactive",verifiedBytes:0,uncheckedBytes:size,downloadedEver:0,
            complete:true,bytesDone:size,sizeBytes:size,downloadBytesPerSecond:0,message:null,
            integrityError:existsSync(join(root,ref.nativeId+".mismatch"))?"piece-mismatch":null,
            observedAt:new Date().toISOString()};
        }
        if(row.seedOnly) {
          const checking = mode==="hold-verification" && row.verified!==undefined;
          const valid = row.verified === true && !checking ? size : 0;
          if(checking) record(root,"checking",ref.nativeId);
          return {ref,location:row.location,seedOnly:true,state:checking?"checking":row.started?"seeding":"inactive",
            verifiedBytes:valid,uncheckedBytes:checking||row.verified===undefined?size:0,downloadedEver:0,complete:valid===size,
            bytesDone:valid,sizeBytes:size,downloadBytesPerSecond:0,message:null,observedAt:new Date().toISOString()};
        }
        const partialPath=join(root,ref.nativeId+".partial");
        if(existsSync(partialPath)) {
          const bytesDone=(await stat(readFileSync(partialPath,"utf8"))).size;
          if(bytesDone<size) {
            record(root,"receiving",ref.nativeId);
            return {...JSON.parse(readFileSync(entry,"utf8")),state:"downloading",complete:false,
              bytesDone,sizeBytes:size,downloadBytesPerSecond:100,message:null,observedAt:new Date().toISOString()};
          }
        }
        return {...JSON.parse(readFileSync(entry,"utf8")),state:"seeding",complete:true,
          bytesDone:size,sizeBytes:size,downloadBytesPerSecond:0,message:null,observedAt:new Date().toISOString()};
      },
      async recheck(ref) {
        const entry=join(root,ref.nativeId+".json");
        const row=JSON.parse(readFileSync(entry,"utf8"));
        record(root,"client-recheck",ref.nativeId);
        if(!row.seedOnly || row.optimistic || row.started) throw Error("Unexpected recheck");
        const release=releases.get(ref.nativeId)!;
        const files=inspectMetainfo(release.meta).files;
        const bytes=Buffer.concat(files.map((member,index)=>{
          const expected=join(downloadRoot,row.location.relativePath,member.path);
          if(expected!==row.layout[index])throw Error("Changed verification layout");
          return readFileSync(expected);
        }));
        row.verified=bytes.equals(release.data) && !existsSync(join(root,ref.nativeId+".mismatch"));
        record(root,"prefill",JSON.stringify({hash:ref.nativeId,bytes:bytes.length,downloaded:0,verified:row.verified,layout:row.layout}));
        writeFileSync(entry,JSON.stringify(row));
      },
      async resumeSeedOnly(ref,guard) {
        const entry=join(root,ref.nativeId+".json");
        const row=JSON.parse(readFileSync(entry,"utf8"));
        guard?.(await client.inspect(ref));
        if(!row.seedOnly || (!row.verified && !row.optimistic) || row.started)throw Error("Unsafe seed start");
        writeFileSync(entry,JSON.stringify({...row,started:true}));
        record(root,"seed-start",ref.nativeId);
      },
      async quiesce(ref,guard) {
        const path=join(root,ref.nativeId+".json");
        const row=JSON.parse(readFileSync(path,"utf8"));
        guard?.(await client.inspect(ref));
        if(!row.optimistic)throw Error("Unexpected pause of ordinary download");
        writeFileSync(path,JSON.stringify({...row,started:false}));
        record(root,"client-paused",ref.nativeId);
      },
      async removeRecord(ref,guard) {
        const path=join(root,ref.nativeId+".json");
        const row=JSON.parse(readFileSync(path,"utf8"));
        guard?.(await client.inspect(ref));
        if(!row.optimistic || row.started)throw Error("Unsafe removal");
        await rename(path,path+".retired");
        record(root,"client-removed",ref.nativeId);
      },
      async resume(ref) {
        const entry=join(root,ref.nativeId+".json");
        const row=JSON.parse(readFileSync(entry,"utf8"));
        if(!row.paused || row.started || row.seedOnly) throw Error("Unexpected resume");
        writeFileSync(entry,JSON.stringify({...row,started:true}));
        record(root,"client-start",ref.nativeId);
      }
    };
    const connection = client as ReturnType<typeof managed.managedClient>;
    return connect ? connect(connection) : connection;
  });
  return {[Symbol.dispose]() {
    managedClient.mockRestore();
    metainfo.mockRestore();
    search.mockRestore();
  }};
}
