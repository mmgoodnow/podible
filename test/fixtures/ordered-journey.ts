import { join } from "node:path";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { itemsRouter } from "../../src/rpc/items-router";
import { linkedFamilies } from "../../src/media/formats";
import { bindCatalogs } from "../../src/runtime/family-host";
import { albumCatalog, albumRegistration, albumRequest } from "./album-family/lifecycle";
import { bookProviders, bookTorrent } from "./book-providers";
import { bookClient } from "./journeys";
import type { fixture } from "./pressure";
import { rpcContext, rpcToken } from "./rpc";

export function tone(n:number, format:"mp3"|"m4b"="m4b") {
  const dir = mkdtempSync(join(tmpdir(),"journey-"));
  try {
    const file = join(dir,"tone."+format);
    const result = Bun.spawnSync(["ffmpeg","-v","error","-nostdin","-f","lavfi","-i",
      "sine=frequency="+n*300+":sample_rate=16000","-t","30","-c:a",format==="mp3"?"libmp3lame":"aac","-b:a","32k",file]);
    if (result.exitCode!==0) throw Error(result.stderr.toString());
    return readFileSync(file);
  } finally { rmSync(dir,{recursive:true}); }
}

export function orderedAudio(f:Awaited<ReturnType<typeof fixture>>, offers:()=>ReturnType<typeof bookTorrent>[],clientId?:string) {
  const root=f.settings.libraryRoot=join(f.root,"books");
  f.repo.settings.updateSettings(f.settings);
  const contents:Record<string,Buffer>={};
  const client=bookClient(root,contents,clientId);
  const io=bookProviders(client,offers);
  const services={bookTorrentClient:client,lifecycleReaders:[albumRegistration]};
  const itemServices=bindCatalogs(linkedFamilies,services.lifecycleReaders);
  const rpc=(user=f.user.id)=>rpcContext(f.repo,rpcToken(f.repo,user),{itemServices});
  const request=(user=f.user.id)=>rpc(user).execute(itemsRouter.routes.request,albumRequest);
  return {root,client,contents,io,services,request,rpc,items:albumCatalog.items.map(item=>item.id)};
}

export function recording(f:Awaited<ReturnType<typeof fixture>>,clientId?:string) {
  const bytes=tone(1);
  const title="Sunburst Live Tracks 1-3 of 3";
  const offer=bookTorrent(title+" M4B",title+".m4b",bytes);
  const disc=orderedAudio(f,()=>[offer],clientId);
  disc.contents[offer.infoHash]=bytes;
  return {...disc,bytes,nativeId:offer.infoHash};
}
