import { expect } from "bun:test";
import { statSync } from "node:fs";
import { join, relative } from "node:path";
import { transmissionRetirementDaemon } from "../../src/media/torrent-retirement-transmission";
import { retirementDigest } from "../../src/media/torrent-retirement-evidence";
import { MINIMUM_SEED_SECONDS } from "../../src/media/torrent-stewardship-types";
import { storagePaths } from "../../src/media/managed-storage";
import type { TorrentClient } from "../../src/media/torrent-client";
import type { fixture } from "./pressure";
import { retirementSweep } from "./retirement-sweep";

// Expose the acquired registration to maintenance through Transmission's RPC
// transport. Only test time and the daemon's seed counter advance independently.
export async function maintenanceJourney(f:Awaited<ReturnType<typeof fixture>>, client:TorrentClient,
  nativeId:string, media:"books"|"movies"|"tv", readers?:Parameters<typeof retirementSweep>[4]) {
  const ref = {clientId:client.id,nativeId};
  const {downloadRoot} = await storagePaths(f.settings,media);
  const label = {books:"Podible Books",movies:"Podible Movies",tv:"Podible TV"}[media];
  const now = Date.now() + (MINIMUM_SEED_SECONDS+1)*1000;
  const identity = {username:"fixture",password:"fixture"};
  const session = crypto.randomUUID();
  const state = {seconds:MINIMUM_SEED_SECONDS-1,reads:[] as number[],removed:[] as string[],absent:0};
  const fetcher = (async (_url,init) => {
    expect(f.db.inTransaction).toBe(false);
    const {method,arguments:args} = JSON.parse(String(init?.body));
    if (new Headers(init?.headers).get("X-Transmission-Session-Id") !== session)
      return new Response(null,{status:409,headers:{"X-Transmission-Session-Id":session}});
    const success = (data:object) => Response.json({result:"success",arguments:data});
    if (method === "session-get") return success({"session-id":session});
    if (method === "torrent-remove") {
      expect(args).toEqual({ids:[71],"delete-local-data":false});
      expect(state.removed).toEqual([]);
      state.removed.push(nativeId);
      return success({});
    }
    expect(method).toBe("torrent-get");
    expect(args.ids).toEqual([nativeId]);
    if (state.removed.length) {
      state.absent++;
      return success({torrents:[]});
    }
    const row = await client.inspect(ref);
    expect(row.ref).toEqual(ref);
    expect(row.complete).toBe(true);
    expect(row.location.rootId).toBe(media);
    state.reads.push(state.seconds);
    const files=(await client.files(ref)).map(f=>{
      const length=statSync(f.path).size;
      return {name:relative(join(downloadRoot,row.location.relativePath),f.path),length,bytesCompleted:length};
    });
    return success({torrents:[{
      files,fileStats:files.map(()=>({wanted:!row.seedOnly})),
      id:71,hashString:row.ref.nativeId,downloadDir:join(downloadRoot,row.location.relativePath),
      labels:row.seedOnly ? [label,"Podible Seed Only"] : [label],
      status:{inactive:0,checking:2,downloading:4,seeding:6}[row.state],error:row.integrityError ? 3 : 0,
      secondsSeeding:state.seconds,totalSize:row.sizeBytes,sizeWhenDone:row.sizeBytes,leftUntilDone:0,
      haveValid:row.verifiedBytes ?? row.bytesDone,haveUnchecked:row.uncheckedBytes ?? 0,
      trackerStats:[{id:1,announce:"https://tracker.invalid/announce",hasAnnounced:true,
        lastAnnounceTime:Math.floor(now/1000),lastAnnounceSucceeded:true,lastAnnounceTimedOut:false,lastAnnounceResult:"Success"}],
    }]});
  }) as typeof fetch;
  const daemon = transmissionRetirementDaemon(client.id,{readIdentity:()=>identity,fetcher,now:()=>now});
  const pass = () => retirementSweep(f,media==="books"?"books":"screen",
    {daemon,now:()=>now,readIdentityDigest:()=>retirementDigest(identity)},undefined,readers);
  return {state,pass,daemon};
}
