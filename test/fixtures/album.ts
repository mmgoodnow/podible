import bencode from "bencode";
import { createHash } from "node:crypto";
import { inspectCanonicalDownload } from "../../src/media/canonical-download";
import { TorrentNotFoundError, type TorrentRef, type TorrentSnapshot } from "../../src/media/torrent-client";
import { inspectMetainfo } from "../../src/media/metainfo";
import { readFileSync, utimesSync } from "node:fs";
import assert from "node:assert/strict";
import { join, relative } from "node:path";
import { writeFileSync } from "node:fs";
import { orderedEvidence, type CatalogClients } from "../../src/media/item-family";
import { type Coverage } from "@podible/engine/item";
import { type Selection } from "@podible/application/item-command";
import { bindWorkerFamilies, itemStorage } from "../../src/runtime/family-host";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import type { FileRecord, Listing } from "@podible/engine/item";
import { album, albumPolicy, tracks, workId, type Disc } from "./album-family";

export { album, itemIds, tracks, workId } from "./album-family";
export const day = 86_400;

function torrent(name:string, mirrorSource:string) {
  const source = name.startsWith("mirror-") ? mirrorSource : name;
  const pieces = createHash("sha1").update(Buffer.alloc(4096,source)).digest();
  return bencode.encode({info:{name:name+".flac",length:4096,"piece length":16384,pieces}});
}
const names = new Map<string,string>();
const key = (ref:TorrentRef) => {
  assert.equal(ref.clientId,"fixture");
  return "transfer:"+names.get(ref.nativeId);
};
const display = (id:string) => id.slice("transfer:".length);

export function offer(name:string) { return listing(name,"remaster"); }

export function recentPage(offers: Selection[], title = "Live Set") {
  return {
    async page(offset: number, limit: number) {
      const results = offers.slice(offset, offset + limit).map(offer => ({title, offer}));
      return {results, count: results.length, total: offers.length};
    },
  };
}

function listing(name:string, source:string): Selection {
  const nativeId = inspectMetainfo(torrent(name,source)).infoHash;
  names.set(nativeId,name);
  return {
    release: { id: `release:${name}`, provider: "fixture", externalId: name },
    transfer: { id: `transfer:${name}`, clientId: "fixture", nativeId },
  };
}

// Catalog metadata and tagged recording payloads are independent of the
// order in which the indexer lists releases or the client returns files.
const recordings:Record<string,Disc> = {
  "part-1":{workId,pressing:"concert",edition:"original",number:1,total:2},
  "part-2":{workId,pressing:"concert",edition:"original",number:2,total:2},
  replacement:{workId,pressing:"broadcast",edition:"original",number:1,total:1},
};
const discs = Object.entries(recordings).map(([name,tag])=>({releaseId:"release:"+name,...tag}));

function readTag(file:FileRecord) {
  const bytes = readFileSync(file.path);
  return Object.entries(recordings).find(([name])=>bytes.equals(Buffer.alloc(4096,name)))?.[1];
}

export function albumClients(parent:string) {
  const {clients,policy,...disc} = albumIntegrations(parent);
  const families = linkFamilies([...productionFamilies, orderedRegistration(policy)], clients);
  return {...disc,families,services:bindWorkerFamilies(families).itemServices!};
}

export function albumIntegrations(parent:string,complete=()=>true, family=albumPolicy) {
  const {contentRoot:root,downloadRoot} = itemStorage(parent);
  const destinations = new Map<string,string>();
  const ids = new Map<string,string>();
  const disc = (name: string) => ({ id: ids.get(name)!, path: destinations.get(name)!, sizeBytes: 4096 });
  const downloads = new Map<string,string>();
  const manifestNames = new Map<string,string>();
  const sealed = new Set<string>();
  const records = new Map<string,TorrentSnapshot & {
    id:number; labels:string[]; announce:string|null; lastAnnounceTime:number;
  }>();
  const registrations: string[] = [];
  const published = new Map<string, Coverage>();
  const observations: string[] = [];
  const removals: string[] = [];
  const state = { cues:tracks.length, remasterTag:"remaster", formats:["album-track"], interrupt: false, missingEncore: false, mirror: "mirror-a", paused:false, session:"session-1", seedSeconds: 30 * day - 1, online:true };
  const resumes:string[] = [];
  const managed = (ref:TorrentRef) => {
    const row = records.get(key(ref));
    if (row && !row.labels.includes("Podible Items")) throw Error("Unverified transfer ownership");
    return row;
  };
  const snapshot = (ref:TorrentRef) => {
    const row = managed(ref);
    if (!row) return null;
    const {id,labels,announce,lastAnnounceTime,...seen} = row;
    return structuredClone(seen);
  };
  const rpc = {
    reads:[] as string[], sends:[] as number[],
    beforeRead:undefined as ((hash:string) => void) | undefined,
    fault:undefined as "before-remove" | "after-remove" | "rotate-session" | undefined,
  };
  const fetcher = (async (_url,init) => {
    const {method,arguments:args} = JSON.parse(String(init?.body));
    const headers = new Headers(init?.headers);
    assert.equal(headers.get("Authorization"),"Basic "+Buffer.from("fixture:fixture").toString("base64"));
    if (method === "torrent-remove") {
      assert.equal(args.ids.length,1);
      assert.equal(typeof args.ids[0],"number");
      assert.equal(args["delete-local-data"],false);
      rpc.sends.push(args.ids[0]);
      if (rpc.fault === "rotate-session") state.session = "session-2";
    }
    const session = "album-transmission-"+state.session;
    if (headers.get("X-Transmission-Session-Id") !== session)
      return new Response(null,{status:409,headers:{"X-Transmission-Session-Id":session}});
    const success = (data:object) => Response.json({result:"success",arguments:data});
    if (method === "session-get") return success({"session-id":session});
    assert.equal(args.ids.length,1);
    const [id] = args.ids;
    if (method === "torrent-remove") {
      const entry = [...records].find(([,row]) => row.id === id);
      assert(entry);
      if (rpc.fault === "before-remove") throw Error("No acknowledgement");
      assert(records.delete(entry[0]));
      removals.push(display(entry[0]));
      if (rpc.fault === "after-remove") throw Error("Lost removal response");
      return success({});
    }
    assert.equal(method,"torrent-get");
    assert.equal(typeof id,"string");
    rpc.reads.push(id);
    rpc.beforeRead?.(id);
    const transfer = key({clientId:"fixture",nativeId:id});
    observations.push(display(transfer));
    const row = records.get(transfer);
    if (!row) return success({torrents:[]});
    const downloadDir = join(downloadRoot,row.location.relativePath);
    const size = row.sizeBytes;
    assert(size !== null);
    const done = row.complete ? size : row.bytesDone ?? 0;
    const fields = {
      id:row.id, hashString:row.ref.nativeId, downloadDir,
      labels:row.seedOnly ? [...row.labels,"Podible Seed Only"] : row.labels,
      status:{inactive:0,checking:2,downloading:4,seeding:6}[row.state],
      error:row.integrityError ? 3 : 0, secondsSeeding:state.seedSeconds,
      totalSize:size, sizeWhenDone:size, leftUntilDone:size-done,
      haveValid:row.verifiedBytes ?? done, haveUnchecked:row.uncheckedBytes ?? 0,
      files:[{name:relative(downloadDir,downloads.get(id)!),length:size,bytesCompleted:done}],
      fileStats:[{wanted:!row.seedOnly}],
      trackerStats:row.announce ? [{id:1,announce:row.announce,hasAnnounced:true,lastAnnounceTime:row.lastAnnounceTime,
        lastAnnounceSucceeded:true,lastAnnounceTimedOut:false,lastAnnounceResult:"Success"}] : [],
    };
    return success({torrents:[Object.fromEntries(Object.entries(fields).filter(([name]) => args.fields.includes(name)))]});
  }) as typeof fetch;
  const recording = (path?:string) => {
    if (!path) return null;
    const data = readFileSync(path);
    if (data.equals(Buffer.alloc(4096,"original"))) return "original";
    return data.equals(Buffer.alloc(4096,"remaster")) ? state.remasterTag : null;
  };
  const probes:{inventory?(files:readonly FileRecord[]):void; recording?(choice:readonly Listing[]):void} = {};
  const policy = orderedEvidence(family, ["album-track"], {
    family: album.family,
    display(work, id) {
      const position = tracks.findIndex(track => track.id === id);
      if (work !== workId || position < 0) return null;
      return { title: "Live Set", itemTitle: ["Opening", "Encore"][position]!, position };
    },
    async lookup(id) {
      if (id !== album.catalogId) throw Error("Unknown album");
      return {workId,items:tracks};
    },
    snapshot: ({workId,items}) => ({workId,items}),
    listings: () => ({mirror:state.mirror,discs}),
    probe(current,parts,inspection) {
      probes.recording?.(parts);
      const file = inspection.phase === "imported" ? inspection.files[0] : undefined;
      return {current:recording(current[0]?.path),recording:recording(file?.path),discs,tag:file && readTag(file)};
    },
    inventory(files) {
      probes.inventory?.(files);
      const tags = files.flatMap(file=>{
        const tag = readTag(file);
        return tag ? [{fileId:file.id,...tag}] : [];
      });
      return {cues:complete() ? state.cues : 1,tags};
    },
    destination: () => ({formats:[...state.formats]}),
  });
  const clients:CatalogClients = {
    root:parent,
    transmission:{readIdentity:() => ({username:"fixture",password:"fixture"}),fetcher},
    indexer:{
      families: [album.family],
      async recent() { return recentPage([]); },
      async fetch({transfer}) {
        return torrent(display(transfer.id),records.has("transfer:remaster") ? "remaster" : "original");
      },
      async search() {
        return ["unrelated", "original", "remaster", "mirror-a", "mirror-b"].map(name=>listing(name,records.has("transfer:remaster") ? "remaster" : "original"));
      },
    },
    client: {
      id: "fixture",
      capabilities: { pausedAdd:true, recheck:false, derivedLayouts:true, metainfoVersions:[1],
        readOnlySeeding:true, optimisticSeeding:true, canonicalDownloads:true },
      async files(ref) {
        const path = downloads.get(ref.nativeId);
        if (!path || !managed(ref)) throw new TorrentNotFoundError();
        return [{index:0,path}];
      },
      async sealDownload(ref) {
        assert(downloads.has(ref.nativeId));
        const row = managed(ref)!;
        assert(row.complete);
        row.seedOnly = true;
        sealed.add(ref.nativeId);
      },
      async resume(ref) {
        const row = managed(ref)!;
        assert(!row.seedOnly && row.state === "inactive");
        resumes.push(display(key(ref)));
        row.state = "downloading";
      },
      async recheck() { throw Error("Unsupported recheck"); },
      async quiesce(ref,guard) {
        const row = managed(ref)!;
        assert(guard);
        guard(snapshot(ref)!);
        row.state = "inactive";
      },
      async resumeSeedOnly(ref,guard) {
        const row = managed(ref)!;
        assert(guard);
        guard(snapshot(ref)!);
        assert(row.seedOnly);
        row.state = "seeding";
      },
      async removeRecord(ref,guard) {
        const row = managed(ref)!;
        assert(guard);
        guard(snapshot(ref)!);
        assert(row.seedOnly);
        assert.equal(row.integrityError,"piece-mismatch");
        assert(records.delete(key(ref)));
      },
      async inspectGroup(transfers) {
        return transfers.map(transfer => {
          observations.push(display(key(transfer)));
          return snapshot(transfer);
        });
      },
      async inspect(transfer,expected) {
        observations.push(display(key(transfer)));
        const record = snapshot(transfer);
        if (!record) throw new TorrentNotFoundError();
        if (expected) {
          const root = join(downloadRoot,record.location.relativePath);
          const members = record.seedOnly && !sealed.has(transfer.nativeId)
            ? await clients.client.files(transfer).catch(() => { throw Error("Missing seed members"); })
            : [{index:0,path:join(root,manifestNames.get(transfer.nativeId)!)}];
          if (members.length !== expected.length || members.some(({index,path}) =>
              expected[index]?.size !== 4096 || path !== join(root,expected[index]!.path)))
            throw Error("Reuse requires the exact active files");
        }
        return record;
      },
      async ensureAdded({ metainfo, location, seedOnly = false }) {
        const metadata = inspectMetainfo(metainfo);
        const path = metadata.files[0]!.path;
        const name = path.replace(/\.flac$/, "");
        const dataPath = join(downloadRoot, location.relativePath);
        assert.equal(location.rootId, "items");
        assert.equal(seedOnly, name.startsWith("mirror-"));
        registrations.push(name);
        manifestNames.set(metadata.infoHash,path);
        downloads.set(metadata.infoHash,join(dataPath,path));
        let source = name;
        if (seedOnly) {
          const staged = readFileSync(join(dataPath, path));
          source = staged.equals(Buffer.alloc(4096, "original")) ? "original" : "remaster";
          assert.deepEqual(staged, Buffer.alloc(4096, source));
          assert.deepEqual(staged, readFileSync(disc(source).path));
        } else {
          const plan = await inspectCanonicalDownload({ contentRoot:root, sourceRoot:dataPath,
            clientId:"fixture", metadata });
          const relative = plan?.files[0]?.relativePath;
          assert(relative);
          const member = join(dataPath, path);
          destinations.set(name, join(root, relative));
          ids.set(name,plan!.files[0]!.id);
          if (!sealed.has(metadata.infoHash)) {
            writeFileSync(member, Buffer.alloc(4096, name));
            utimesSync(member,100,100);
          }
        }
        const { transfer } = listing(name, source);
        assert.equal(metadata.infoHash, transfer.nativeId);
        const paused = state.paused && !seedOnly;
        records.set(transfer.id, { ref:{clientId:transfer.clientId,nativeId:transfer.nativeId}, location,
          sizeBytes:4096, message:null, labels:["Podible Items"], complete:!paused, ...(seedOnly && {seedOnly}),
          state:paused?"inactive":"seeding", bytesDone:0, downloadBytesPerSecond:0, observedAt:new Date().toISOString(),
          registrationDigest:createHash("sha256").update(JSON.stringify([transfer.nativeId,registrations.length])).digest("hex"),
          id:registrations.length,announce:"https://tracker.invalid/announce",lastAnnounceTime:Math.floor(Date.now()/1000) });
        if (state.interrupt) {
          state.interrupt = false;
          throw new Error("Lost register response");
        }
        return { clientId:transfer.clientId, nativeId:metadata.infoHash };
      },
    },
    publisher:{
      async publish(version, coverage) {
        const prior = published.get(version) ?? [];
        assert(!coverage.some(row => prior.some(old => old.itemId === row.itemId)));
        published.set(version, [...prior,...structuredClone(coverage)]);
      },
      async submitted(version, ids) {
        return ids.filter(id => published.get(version)?.some(row => row.itemId === id));
      },
      async retract(version, ids) {
        const keep = published.get(version)?.filter(row => !ids.includes(row.itemId));
        if (keep?.length) published.set(version,keep);
        else published.delete(version);
      },
      async verify(version, coverage) {
        const visible = published.get(version);
        if (!visible) return [];
        return coverage.filter(entry => visible.some(old => old.itemId === entry.itemId))
          .map(entry => entry.itemId).filter(id => !state.missingEncore || !id.endsWith(":encore"));
      },
    },
  };
  return { clients,policy,probes,manifestNames,sealed, state, disc, resumes, downloads, records, registrations, published, observations, removals, rpc };
}
