import bencode from "bencode";
import { createHash, randomUUID } from "node:crypto";
import { inspectCanonicalDownload } from "../../src/media/canonical-download";
import { TorrentNotFoundError, type TorrentRef, type TorrentSnapshot } from "../../src/media/torrent-client";
import { inspectMetainfo } from "../../src/media/metainfo";
import { existsSync, mkdirSync, realpathSync, readFileSync, utimesSync } from "node:fs";
import assert from "node:assert/strict";
import { join } from "node:path";
import { writeFileSync } from "node:fs";
import type { Coverage, ItemServices, RetirementObservation, Selection } from "../../src/media/item-family";
import { album, assessment, coverage, rank, resolve } from "./album-family";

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

function listing(name:string, source:string): Selection {
  const nativeId = inspectMetainfo(torrent(name,source)).infoHash;
  names.set(nativeId,name);
  return {
    release: { id: `release:${name}`, provider: "fixture", externalId: name },
    transfer: { id: `transfer:${name}`, clientId: "fixture", nativeId },
  };
}

export function albumClients(parent:string) {
  const base = realpathSync(parent);
  const root = join(base,"disc-files");
  const downloadRoot = join(base,"downloads");
  mkdirSync(root,{recursive:true});
  const marker = join(root,".podible-content.json");
  if (!existsSync(marker)) writeFileSync(marker,JSON.stringify({id:randomUUID()}),{flag:"wx"});
  const destinations = new Map<string,string>();
  const ids = new Map<string,string>();
  const disc = (name: string) => ({ id: ids.get(name)!, path: destinations.get(name)!, sizeBytes: 4096 });
  const downloads = new Map<string,string>();
  const sealed = new Set<string>();
  const records = new Map<string,TorrentSnapshot & {labels:string[]; trackerSetDigest:string|null; announcedAt:number[]}>();
  const registrations: string[] = [];
  const published = new Map<string, Coverage>();
  const observations: string[] = [];
  const removals: string[] = [];
  const state = { interrupt: false, missingEncore: false, mirror: "mirror-a", paused:false, session:"session-1", seedSeconds: 30 * day - 1, online:true };
  const resumes:string[] = [];
  const managed = (ref:TorrentRef) => {
    const row = records.get(key(ref));
    if (row && !row.labels.includes("Podible Items")) throw Error("Unverified transfer ownership");
    return row;
  };
  const snapshot = (ref:TorrentRef) => {
    const row = managed(ref);
    if (!row) return null;
    const {labels,trackerSetDigest,announcedAt,...seen} = row;
    return structuredClone(seen);
  };
  function retirement(ref:TorrentRef):RetirementObservation|null {
    const row = managed(ref);
    if (!row) return null;
    const {registrationDigest,trackerSetDigest:trackers,announcedAt} = row;
    const registration = createHash("sha256").update(JSON.stringify([state.session,registrationDigest])).digest("hex");
    return {snapshot:snapshot(ref)!,members:[{index:0,path:downloads.get(ref.nativeId)!,size:4096}],
      proof:trackers ? {registration,trackers,announcedAt:[...announcedAt],seedSeconds:state.seedSeconds} : null};
  }
  const services: ItemServices = {
    families: [{
      family: album.family,
      resolve,
      rank: (scope, offers) => rank(state.mirror, scope, offers),
      assess:assessment(name => ids.get(name)),
      coverage: (scope, files) => coverage(true, scope, files),
    }],
    storage:{contentRoot:root,downloadRoot},
    async metainfo({transfer}) {
      return torrent(display(transfer.id),records.has("transfer:remaster") ? "remaster" : "original");
    },
    async discover() {
      return ["unrelated", "original", "remaster", "mirror-a", "mirror-b"].map(name=>listing(name,records.has("transfer:remaster") ? "remaster" : "original"));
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
        if (expected) assert.deepEqual(expected.map(({path,size})=>({path,size})),
          [{path:display(key(transfer))+".flac",size:4096}]);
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
          trackerSetDigest:"b".repeat(64), announcedAt:[100] });
        if (state.interrupt) {
          state.interrupt = false;
          throw new Error("Lost register response");
        }
        return { clientId:transfer.clientId, nativeId:metadata.infoHash };
      },
    },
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
    async readRetirement(ref) {
      observations.push(display(key(ref)));
      return retirement(ref);
    },
    async removeRecord(ref, operationId, beforeSend) {
      assert.equal(typeof operationId,"string");
      if (!beforeSend(retirement(ref)!)) return;
      removals.push(display(key(ref)));
      assert(records.delete(key(ref)));
    },
  };
  return { services, state, disc, resumes, downloads, records, registrations, published, observations, removals };
}
