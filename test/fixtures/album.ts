import bencode from "bencode";
import { createHash, randomUUID } from "node:crypto";
import { prepareCanonicalDownload } from "../../src/media/canonical-download";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { inspectMetainfo } from "../../src/media/metainfo";
import { existsSync, mkdirSync, realpathSync, readFileSync, utimesSync } from "node:fs";
import assert from "node:assert/strict";
import { join } from "node:path";
import { writeFileSync } from "node:fs";
import type { Coverage, ItemServices, Registration, Selection } from "../../src/media/item-family";
import { album, assess, coverage, rank, resolve } from "./album-family";

export { album, itemIds, tracks, workId } from "./album-family";
export const day = 86_400;

function torrent(name:string, mirrorSource:string) {
  const source = name.startsWith("mirror-") ? mirrorSource : name;
  const pieces = createHash("sha1").update(Buffer.alloc(4096,source)).digest();
  return bencode.encode({info:{name:name+".flac",length:4096,"piece length":16384,pieces}});
}
const display = (id:string) => id.slice("transfer:".length);

export function offer(name:string) { return listing(name,"remaster"); }

function listing(name:string, source:string): Selection {
  return {
    release: { id: `release:${name}`, provider: "fixture", externalId: name },
    transfer: { id: `transfer:${name}`, clientId: "fixture", nativeId: inspectMetainfo(torrent(name,source)).infoHash },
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
  const disc = (name: string) => ({ id: `disc:${name}`, path: destinations.get(name)!, sizeBytes: 4096 });
  const downloads = new Map<string,string>();
  const sealed = new Set<string>();
  const records = new Map<string, Registration>();
  const registrations: string[] = [];
  const published = new Map<string, Coverage>();
  const observations: string[] = [];
  const removals: string[] = [];
  const state = { interrupt: false, missingEncore: false, mirror: "mirror-a", wrongDisc: false, seedSeconds: 30 * day - 1, online:true };
  const services: ItemServices = {
    families: [{
      family: album.family,
      resolve,
      rank: (scope, offers) => rank(state.mirror, scope, offers),
      assess,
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
        if (!path || ref.clientId !== "fixture") throw new TorrentNotFoundError();
        return [{index:0,path}];
      },
      async sealDownload(ref) {
        assert(downloads.has(ref.nativeId));
        sealed.add(ref.nativeId);
      },
      async quiesce(ref,guard) {
        const row = records.get(ref.id)!;
        guard(row);
        row.state = "inactive";
      },
      async resumeSeedOnly(ref,guard) {
        const row = records.get(ref.id)!;
        guard(row);
        assert(row.seedOnly);
        row.state = "seeding";
      },
      async removeRecord(ref,guard) {
        const row = records.get(ref.id)!;
        guard(row);
        assert(row.seedOnly);
        assert.equal(row.integrityError,"piece-mismatch");
        assert(records.delete(ref.id));
      },
      async inspectGroup(transfers) {
        return transfers.map(transfer => {
          observations.push(display(transfer.id));
          const row = records.get(transfer.id);
          return row ? structuredClone({...row,seedSeconds:state.seedSeconds}) : null;
        });
      },
      async inspect(transfer) {
        observations.push(display(transfer.id));
        const record = records.get(transfer.id);
        if (!record) throw new TorrentNotFoundError();
        const files = record.seedOnly && state.wrongDisc ? [disc("original")] : record.files;
        return { ...record, files, seedSeconds: state.seedSeconds };
      },
      async ensureAdded({ metainfo, location, seedOnly = false }) {
        const metadata = inspectMetainfo(metainfo);
        const path = metadata.files[0]!.path;
        const name = path.replace(/\.flac$/, "");
        const dataPath = join(downloadRoot, location.relativePath);
        assert.equal(location.rootId, "items");
        assert.equal(seedOnly, name.startsWith("mirror-"));
        registrations.push(name);
        let source = name;
        if (seedOnly) {
          const staged = readFileSync(join(dataPath, path));
          source = staged.equals(Buffer.alloc(4096, "original")) ? "original" : "remaster";
          assert.deepEqual(staged, Buffer.alloc(4096, source));
          assert.deepEqual(staged, readFileSync(disc(source).path));
        } else {
          const plan = await prepareCanonicalDownload({ contentRoot:root, sourceRoot:dataPath,
            clientId:"fixture", metainfo, allowCreate:true });
          const relative = plan?.files[0]?.relativePath;
          assert(relative);
          const member = join(dataPath, path);
          destinations.set(name, join(root, relative));
          downloads.set(metadata.infoHash, member);
          if (!sealed.has(metadata.infoHash)) {
            writeFileSync(member, Buffer.alloc(4096, name));
            utimesSync(member,100,100);
          }
        }
        const { transfer } = listing(name, source);
        assert.equal(metadata.infoHash, transfer.nativeId);
        records.set(transfer.id, { ref:transfer, location, sizeBytes:4096, message:null, owned: true, complete: true, seedOnly, files:[disc(source)], seedSeconds: state.seedSeconds,
          state:"seeding", bytesDone:0, downloadBytesPerSecond:0, observedAt:new Date().toISOString(),
          registrationDigest:"a".repeat(64), trackerSetDigest:"b".repeat(64), announcedAt:[100] });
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
    async removeRecord(transfer, operationId, beforeSend) {
      assert.equal(typeof operationId,"string");
      const live = records.get(transfer.id)!;
      if (!beforeSend({...live,seedSeconds:state.seedSeconds})) return;
      removals.push(display(transfer.id));
      assert(records.delete(transfer.id));
    },
  };
  return { services, state, disc, records, registrations, published, observations, removals };
}
