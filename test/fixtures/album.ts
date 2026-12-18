import bencode from "bencode";
import { createHash } from "node:crypto";
import { inspectMetainfo } from "../../src/media/metainfo";
import { existsSync, mkdirSync, realpathSync, readFileSync, utimesSync } from "node:fs";
import assert from "node:assert/strict";
import { join } from "node:path";
import { writeFileSync } from "node:fs";
import type { Coverage, ItemServices, Registration, Selection } from "../../src/media/item-family";
import { album, assess, coverage, rank, resolve } from "./album-family";

export { album, itemIds, tracks, workId } from "./album-family";
export const day = 86_400;

function torrent(name:string, source="remaster") {
  const pieces = createHash("sha1").update(Buffer.alloc(4096,source)).digest();
  return bencode.encode({info:{name:name+".flac",length:4096,"piece length":16384,pieces}});
}
const display = (id:string) => id.slice("transfer:".length);

export function offer(name:string) { return listing(name,"remaster"); }

function listing(name:string, source:string): Selection {
  return {
    release: { id: `release:${name}`, provider: "fixture", externalId: name },
    transfer: { id: `transfer:${name}`, clientId: "fixture", nativeId: name.startsWith("mirror-") ? inspectMetainfo(torrent(name,source)).infoHash : name },
  };
}

export function albumClients(parent:string) {
  const base = realpathSync(parent);
  const root = join(base,"disc-files");
  const downloadRoot = join(base,"downloads");
  mkdirSync(root,{recursive:true});
  const marker = join(root,".podible-content.json");
  if (!existsSync(marker)) writeFileSync(marker,JSON.stringify({id:"fixture"}),{flag:"wx"});
  const disc = (name: string) => ({ id: `disc:${name}`, path: join(root, name + ".flac"), sizeBytes: 4096 });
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
    async metainfo({release}) {
      return torrent(release.externalId,records.has("transfer:remaster") ? "remaster" : "original");
    },
    async discover() {
      return ["unrelated", "original", "remaster", "mirror-a", "mirror-b"].map(name=>listing(name,records.has("transfer:remaster") ? "remaster" : "original"));
    },
    async observeGroup(transfers) {
      return transfers.map(transfer => {
        observations.push(display(transfer.id));
        const row = records.get(transfer.id);
        return row ? structuredClone({...row,seedSeconds:state.seedSeconds}) : null;
      });
    },
    async observe(transfer) {
      observations.push(display(transfer.id));
      const record = records.get(transfer.id);
      if (!record) return null;
      const files = record.seedOnly && state.wrongDisc ? [disc("original")] : record.files;
      return { ...record, files, seedSeconds: state.seedSeconds };
    },
    async register({ transfer }, intent) {
      const name = display(transfer.id);
      registrations.push(name);
      const seedOnly = intent.mode === "seed-only";
      assert.equal(seedOnly,name.startsWith("mirror-"));
      const files = intent.mode === "seed-only" ? [...intent.files] : [disc(name)];
      if (intent.mode === "seed-only") {
        const metadata = inspectMetainfo(intent.metainfo,transfer.nativeId);
        assert.deepEqual(readFileSync(join(intent.dataPath,metadata.files[0]!.path)),readFileSync(files[0]!.path));
      } else {
        writeFileSync(files[0]!.path, Buffer.alloc(4096, name));
        utimesSync(files[0]!.path,100,100);
      }
      records.set(transfer.id, { transfer,dataPath:intent.mode === "seed-only" ? intent.dataPath : undefined, owned: true, complete: true, seedOnly, files, seedSeconds: state.seedSeconds,
        state:"seeding", bytesDone:0, downloadBytesPerSecond:0, observedAt:new Date().toISOString(),
        registrationDigest:"a".repeat(64), trackerSetDigest:"b".repeat(64), announcedAt:[100] });
      if (state.interrupt) {
        state.interrupt = false;
        throw new Error("Lost register response");
      }
      return transfer;
    },
    async controlSeed(seen,action,beforeSend) {
      const current = records.get(seen.transfer.id)!;
      beforeSend(current);
      assert(current.seedOnly);
      if (action === "reject-mismatch") {
        assert.equal(current.integrityError,"piece-mismatch");
        records.delete(current.transfer.id);
      } else current.state = action === "start" ? "seeding" : "inactive";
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
