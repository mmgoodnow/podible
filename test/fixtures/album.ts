import assert from "node:assert/strict";
import { join } from "node:path";
import { writeFileSync } from "node:fs";
import type { Coverage, ItemServices, Registration, Selection } from "../../src/media/item-family";
import { album, assess, coverage, rank, resolve } from "./album-family";

export { album, itemIds, tracks, workId } from "./album-family";
export const day = 86_400;

export function offer(name: string): Selection {
  return {
    release: { id: `release:${name}`, provider: "fixture", externalId: name },
    transfer: { id: `transfer:${name}`, clientId: "fixture", nativeId: name },
  };
}

export function albumClients(root: string) {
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
    async discover() {
      return ["unrelated", "original", "remaster", "mirror-a", "mirror-b"].map(offer);
    },
    async observeGroup(transfers) {
      return transfers.map(transfer => {
        observations.push(transfer.nativeId);
        const row = records.get(transfer.id);
        return row ? structuredClone({...row,seedSeconds:state.seedSeconds}) : null;
      });
    },
    async observe(transfer) {
      observations.push(transfer.nativeId);
      const record = records.get(transfer.id);
      if (!record) return null;
      const files = record.seedOnly && state.wrongDisc ? [disc("original")] : record.files;
      return { ...record, files, seedSeconds: state.seedSeconds };
    },
    async register({ transfer }, intent) {
      const name = transfer.nativeId;
      registrations.push(name);
      const seedOnly = intent.mode === "seed-only";
      assert.equal(seedOnly,name.startsWith("mirror-"));
      const files = intent.mode === "seed-only" ? [...intent.files] : [disc(name)];
      if (seedOnly) {
        assert.deepEqual(files,[disc("remaster")]);
      } else {
        writeFileSync(files[0]!.path, Buffer.alloc(4096, name));
      }
      records.set(transfer.id, { transfer, owned: true, complete: true, seedOnly, files, seedSeconds: state.seedSeconds,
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
      removals.push(transfer.nativeId);
      assert(records.delete(transfer.id));
    },
  };
  return { services, state, disc, records, registrations, published, observations, removals };
}
