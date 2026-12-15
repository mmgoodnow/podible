import { MINIMUM_SEED_SECONDS, seedObligation, unusedRegistration } from "@podible/engine/retirement";
import { dispatchCopies } from "../../src/media/selected-copies";
import { itemKey } from "@podible/engine/item";
import { LifecycleStore } from "@podible/lifecycle/store";
import { installLifecycle } from "@podible/lifecycle/schema";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import { acquire, importVersion, receiveDownload, registerRelease } from "@podible/engine/acquisition";
import { activateVerified } from "@podible/engine/activation";
import { admitItem, fileClaims } from "@podible/engine/rules";
import { requesterCount, type Claim } from "@podible/engine/demand";
import { relievePressure, type PressureSource } from "@podible/engine/retention";
import { runMigrations } from "../../src/db";
import { initializeJobs } from "../../src/db/job-store";
import { OperationStore, type IndependentWork } from "../../src/db/operations";
import { libraryFormats } from "../../src/media/formats";
import { acquisitionProgress, acquisitionTurn } from "../../src/worker/transfer-wait";
import { waitForTorrentCompletion } from "../../src/worker/media-completion";

// A catalog track is the item. One release supplies both tracks. Nothing
// about "music" is registered in the application, database schema or engine.
const tracks = [11, 12].map(id => ({ media: "music", id }));
const claims: Claim[] = [{ source: "direct", requestId: 7, userId: 8, createdAt: "2020-01-01" }];
const registration = z.strictObject({ hash: z.string().regex(/^[a-f0-9]{40}$/) });
const attachment = registration.extend({ clientId: z.string() });
const inspection = attachment.extend({ trackIds: z.array(z.number().int()) });
const schemas = { registration, attachment, inspection };
type Release = z.output<typeof registration>;
type Attached = z.output<typeof attachment>;

test("a test-only format shares transfer wakeups, crash recovery and verified activation", async () => {
  expect(libraryFormats).not.toContain("music");
  const root = mkdtempSync(join(tmpdir(), "new-format-"));
  const file = join(root, "library.sqlite");
  const hash = "a".repeat(40);
  const client = new Set<string>();
  let searches = 0, adds = 0, probes = 0, observations = 0, complete = false;
  let now = Date.now();
  const itemIds = tracks.map(itemKey);
  const request = { family: "album", workId: "album:1",
    items: itemIds.map(id => ({ id, format: "music", policyKey: "lossless" })) };
  const lifecycle = (db: Database) => {
    db.exec("PRAGMA foreign_keys=ON");
    return new LifecycleStore(db, () => new Date(now).toISOString());
  };
  function selected() {
    using db = new Database(file);
    const store = lifecycle(db);
    const versions = new Set(itemIds.map(id => store.item(id).active));
    expect(versions.size).toBe(1);
    return [...versions][0];
  }
  const original = "b".repeat(40);
  const work = (kind: string, stages: string[], ids: string[]): IndependentWork => ({
    kind, concurrency: 1, leaseMs: 1000,
    accepts: row => ids.includes(row.id) && stages.includes(row.stage) &&
      registration.safeParse(JSON.parse(row.input_json)).success,
  });
  const album = work("album", ["search", "adding", "attached", "observe-transfer", "inspect"], ["original", "upgrade"]);
  const copies = { ...work("album-copies", ["enqueue"], ["copies"]), limit: 3 };
  const reuse = work("reuse", ["inspect"], ["reuse:first", "reuse:second"]);
  const open = (db: Database) => {
    initializeJobs(db, [album, copies, reuse]);
    return new OperationStore(db, () => {}, () => now);
  };
  async function tick() {
    using db = new Database(file);
    const store = lifecycle(db);
    const ops = open(db);
    const claim = ops.claimIndependent(album)!;
    const replacing = claim.id === "upgrade";
    const assertActive = () => {
      if (ops.get(claim.id)?.lease !== claim.lease) throw new Error("Lost album lease");
    };
    const next = await acquisitionTurn(ops,claim,async waits => {
      const progress = acquisitionProgress(ops,claim,waits,schemas);
      const stages = {
        items: tracks, assertActive,
        async attach(release: Release) {
          if (!client.has(release.hash)) {
            progress.beforeAdd(release);
            adds++;
            client.add(release.hash);
            if (replacing) throw new Error("Lost add acknowledgement");
          }
          const bound = { ...release, clientId: "fixture" };
          store.attach({ acquisitionId: claim.id, release: { id: claim.id, provider: "fixture", externalId: release.hash },
            transfer: { id: claim.id, clientId: bound.clientId, nativeId: bound.hash } });
          progress.bind(bound);
          return bound;
        },
        async download(bound: Attached) {
          const ref = { clientId: bound.clientId, nativeId: bound.hash };
          const location = { rootId: "album", relativePath: "disc-one" };
          const result = await waitForTorrentCompletion(waits, "album-transfer", {
            ref, location, async observe() {
              observations++;
              if (!replacing) complete = true;
              return { ref, location, state: complete ? "seeding" : "downloading", complete,
                bytesDone: complete ? 200 : 80, sizeBytes: 200, downloadBytesPerSecond: 0,
                observedAt: new Date(now).toISOString(), message: null };
            },
          });
          if (!result.complete) throw new Error("Transfer incomplete");
          return bound;
        },
        async inspect(source: Attached) {
          const trackIds = [...(progress.resume?.trackIds ?? [])];
          for (const track of tracks.slice(trackIds.length)) {
            probes++;
            trackIds.push(track.id);
            progress.save({ ...source, trackIds });
            if (replacing && trackIds.length === 1) throw new Error("Interrupted between tracks");
          }
          return trackIds;
        },
        async claim(trackIds: number[]) {
          const files = trackIds.map(id => ({ id, name: id + ".flac" }));
          const assign = fileClaims(tracks, files, file => file.id);
          const names = tracks.map(track => assign(track.id, [track]).name);
          store.stage({ acquisitionId: claim.id, transferId: claim.id, releaseId: claim.id, versionId: claim.id,
            items: itemIds.map((itemId, i) => ({ itemId, files: [
              { id: claim.id + ":" + names[i], path: claim.id + "/" + names[i], sizeBytes: 100 },
            ] })) });
          return names;
        },
        async publish(files: string[]) {
          return activateVerified({
            assertActive,
            bindings:() => itemIds.map((itemId,i) => ({itemId,identity:files[i]!})),
            transaction:commit => commit(),
            async verify() { return files.join(",") === "11.flac,12.flac"; },
            promote() { store.activate(claim.id, itemIds); return "done" as const; },
            unverified() { throw new Error("Do not replace the original"); },
          });
        },
      };
      const finish = async (outcome: Promise<"retry" | "done">) => {
        if (await outcome === "retry") throw new Error("No other album source");
        return "done" as const;
      };
      if (progress.resume) return finish(importVersion(stages, progress.resume));
      if (progress.attachment) return finish(receiveDownload(stages, progress.attachment));
      if (progress.adding) return finish(registerRelease(stages, progress.adding, "reconcile"));
      return acquire({ ...stages, discovery:{end:1,attempt: position => position+1},
        async select() {
          for (const item of tracks) expect(admitItem({ item, claims, evicted: false },
            { available: store.item(itemKey(item)).active !== null, allowReplacement: () => true })?.purpose).toBe(replacing ? "replacement" : "initial");
          searches++;
          return registration.parse(JSON.parse(claim.input_json));
        },
        async exhausted() { throw new Error("No album"); },
      });
    });
    ops.advance(claim, () => next.parked ? next.next : {to:next.result});
    return ops.get(claim.id)!.status;
  }
  try {
    {
      using db = new Database(file);
      runMigrations(db);
      db.exec("PRAGMA foreign_keys=ON");
      installLifecycle(db);
      const store = lifecycle(db);
      store.request({ ...request, id: "first", userId: 8 });
      store.begin({ id: "original", reason: "initial", itemIds });
      open(db).enqueue("original", "album", "search", { hash: original });
      expect(() => initializeJobs(db)).toThrow("Unconverted");
    }
    expect(await tick()).toBe("ready");
    expect(await tick()).toBe("done");
    expect(selected()).toBe("original");
    complete = false;
    {
      using db = new Database(file);
      lifecycle(db).begin({ id: "upgrade", reason: "upgrade", itemIds });
      open(db).enqueue("upgrade", "album", "search", { hash });
    }
    await expect(tick()).rejects.toThrow("Lost add acknowledgement");
    now += 1001;
    expect(await tick()).toBe("ready");
    expect(observations).toBe(1);
    expect(await tick()).toBe("waiting");
    complete = true;
    {
      using db = new Database(file);
      expect(new OperationStore(db, () => {}, () => now).signalTransfers("torrent:" + hash)).toBe(1);
    }
    await expect(tick()).rejects.toThrow("Interrupted between tracks");
    expect(selected()).toBe("original");
    now += 1001;
    expect(await tick()).toBe("done");
    expect({ selected: selected(), searches, probes, observations, adds })
      .toEqual({ selected: "upgrade", searches: 2, probes: 4, observations: 3, adds: 2 });
    const use = (ok: boolean) => {
      using db = new Database(file);
      const ops = open(db);
      return dispatchCopies(ops,copies, raw => registration.parse(raw),
        release => release.hash === hash ? ["first","second","first"] : [],
        (_,key) => {
          if (!ok && key === "second") throw new Error("Receipt store offline");
          ops.enqueue("reuse:" + key,"reuse","inspect",{hash});
        },"copies",() => now);
    };
    {
      using db = new Database(file);
      const ops = open(db);
      ops.enqueue("copies",copies.kind,"enqueue",{hash});
      expect(use(false)).toBe(true);
      expect(ops.get("upgrade")?.status).toBe("done");
      expect(ops.get("reuse:first")).toBeNull();
      expect(use(true)).toBe(false);
      now += 30_000;
      expect(use(true)).toBe(true);
      expect(ops.get("copies")?.status).toBe("done");
      expect(ops.get("reuse:first")?.status).toBe("ready");
      expect(ops.get("reuse:second")?.status).toBe("ready");
      expect(use(true)).toBe(false);
    }
    {
      using db = new Database(file);
      const ops = open(db);
      for (const id of ["reuse:first", "reuse:second"]) {
        const claim = ops.claimIndependent(reuse, id)!;
        expect(client.has(registration.parse(JSON.parse(claim.input_json)).hash)).toBe(true);
        ops.advance(claim, () => ({ to: "done" }));
      }
      expect(ops.claimIndependent(reuse)).toBeNull();
    }
    using reader = new Database(file);
    const store = lifecycle(reader);
    store.request({ ...request, id: "second", userId: 9 });
    store.withdraw("first", 8);
    const inventory = (binding = hash) => ({
      completeInventory: true, bindingDigest: binding, activeConsumers: 0,
      domainBindings: itemIds.filter(id => store.item(id).claims > 0).length,
      activeAcquisitions: 0, activePublications: 0,
    });
    expect(unusedRegistration(hash,inventory())).toBe(false);
    store.withdraw("second", 9);
    expect(unusedRegistration(hash,{...inventory(), completeInventory:false})).toBe(false);
    expect(unusedRegistration(hash,{...inventory(), activeConsumers:1})).toBe(false);
    expect(unusedRegistration("other",inventory())).toBe(false);
    expect(unusedRegistration(hash,inventory())).toBe(true);
    expect(seedObligation(null)).toBe("unknown");
    expect(seedObligation(MINIMUM_SEED_SECONDS-1)).toBe("protected");
    expect(seedObligation(MINIMUM_SEED_SECONDS,MINIMUM_SEED_SECONDS+1)).toBe("unknown");
    const retire = (binding: string, seconds: number) =>
      unusedRegistration(binding, inventory(binding)) &&
      seedObligation(seconds) === "minimum-met" && client.delete(binding);
    expect(retire(original, MINIMUM_SEED_SECONDS)).toBe(true);
    expect(retire(hash, MINIMUM_SEED_SECONDS - 1)).toBe(false);
    expect([...client]).toEqual([hash]);
    expect(retire(hash, MINIMUM_SEED_SECONDS)).toBe(true);
    expect(client.size).toBe(0);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

test("a new removal capability competes on the same volume and must recheck it before commit", async () => {
  const removed: string[] = [];
  let availableBytes = 0, pending = false, recoverSpace = false;
  const source = (key: string, plays: number): PressureSource => ({
    pending: () => pending,
    async observe() { return { state: "known", device: "shared", availableBytes }; },
    async audit() {
      return [{ key, eligible: true, requests: requesterCount(claims), reclaimableBytes: 100,
        history: [{ playCount: plays, lastViewedAt: "2021-01-01" }],
        async commit(guard) {
          expect(await guard("wrong-volume")).toBe(false);
          if (recoverSpace) availableBytes = 100;
          if (await guard("shared")) removed.push(key);
        },
      }];
    },
  });
  const sources = [source("movie", 4), source("album", 1)];
  await relievePressure(sources, 100, () => true);
  pending = true;
  await relievePressure(sources, 100, () => true);
  pending = false;
  recoverSpace = true;
  await relievePressure(sources, 100, () => true);
  expect(removed).toEqual(["album"]);
  for (const item of tracks) expect(admitItem({ item, claims, evicted: true },
    { available: false, allowReplacement: () => true })).toBeNull();
});
