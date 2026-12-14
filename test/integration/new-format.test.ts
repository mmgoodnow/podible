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
import { OperationStore } from "../../src/db/operations";
import { libraryFormats } from "../../src/media/formats";
import { withAcquisitionProgress } from "../../src/worker/transfer-wait";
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

test("an unregistered format shares transfer wakeups, crash recovery and verified activation", async () => {
  expect(libraryFormats).not.toContain("music");
  const root = mkdtempSync(join(tmpdir(), "new-format-"));
  const file = join(root, "library.sqlite");
  const hash = "a".repeat(40);
  const client = new Set<string>();
  let searches = 0, adds = 0, probes = 0, observations = 0, complete = false;
  let now = Date.now(), selected = "original";
  async function tick() {
    // New connection and store each time. No adapter state survives in memory.
    using db = new Database(file);
    const ops = new OperationStore(db, () => {}, () => now);
    const claim = ops.claim("album", { concurrency: 1, leaseMs: 1000 })!;
    const assertActive = () => {
      if (ops.get(claim.id)?.lease !== claim.lease) throw new Error("Lost album lease");
    };
    const next = await withAcquisitionProgress(ops, claim, schemas, async (waits, progress) => {
      const stages = {
        items: tracks, assertActive,
        async attach(release: Release) {
          if (!client.has(release.hash)) {
            progress.beforeAdd(release);
            adds++;
            client.add(release.hash);
            throw new Error("Lost add acknowledgement");
          }
          const bound = { ...release, clientId: "fixture" };
          progress.bind(bound);
          return bound;
        },
        async download(bound: Attached) {
          const ref = { clientId: bound.clientId, nativeId: bound.hash };
          const location = { rootId: "album", relativePath: "disc-one" };
          const result = await waitForTorrentCompletion(waits, "album-transfer", {
            ref, location, async observe() {
              observations++;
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
            if (trackIds.length === 1) throw new Error("Interrupted between tracks");
          }
          return trackIds;
        },
        async claim(trackIds: number[]) {
          const files = trackIds.map(id => ({ id, name: id + ".flac" }));
          const assign = fileClaims(tracks, files, file => file.id);
          return tracks.map(track => assign(track.id, [track]).name);
        },
        async publish(files: string[]) {
          return activateVerified({
            assertActive,
            async verify() { return files.join(",") === "11.flac,12.flac"; },
            promote() { selected = "album"; return "done" as const; },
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
      return acquire({ ...stages, attempts: [1],
        async select() {
          for (const item of tracks) expect(admitItem({ item, claims, evicted: false },
            { available: true, allowReplacement: () => true })?.purpose).toBe("replacement");
          searches++;
          return { hash };
        },
        async exhausted() { throw new Error("No album"); },
      });
    });
    if (next !== "parked") ops.advance(claim, () => next);
    return ops.get("one")!.status;
  }
  try {
    {
      using db = new Database(file);
      runMigrations(db);
      new OperationStore(db, () => {}, () => now).enqueue("one", "album", "search", {});
    }
    await expect(tick()).rejects.toThrow("Lost add acknowledgement");
    now += 1001;
    expect(await tick()).toBe("ready");
    expect(observations).toBe(0);
    expect(await tick()).toBe("waiting");
    complete = true;
    {
      using db = new Database(file);
      expect(new OperationStore(db, () => {}, () => now).signalTransfers("torrent:" + hash)).toBe(1);
    }
    await expect(tick()).rejects.toThrow("Interrupted between tracks");
    expect(selected).toBe("original");
    now += 1001;
    expect(await tick()).toBe("done");
    expect({ selected, searches, probes, observations, adds })
      .toEqual({ selected: "album", searches: 1, probes: 2, observations: 2, adds: 1 });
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
