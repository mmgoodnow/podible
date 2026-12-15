import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { acquire } from "@podible/engine/acquisition";
import { itemKey } from "@podible/engine/item";
import { fileClaims } from "@podible/engine/rules";
import { installLifecycle } from "@podible/lifecycle/schema";
import { LifecycleStore } from "@podible/lifecycle/store";

const tracks = [1, 2].map(id => ({ media: "album-track", id }));
const itemIds = tracks.map(itemKey);
const album = {
  family: "album", workId: "live-set",
  items: tracks.map(track => ({ id: itemKey(track), format: track.media, policyKey: "lossless" })),
};

function open(snapshot?: Uint8Array) {
  const db = snapshot ? Database.deserialize(snapshot) : new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  if (!snapshot) installLifecycle(db);
  return db;
}

const release = (name: string) => ({ id: "release:" + name, provider: "fixture", externalId: name });
const transfer = (name: string) => ({ id: "transfer:" + name, clientId: "fixture", nativeId: name });
const disc = (name: string) => ({ id: "disc:" + name, path: name + ".flac", sizeBytes: 4096 });

function acquireAlbum(store: LifecycleStore, id: string, reason: "initial" | "upgrade", interrupt = false) {
  store.begin({ id, reason, itemIds });
  return acquire({
    items: tracks, attempts: [release(id)],
    assertActive() {
      if (store.status(id) !== "open") throw new Error("Album acquisition closed");
    },
    async select(candidate) { return candidate; },
    async attach(candidate) {
      const bound = transfer(candidate.externalId);
      store.attach({ acquisitionId: id, release: candidate, transfer: bound });
      return bound;
    },
    async download(bound) {
      return { transferId: bound.id, file: disc(bound.nativeId) };
    },
    async inspect({ transferId, file }) {
      // A continuous recording covers both cue points with one physical file.
      const claim = fileClaims(tracks, [file], entry => entry.id);
      const recording = claim(file.id, tracks);
      return { transferId, items: itemIds.map(itemId => ({ itemId, files: [recording] })) };
    },
    async claim(inspection) {
      const versionId = "version:" + id;
      store.stage({ acquisitionId: id, versionId, ...inspection });
      return { versionId };
    },
    async publish({ versionId }) {
      if (interrupt) throw new Error("Interrupted after staging");
      store.activate(versionId, itemIds);
      return "done" as const;
    },
    async exhausted() { throw new Error("No album release"); },
  });
}

test("two listeners share a disc; a staged upgrade survives restart without replacing the verified edition", async () => {
  let snapshot: Uint8Array;
  {
    using db = open();
    const store = new LifecycleStore(db);
    store.request({ ...album, id: "first", userId: 1 });
    store.request({ ...album, id: "second", userId: 2 });
    expect(await acquireAlbum(store, "original", "initial")).toBe("done");
    expect(store.status("original")).toBe("finished");
    await expect(acquireAlbum(store, "remaster", "upgrade", true)).rejects.toThrow("Interrupted after staging");
    snapshot = db.serialize();
  }

  using db = open(snapshot);
  const store = new LifecycleStore(db);
  const version = store.item(itemIds[0]!).staged!;
  expect(version).toBe("version:remaster");
  expect(store.status("remaster")).toBe("open");
  const history = itemIds.map(id => store.history(id));
  expect(() => store.activate(version, itemIds.slice(0, 1))).toThrow();
  expect(itemIds.map(id => store.history(id))).toEqual(history);
  for (const id of itemIds) {
    expect(store.item(id)).toMatchObject({ claims: 2, active: "version:original", staged: version });
  }

  store.begin({ id: "mirror", reason: "reuse", itemIds });
  const mirror = transfer("mirror");
  store.attach({ acquisitionId: "mirror", release: release("mirror"), transfer: mirror });
  const remaster = disc("remaster").id;
  expect(() => store.reuse("mirror", mirror.id, [remaster])).toThrow();

  store.activate(version, itemIds);
  expect(store.status("remaster")).toBe("finished");
  expect(() => store.activate(version, itemIds)).toThrow();
  expect(() => store.reuse("mirror", mirror.id, [disc("original").id])).toThrow();
  expect(() => store.reuse("mirror", mirror.id, [remaster, remaster])).toThrow();
  expect(store.status("mirror")).toBe("open");
  store.reuse("mirror", mirror.id, [remaster]);
  expect(store.status("mirror")).toBe("finished");
  for (const id of itemIds) {
    expect(store.item(id)).toMatchObject({ active: version, staged: null });
    const events = store.history(id);
    expect(events.filter(e => e.event === "activated").map(e => e.reference)).toEqual(["version:original", version]);
    expect(events.filter(e => e.event === "reused").map(e => e.reference)).toEqual([mirror.id]);
  }
});

test("only the last listener withdrawing cancels open work and neither withdrawal unpublishes the disc", async () => {
  using db = open();
  const store = new LifecycleStore(db);
  const first = { ...album, id: "first", userId: 1 };
  store.request(first);
  expect(() => store.request(first)).toThrow();
  store.request({ ...album, id: "second", userId: 2, items: album.items.slice(1) });
  await acquireAlbum(store, "original", "initial");
  await expect(acquireAlbum(store, "pending", "upgrade", true)).rejects.toThrow("Interrupted after staging");
  expect(() => store.withdraw("first", 2)).toThrow();
  store.withdraw("first", 1);
  expect(store.status("pending")).toBe("open");
  expect(itemIds.map(id => store.item(id).claims)).toEqual([0, 1]);
  expect(store.item(itemIds[1]!).staged).toBe("version:pending");
  store.withdraw("second", 2);
  expect(store.status("pending")).toBe("cancelled");
  expect(() => store.activate("version:pending", itemIds)).toThrow();
  for (const id of itemIds) expect(store.item(id)).toMatchObject({ claims: 0, active: "version:original", staged: null });
});

test("staging requires exact track coverage and rolls back conflicting evidence for a shared file", () => {
  using db = open();
  const store = new LifecycleStore(db);
  store.request({ ...album, id: "first", userId: 1 });
  const acquisitionId = "original";
  store.begin({ id: acquisitionId, reason: "initial", itemIds });
  const bound = transfer(acquisitionId);
  store.attach({ acquisitionId, release: release(acquisitionId), transfer: bound });
  const file = disc(acquisitionId);
  const items = itemIds.map(itemId => ({ itemId, files: [file] }));
  const stage = (coverage: typeof items) => store.stage({
    acquisitionId, transferId: bound.id, versionId: "candidate", items: coverage,
  });
  const before = itemIds.map(id => store.history(id));
  expect(() => stage(items.slice(0, 1))).toThrow();
  expect(() => stage([items[0]!, items[0]!])).toThrow();
  expect(() => stage([items[0]!, { ...items[1]!, files: [{ ...file, sizeBytes: 1 }] }])).toThrow();
  expect(itemIds.map(id => store.history(id))).toEqual(before);
  for (const id of itemIds) expect(store.item(id)).toMatchObject({ staged: null, active: null });
  stage(items);
  expect(() => stage(items)).toThrow();
  for (const id of itemIds) expect(store.item(id)).toMatchObject({ staged: "candidate", active: null });
});
