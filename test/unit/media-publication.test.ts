import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { activateVerified } from "@podible/engine/activation";
import { publishToPlex } from "../../src/media/publication";
import { bookFilesUnder, bookReferences, claimAssetFiles, claimManagedFile, managedFile, physicalFileProof } from "../../src/media/file-inventory";

test("file mappings and claims commit or roll back as one change", () => {
  const db = new Database(":memory:");
  try {
    db.exec(`CREATE TABLE managed_content_files(id TEXT PRIMARY KEY,relative_path TEXT,size_bytes INTEGER,probe_json TEXT,created_at TEXT);
      CREATE TABLE asset_files(asset_id INTEGER,path TEXT,source_path TEXT,identity_path TEXT,size INTEGER,start INTEGER,end INTEGER,duration_ms INTEGER,title TEXT,updated_at TEXT)`);
    const file = { id: "one", relativePath: "one.mkv", sizeBytes: 1, probe: { width: 720 } };
    const book = { path: "/books/1", sourcePath: "/seed/1", identityPath: "/old/1", size: 2, start: 0, end: 2, durationMs: 0 };
    expect(() => claimManagedFile(db, file, "now")).toThrow("transaction");
    expect(() => db.transaction(() => {
      claimManagedFile(db, file, "now");
      claimAssetFiles(db, 1, [book], "now");
      throw new Error("mapping failed");
    })()).toThrow("mapping failed");
    expect(managedFile(db, file.id)).toBeNull();
    expect(bookFilesUnder(db, "/seed")).toBe(0);
    db.transaction(() => {
      claimAssetFiles(db, 1, [book], "now");
      claimManagedFile(db, file, "now");
      claimManagedFile(db, file, "now", JSON.stringify);
    })();
    const paths = [book.path, book.sourcePath, book.identityPath];
    expect(bookReferences(db, [...paths, "/other"])).toEqual(new Set(paths));
    for (const name of paths) {
      expect(bookFilesUnder(db, path.dirname(name))).toBe(1);
    }
    expect(bookFilesUnder(db, "/see")).toBe(0);
    expect(() => db.transaction(() =>
      claimManagedFile(db, { ...file, sizeBytes: 5 }, "later", JSON.stringify))()).toThrow("different content");
    expect(managedFile(db, file.id)?.size_bytes).toBe(1);
  } finally { db.close(); }
});

test("an equal-sized replacement or symlink during review cannot inherit the original proof", async () => {
  const dir = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "inventory-")));
  try {
    const file = path.join(dir, "file");
    const proof = () => physicalFileProof([{ path: file, size: 3 }]);
    await fs.writeFile(file, "abc");
    const first = await proof();
    expect(first).not.toBeNull();
    await fs.rename(file, file + ".old");
    await fs.writeFile(file, "xyz");
    expect(await proof()).not.toBe(first);
    await fs.unlink(file);
    await fs.symlink(file + ".old", file);
    expect(await proof()).toBeNull();
  } finally { await fs.rm(dir, { recursive: true }); }
});

test("losing ownership while verifying prevents selection", async () => {
  let active = true, promoted = false;
  await expect(activateVerified({
    assertActive() { if (!active) throw new Error("withdrawn"); },
    async verify() { active = false; return true; },
    promote() { promoted = true; },
    unverified() {},
  })).rejects.toThrow("withdrawn");
  expect(promoted).toBe(false);
});

for (const media of ["movie", "tv"] as const) test(media + " pending verification keeps the old copy and skips cleanup", async () => {
  const calls: string[] = [];
  const attempt = (verified: boolean) => publishToPlex({
    media, viewRoot: "/test/" + media, assertActive() {},
    stage() { calls.push("stage"); return 7; },
    async reconcile() { calls.push("view"); },
    evidence: () => "new-path",
    async verify(name) { calls.push("check:" + name); return verified; },
    pendingIsExpected: true, failure: "pending",
    async promote(revision) { calls.push("select:" + revision); },
    complete() { calls.push("ready"); },
  });
  expect(await attempt(false)).toBe(false);
  expect(calls.splice(0)).toEqual(["stage", "view", "check:new-path"]);
  expect(await attempt(true)).toBe(true);
  expect(calls).toEqual(["stage", "view", "check:new-path", "select:7", "view", "ready"]);
});
