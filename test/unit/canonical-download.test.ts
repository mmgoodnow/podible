import { expect, test } from "bun:test";
import { mkdirSync, promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { createHash, randomUUID } from "node:crypto";
import { Worker } from "node:worker_threads";
import bencode from "bencode";
import { inspectMetainfo } from "../../src/media/metainfo";
import { initializeManagedContent } from "../../src/media/library-view";
import { inspectCanonicalDownload, prepareCanonicalDownload, readCanonicalDownload, resolveDownloadFile, sealCanonicalDownload,
  finalizeCanonicalDownloadFile, finalizedCanonicalObject } from "../../src/media/canonical-download";
import { adoptContentFile } from "../../src/media/content-store";
import { adoptBookContent, prepareBookStorage } from "../../src/library/book-storage";
import { inspectImportPath } from "../../src/library/importer";
import type { TorrentClient } from "../../src/media/torrent-client";
import { canonicalFinalizationPrometheus } from "../../src/media/acquisition-latency";
import { executionDiagnostics, withExecutionEffects } from "../../src/runtime/execution-effects";

async function fixture(book = false, firstChapter = "first chapter") {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "canonical-download-")));
  const contentRoot = book ? await prepareBookStorage(root) : path.join(root, "objects");
  if (!book) await initializeManagedContent(contentRoot);
  const sourceRoot = path.join(root, "downloads"); await fs.mkdir(sourceRoot);
  const members = [{ path: "chapter01.mp3", text: firstChapter }, { path: "chapter02.mp3", text: "second chapter" }, { path: "release.nfo", text: "sidecar" }];
  const bytes = Buffer.concat(members.map(member => Buffer.from(member.text)));
  const metainfo = bencode.encode({ info: { name: "Book", files: members.map(member => ({ length: Buffer.byteLength(member.text), path: [member.path] })),
    "piece length": bytes.length > 16384 ? 8 * 1024 ** 2 : 16384, pieces: createHash("sha1").update(bytes).digest() } });
  const input = { contentRoot, sourceRoot, metainfo, clientId: "fixture-client", allowCreate: true };
  const plan = (await prepareCanonicalDownload(input))!;
  const ref = { clientId: input.clientId, nativeId: plan.infoHash };
  const client = { id: ref.clientId, sealDownload: async () => {} } as unknown as TorrentClient;
  return { root, contentRoot, sourceRoot, input, members, plan, ref, client,
    async fill() { for (const member of members) await fs.writeFile(path.join(sourceRoot, "Book", member.path), member.text); },
    close: () => fs.rm(root, { recursive: true, force: true }) };
}

test("repeating a completed seal revalidates files without another daemon stop", async () => {
  const f = await fixture();
  try {
    await f.fill();
    let stops = 0;
    f.client.sealDownload = async () => { stops++; };
    const seal = () => sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    await seal();
    await seal();
    expect(stops).toBe(1);
    await fs.truncate(path.join(f.sourceRoot, f.plan.files[0]!.path), 0);
    await expect(seal()).rejects.toThrow();
    expect(stops).toBe(1);
  } finally { await f.close(); }
});

const sample = (media: string, series: string, phase?: string) => {
  const prefix = `podible_canonical_finalization_${series}{media="${media}"${phase ? `,phase="${phase}"` : ""}} `;
  return Number(canonicalFinalizationPrometheus().split("\n").find(line => line.startsWith(prefix))?.slice(prefix.length));
};

test("metadata-only finalization reports receipt timings from the worker; replay does not count", async () => {
  const bytes = "a".repeat(4 * 1024 ** 2) + "different tail";
  const f = await fixture(false, bytes);
  try {
    const file = f.plan.files[0]!, view = path.join(f.sourceRoot, file.path);
    await f.fill();
    await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    const phases = ["revalidate", "proof_persist"];
    const counts = phases.map(phase => sample("tv", "seconds_count", phase));
    const before = sample("tv", "bytes_total");
    const worker = new Worker(new URL("../fixtures/canonical-finalization-worker.ts", import.meta.url), {
      workerData: { contentRoot: f.contentRoot, sourceRoot: f.sourceRoot, view, size: file.size },
    });
    try {
      type Result = NonNullable<Awaited<ReturnType<typeof finalizeCanonicalDownloadFile>>>;
      const { first, replay } = await new Promise<{ first: Result; replay: Result }>((resolve, reject) => {
        worker.once("message", resolve);
        worker.once("error", reject);
        worker.once("exit", code => reject(new Error(`Fixture worker exited before delivering a result: ${code}`)));
      });
      expect(first).toEqual({ id: file.id, relativePath: file.relativePath!, sizeBytes: file.size });
      expect(replay).toEqual(first);
      for (let i = 0; i < 100 && sample("tv", "bytes_total") === before; i++) await Bun.sleep(10);
      expect(sample("tv", "bytes_total") - before).toBe(file.size);
      expect(canonicalFinalizationPrometheus()).not.toContain('phase="sha256"');
      for (const [i, phase] of phases.entries()) {
        expect(sample("tv", "seconds_count", phase)).toBe(counts[i]! + 1);
        expect(sample("tv", "seconds_sum", phase)).toBeGreaterThan(0);
      }
      expect(await finalizedCanonicalObject(f.contentRoot, path.join(f.contentRoot, file.relativePath!))).toEqual(first);
    } finally { await worker.terminate(); }
  } finally { await f.close(); }
});

test("a failed proof persistence does not report success or leave a temporary receipt", async () => {
  const f = await fixture();
  try {
    const file = f.plan.files[0]!, view = path.join(f.sourceRoot, file.path);
    const canonical = path.join(f.contentRoot, file.relativePath!), proof = canonical + ".podible-finalized.json";
    await f.fill();
    await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    const before = sample("other", "seconds_count", "proof_persist");
    await expect(withExecutionEffects({
      jobId: 1, runId: "proof-failure", stepName: "fixture", signal: new AbortController().signal,
    }, () => finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size, () => {
      if (executionDiagnostics().some(item => item.runId === "proof-failure" && item.phases.at(-1)?.name === "canonical-revalidate"))
        mkdirSync(proof);
    }))).rejects.toThrow();
    expect((await fs.lstat(proof)).isDirectory()).toBe(true);
    expect((await fs.readdir(path.dirname(proof))).filter(name => name.endsWith(".tmp"))).toEqual([]);
    expect(sample("other", "seconds_count", "proof_persist")).toBe(before);
    await fs.rmdir(proof);
    expect(await finalizedCanonicalObject(f.contentRoot, canonical)).toBeNull();
    expect(await finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size)).toEqual(
      await finalizedCanonicalObject(f.contentRoot, canonical));
    expect(sample("other", "seconds_count", "proof_persist")).toBe(before + 1);
  } finally { await f.close(); }
});

test("initial torrent is a persisted view of private canonical objects; finalization uses only metadata and sidecars stay local", async () => {
  const f = await fixture();
  try {
    expect(f.plan.ready).toBe(true); expect(f.plan.sealed).toBe(false);
    const file = f.plan.files[0]!, view = path.join(f.sourceRoot, file.path), canonical = path.join(f.contentRoot, file.relativePath!);
    expect((await fs.lstat(view)).isSymbolicLink()).toBe(true);
    expect(await fs.readlink(view)).toBe(canonical);
    expect(await prepareCanonicalDownload(f.input)).toEqual(f.plan);
    await expect(finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size)).rejects.toThrow("active writer");
    await f.fill(); const before = await fs.stat(canonical, { bigint: true });
    await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    const priorCount = sample("other", "seconds_count", "proof_persist");
    let checks = 0;
    await expect(finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size, () => {
      if (++checks > 1) throw new Error("Lost ownership");
    })).rejects.toThrow("Lost ownership");
    expect(await finalizedCanonicalObject(f.contentRoot, canonical)).toBeNull();
    expect(sample("other", "seconds_count", "proof_persist")).toBe(priorCount);
    const result = await adoptContentFile({ contentRoot: f.contentRoot, sourceRoot: f.sourceRoot, sourcePath: view, fileId: randomUUID(), expectedSize: file.size });
    expect(result.id).toBe(file.id); expect(result.relativePath).toBe(file.relativePath!);
    expect(result).not.toHaveProperty("sha256");
    expect((await fs.stat(canonical, { bigint: true })).ino).toBe(before.ino);
    expect(await finalizedCanonicalObject(f.contentRoot, canonical)).toEqual(result);
    expect(await adoptContentFile({ contentRoot: f.contentRoot, sourceRoot: f.sourceRoot, sourcePath: view, fileId: randomUUID(), expectedSize: file.size })).toEqual(result);
    const sidecar = path.join(f.sourceRoot, "Book", "release.nfo");
    expect((await fs.lstat(sidecar)).isFile()).toBe(true);
    expect(f.plan.files[2]!.relativePath).toBeNull();
    expect(await readCanonicalDownload(f.contentRoot, f.sourceRoot)).toMatchObject({ sealed: true });
    await fs.unlink(view);
    expect(await fs.readFile(canonical, "utf8")).toBe(f.members[0]!.text);
    expect(await prepareCanonicalDownload(f.input)).toMatchObject({ sealed: true });
    expect(await fs.readlink(view)).toBe(canonical);
  } finally { await f.close(); }
});

test("seal rejects an invalid member before contacting the daemon and rechecks flushed bytes before persisting", async () => {
  const f = await fixture();
  try {
    let daemonCalls = 0;
    const sidecar = path.join(f.sourceRoot, "Book", "release.nfo");
    const client = { ...f.client, sealDownload: async () => {
      daemonCalls++;
      expect(executionDiagnostics().find(item => item.runId === "seal-fixture")?.phases.at(-1)?.name).toBe("canonical-seal:daemon");
      if (daemonCalls === 1) await fs.writeFile(sidecar, "truncated");
    } };
    const seal = () => withExecutionEffects({
      jobId: 1, runId: "seal-fixture", stepName: "tv:seal-download", signal: new AbortController().signal,
    }, async () => {
      await sealCanonicalDownload(f.contentRoot, f.sourceRoot, client, f.ref);
      expect(executionDiagnostics().find(item => item.runId === "seal-fixture")?.phases.map(phase => phase.name)).toEqual([
        "canonical-seal:read-reservation", "canonical-seal:preflight", "canonical-seal:daemon", "canonical-seal:verify", "canonical-seal:persist",
      ]);
    });
    await f.fill();
    await fs.unlink(sidecar);
    await fs.symlink(f.contentRoot, sidecar);
    await expect(seal()).rejects.toThrow("Invalid torrent-specific sidecar");
    expect(daemonCalls).toBe(0);
    await fs.unlink(sidecar);
    await f.fill();
    await expect(seal()).rejects.toThrow("escaped its declared canonical regular object");
    expect(daemonCalls).toBe(1);
    expect((await readCanonicalDownload(f.contentRoot, f.sourceRoot))?.sealed).toBe(false);
    await f.fill();
    await seal();
    expect(daemonCalls).toBe(2);
    expect((await readCanonicalDownload(f.contentRoot, f.sourceRoot))?.sealed).toBe(true);
  } finally { await f.close(); }
});

test("old receipts remain reusable, but a same-size edit invalidates the recorded identity", async () => {
  const f = await fixture();
  try {
    const file = f.plan.files[0]!, view = path.join(f.sourceRoot, file.path);
    const canonical = path.join(f.contentRoot, file.relativePath!), proof = canonical + ".podible-finalized.json";
    await f.fill();
    await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    const fresh = (await finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size))!;
    const sha256 = createHash("sha256").update(f.members[0]!.text).digest("hex");
    const { version: _version, contentOwner: _owner, ...identity } = JSON.parse(await fs.readFile(proof, "utf8"));
    const legacy = { ...identity, sourceRoot: f.sourceRoot, sha256 };
    await fs.writeFile(proof, JSON.stringify(legacy));
    expect(await finalizedCanonicalObject(f.contentRoot, canonical)).toEqual({ ...fresh, sha256 });

    await fs.chmod(canonical, 0o600);
    await fs.writeFile(canonical, Buffer.alloc(file.size));
    expect((await fs.stat(canonical)).size).toBe(file.size);
    await expect(finalizedCanonicalObject(f.contentRoot, canonical)).rejects.toThrow("Finalized canonical object changed");
  } finally { await f.close(); }
});

test("finalized objects survive storage relocation and removal of their original torrent view", async () => {
  const f = await fixture();
  const movedRoot = `${f.root}-moved`;
  try {
    await f.fill(); await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    const file = f.plan.files[0]!, canonical = path.join(f.contentRoot, file.relativePath!);
    const result = await finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, path.join(f.sourceRoot, file.path), file.size);
    const proof = JSON.parse(await fs.readFile(canonical + ".podible-finalized.json", "utf8"));
    expect(proof).toMatchObject({ version: 2, contentOwner: f.plan.contentOwner });
    expect(proof).not.toHaveProperty("sourceRoot");
    await fs.rename(f.root, movedRoot);
    const root = path.join(movedRoot, path.relative(f.root, f.contentRoot));
    const moved = path.join(root, file.relativePath!);
    expect(await finalizedCanonicalObject(root, moved)).toEqual(result);
    await fs.rm(path.join(movedRoot, "downloads"), { recursive: true });
    await fs.rm(path.join(root, ".podible-downloads"), { recursive: true });
    expect(await finalizedCanonicalObject(root, moved)).toEqual(result);
    expect(await fs.readFile(moved, "utf8")).toBe(f.members[0]!.text);
  } finally { await f.close(); await fs.rm(movedRoot, { recursive: true, force: true }); }
});

test("legacy pre-move receipts require a matching sealed current reservation", async () => {
  const f = await fixture();
  try {
    await f.fill(); await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    const file = f.plan.files[0]!, view = path.join(f.sourceRoot, file.path);
    const canonical = path.join(f.contentRoot, file.relativePath!), proofPath = canonical + ".podible-finalized.json";
    const result = await finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size);
    const { version: _version, contentOwner: _owner, ...identity } = JSON.parse(await fs.readFile(proofPath, "utf8"));
    const legacy = { ...identity, sourceRoot: path.join(f.root, "old-storage", "downloads") };
    await fs.writeFile(proofPath, JSON.stringify(legacy));
    await expect(finalizedCanonicalObject(f.contentRoot, canonical)).rejects.toThrow("differs from its reservation");
    expect(await finalizedCanonicalObject(f.contentRoot, canonical, f.sourceRoot)).toEqual(result);
    expect(await finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size)).toEqual(result);
    const manifest = path.join(f.contentRoot, ".podible-downloads", createHash("sha256").update(f.sourceRoot).digest("hex") + ".json");
    const plan = JSON.parse(await fs.readFile(manifest, "utf8"));
    await fs.writeFile(manifest, JSON.stringify({ ...plan, sealed: false }));
    await expect(finalizedCanonicalObject(f.contentRoot, canonical, f.sourceRoot)).rejects.toThrow("differs from its reservation");
    await fs.writeFile(manifest, JSON.stringify(plan));
    await fs.writeFile(proofPath, JSON.stringify({ ...legacy, sizeBytes: legacy.sizeBytes + 1 }));
    await expect(finalizedCanonicalObject(f.contentRoot, canonical, f.sourceRoot)).rejects.toThrow("differs from its reservation");
    await fs.writeFile(proofPath, JSON.stringify({ ...legacy, inode: "0" }));
    await expect(finalizedCanonicalObject(f.contentRoot, canonical, f.sourceRoot)).rejects.toThrow("differs from its reservation");
  } finally { await f.close(); }
});

test("portable finalization still rejects foreign ownership and mismatched object identity", async () => {
  const f = await fixture();
  try {
    await f.fill(); await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    const file = f.plan.files[0]!, canonical = path.join(f.contentRoot, file.relativePath!);
    const proofPath = canonical + ".podible-finalized.json";
    await finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, path.join(f.sourceRoot, file.path), file.size);
    const proof = JSON.parse(await fs.readFile(proofPath, "utf8"));
    await fs.writeFile(proofPath, JSON.stringify({ ...proof, contentOwner: randomUUID() }));
    await expect(finalizedCanonicalObject(f.contentRoot, canonical)).rejects.toThrow("owner changed");
    await fs.writeFile(proofPath, JSON.stringify({ ...proof, id: randomUUID() }));
    await expect(finalizedCanonicalObject(f.contentRoot, canonical)).rejects.toThrow("object identity");
    await fs.writeFile(proofPath, JSON.stringify({ ...proof, relativePath: f.plan.files[1]!.relativePath }));
    await expect(finalizedCanonicalObject(f.contentRoot, canonical)).rejects.toThrow("object identity");
  } finally { await f.close(); }
});

test("a joining reader cannot repair another writer's missing link", async () => {
  const f = await fixture();
  try {
    const view = path.join(f.sourceRoot,f.plan.files[0]!.path);
    const request = {...f.input,metadata:inspectMetainfo(f.input.metainfo)};
    expect(await inspectCanonicalDownload(request)).toEqual(f.plan);
    await fs.unlink(view);
    await expect(inspectCanonicalDownload(request)).rejects.toThrow("Missing shared download link");
    await expect(fs.lstat(view)).rejects.toMatchObject({code:"ENOENT"});
    await prepareCanonicalDownload(f.input);
    expect((await fs.lstat(view)).isSymbolicLink()).toBe(true);
  } finally { await f.close(); }
});

test("canonical layout survives reservation interruption without truncating bytes or changing identity", async () => {
  const f = await fixture();
  try {
    const file = f.plan.files[0]!, canonical = path.join(f.contentRoot, file.relativePath!);
    await f.fill();
    const before = await fs.stat(canonical, { bigint: true });
    expect(await prepareCanonicalDownload({ ...f.input, allowCreate: false })).toEqual(f.plan);
    expect(await fs.readFile(canonical, "utf8")).toBe(f.members[0]!.text);
    expect((await fs.stat(canonical, { bigint: true })).ino).toBe(before.ino);
    await fs.unlink(canonical);
    await expect(prepareCanonicalDownload(f.input)).rejects.toThrow("missing or was replaced");
    await expect(fs.lstat(canonical)).rejects.toMatchObject({ code: "ENOENT" });
  } finally { await f.close(); }
});

test("interruption before add and concurrent retries keep the original persisted reservation", async () => {
  const f = await fixture();
  try {
    const sourceRoot = path.join(f.root, "interrupted"); await fs.mkdir(sourceRoot);
    let calls = 0;
    await expect(prepareCanonicalDownload({ ...f.input, sourceRoot, assertActive() {
      if (++calls === 3) throw new Error("execution lost");
    } })).rejects.toThrow("execution lost");
    const pending = (await readCanonicalDownload(f.contentRoot, sourceRoot))!;
    expect(pending.ready).toBe(false);
    const file = pending.files[0]!, view = path.join(sourceRoot, file.path), canonical = path.join(f.contentRoot, file.relativePath!);
    await fs.writeFile(view, f.members[0]!.text);
    const before = await fs.stat(canonical, { bigint: true });
    const results = await Promise.all([prepareCanonicalDownload({ ...f.input, sourceRoot }), prepareCanonicalDownload({ ...f.input, sourceRoot })]);
    expect(results[0]).toEqual(results[1]); expect(results[0]!.files.map(file => file.id)).toEqual(pending.files.map(file => file.id));
    expect((await fs.stat(canonical, { bigint: true })).ino).toBe(before.ino);
    expect(await fs.readFile(canonical, "utf8")).toBe(f.members[0]!.text);
    expect((await fs.stat(canonical)).mode & 0o004).toBe(0o004);
  } finally { await f.close(); }
});

test("arbitrary links, replaced canonical objects, foreign roots and changed metainfo are not adopted", async () => {
  const f = await fixture();
  try {
    const file = f.plan.files[0]!, view = path.join(f.sourceRoot, file.path);
    await f.fill();
    await expect(prepareCanonicalDownload({ ...f.input, clientId: "another-client" })).rejects.toThrow("differs");
    await fs.unlink(view); await fs.symlink(path.join(f.sourceRoot, "Book", "chapter02.mp3"), view);
    await expect(resolveDownloadFile(f.contentRoot, f.sourceRoot, view, file.size)).rejects.toThrow("replaced");
    await expect(prepareCanonicalDownload(f.input)).rejects.toThrow("no longer points");
    await expect(resolveDownloadFile(f.contentRoot, f.sourceRoot, path.join(f.sourceRoot, "..", "escape.mp3"))).rejects.toThrow();
  } finally { await f.close(); }
});

test("book import and inspection reuse declared canonical objects, preserving ordered torrent filenames", async () => {
  const f = await fixture(true);
  try {
    await f.fill(); await sealCanonicalDownload(f.contentRoot, f.sourceRoot, f.client, f.ref);
    for (const file of f.plan.files.filter(file => file.relativePath)) {
      const view = path.join(f.sourceRoot, file.path), canonical = path.join(f.contentRoot, file.relativePath!);
      await finalizeCanonicalDownloadFile(f.contentRoot, f.sourceRoot, view, file.size);
      expect(await adoptBookContent(f.root, canonical)).toBe(canonical);
    }
    const inspected = await inspectImportPath(f.sourceRoot, f.root);
    expect(inspected.filter(file => file.supportedAudio).map(file => path.basename(file.sourcePath))).toEqual(["chapter01.mp3", "chapter02.mp3"]);
    const file = f.plan.files[0]!;
    await fs.writeFile(path.join(f.contentRoot, file.relativePath!), "x".repeat(file.size));
    await expect(adoptBookContent(f.root, path.join(f.contentRoot, file.relativePath!))).rejects.toThrow("changed");
  } finally { await f.close(); }
});

test("ordinary preexisting download layouts stay legacy rather than being silently converted", async () => {
  const f = await fixture();
  try {
    const sourceRoot = path.join(f.root, "legacy"); await fs.mkdir(sourceRoot); await fs.writeFile(path.join(sourceRoot, "unowned"), "old");
    expect(await prepareCanonicalDownload({ ...f.input, sourceRoot, allowCreate: false })).toBeNull();
    await expect(prepareCanonicalDownload({ ...f.input, sourceRoot })).rejects.toThrow("existing torrent layout");
  } finally { await f.close(); }
});
