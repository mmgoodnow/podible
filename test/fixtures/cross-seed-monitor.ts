import { traceFixture } from "./engine-history";
import { operationRow } from "./operation-row";
import { forStateWrite } from "./inputs";
import { expect } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { InventoryStore } from "@podible/lifecycle/store";
import { openDatabase } from "../../src/db";
import { testStores } from "./stores";
import { crossSeedCommandSchema, crossSeedCommandHash } from "../../src/media/cross-seed-state";
import { planContentReuse } from "../../src/media/reuse-plan";
import { reuseDigest } from "@podible/application/reuse-digest";
import { captureReuseFile, captureReuseRoot, materializeReuseLayout, prepareReuseLayoutRoot } from "../../src/media/reuse-layout";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { fixtureMovie } from "../fixtures/movie-services";
import { TorrentNotFoundError, type TorrentClient } from "../../src/media/torrent-client";
import { testWorker } from "../fixtures/native-worker";

export async function fixture(mode: "optimistic" | "verified" | "clone" = "optimistic") {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "optimistic-monitor-")));
  const app = path.join(root, "app.sqlite");
  let db = openDatabase(app); let repo = testStores(traceFixture(db));
  const settings = repo.settings.ensureSettings(); settings.movies.managedRoot = root; repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "monitor", username: "monitor", isAdmin: true });
  const request = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
  await prepareVideoStorage(forStateWrite(repo), path.join(root, "objects"));
  const source = path.join(root, "objects", "source.mkv"), bytes = Buffer.from("synthetic media");
  await fs.writeFile(source, bytes, { mode: 0o444 });
  const owned = await captureReuseRoot({ rootPath: path.join(root, "objects"), markerName: ".podible-content.json" });
  const captured = await captureReuseFile({ root: owned, sourceId: "source", sourcePath: source });
  const hash = "a".repeat(40), clientId = `transmission:${randomUUID()}`;
  const plan = planContentReuse({ candidate: { identity: { v1: hash }, files: [{ path: "episode.mkv", size: bytes.length }],
    v1: { pieceLength: bytes.length, pieceHashes: [createHash("sha1").update(bytes).digest("hex")] } }, sources: [captured],
    policy: { version: 1, minReuseRatio: 1, maxExtraDownloadBytes: 0 } });
  await fs.mkdir(path.join(root, "downloads"));
  const layoutRoot = await prepareReuseLayoutRoot({ rootPath: path.join(root, "downloads", "reuse"), ownerId: clientId });
  const layout = await materializeReuseLayout({ plan, root: layoutRoot, capabilities: { cow: "unavailable", symlinkMode: "optimistic-read-only" }, verification: "optimistic" });
  if (layout.status !== "ready") throw new Error("Fixture layout failed");
  if (mode !== "optimistic") {
    const data = await fs.realpath(layout.dataPath), marker = path.join(path.dirname(data), ".podible-reuse-layout.json");
    const saved = JSON.parse(await fs.readFile(marker, "utf8"));
    saved.capabilities = mode === "verified" ? { cow: "unavailable", symlinkMode: "verified-read-only" }
      : { cow: "clone-force", symlinkMode: "never" };
    saved.definitionDigest = reuseDigest({ id: plan.id, root: layoutRoot, capabilities: saved.capabilities });
    if (mode === "clone") {
      const output = path.join(data, "episode.mkv");
      await fs.unlink(output); await fs.writeFile(output, bytes);
      const stat = await fs.lstat(output, { bigint: true });
      saved.files[0] = { path: "episode.mkv", kind: "clone", device: String(stat.dev), inode: String(stat.ino) };
    }
    await fs.writeFile(marker, JSON.stringify(saved));
  }
  const location = { rootId: "movies", relativePath: path.relative(path.join(root, "downloads"), await fs.realpath(layout.dataPath)) };
  const command = crossSeedCommandSchema.parse({ operationId: randomUUID(), scope: { media: "movie", targetId: request.targetId }, releaseId: 1 });
  const run = "reuse:" + command.operationId;
  repo.operations.enqueue(run,"reuse","run",{operationId:command.operationId});
  const id = db.query<{receipt:number}, [string]>("SELECT receipt FROM operations WHERE id=?").get(run)!.receipt;
  db.run("UPDATE operations SET status='done' WHERE id=?", [run]);
  const ref = { clientId, nativeId: hash };
  const receipt = { command, commandHash: crossSeedCommandHash(command), jobId: id, createdAt: new Date().toISOString() };
  repo.crossSeed.saveReceipt(receipt);
  const record = repo.reuse.reserveReuseTorrent(ref, location, "fixture", command.scope, command.operationId);
  db.transaction(() => {
    new InventoryStore(db).claim({ id: "managed:source", path: "source.mkv", sizeBytes: bytes.length });
    db.exec("INSERT INTO managed_content_file_keys(id,probe_json,created_at) VALUES('source','{}','now')");
  })();
  repo.crossSeed.recordOptimistic(command.operationId, { planId: plan.id, ref, location, plan });
  repo.crossSeed.saveReceipt({ ...receipt, outcome: { kind: "seeding", at: new Date().toISOString(),
    reason: "Assumed candidate", torrentId: record.id, infoHash: hash, planId: plan.id, verification: "assumed" } });
  let removed = false, removals = 0, stops = 0, mismatch = true, tracker = false, lostAck = false;
  const client: TorrentClient = { id: clientId, capabilities: { pausedAdd: true, recheck: true, derivedLayouts: true,
    metainfoVersions: [1], readOnlySeeding: true, optimisticSeeding: true },
    ensureAdded: async () => { throw new Error("Monitor must not add"); },
    inspect: async () => {
      if (removed) throw new TorrentNotFoundError();
      return { ref, location, seedOnly: true, state: "inactive", complete: true, bytesDone: bytes.length, sizeBytes: bytes.length,
        downloadBytesPerSecond: 0, observedAt: new Date().toISOString(), message: tracker ? "Tracker unavailable" : mismatch ? "Local error" : null,
        errorKind: tracker ? "tracker" : mismatch ? "storage" : null, integrityError: mismatch && !tracker ? "piece-mismatch" : null };
    },
    files: async () => { throw new Error("Monitor must not enumerate payloads"); },
    quiesce: async () => { stops++; }, recheck: async () => { throw new Error("Monitor must not hash"); },
    resume: async () => { throw new Error("Monitor must not resume"); },
    removeRecord: async () => { removals++; removed = true; if (lostAck) { lostAck = false; throw new Error("Lost remove acknowledgement"); } }
  };
  let runtime: Awaited<ReturnType<typeof testWorker>> | undefined;
  let inFlightJobId = 0;
  const collect = async () => {
    const pending = inFlightJobId && operationRow(repo.db, inFlightJobId)!.id;
    const before = pending ? repo.operations.get(pending) : null;
    runtime ??= await testWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {},
      stewardshipAdapters: { connection: null, retirement: { daemon: null }, optimistic: { client: () => client } },
    });
    const next = repo.jobs.schedule({ type: "torrent_stewardship_collect", maxAttempts: 1 }); await runtime.reconcile();
    const end = Date.now() + 5000;
    while (!["succeeded", "failed"].includes(repo.jobs.getJobStatus(next.id) ?? "")) {
      if (Date.now() > end) throw new Error("Monitor runtime timed out"); await Bun.sleep(10);
    }
    if (pending) expect(repo.operations.get(pending)).toEqual(before);
    expect(repo.jobs.getJob(next.id)?.error).toBeNull(); expect(repo.jobs.getJobStatus(next.id)).toBe("succeeded");
  };
  return { root, source, bytes, command, ref, location, plan, record, client, collect,
    get repo() { return repo; }, get db() { return db; }, counts: () => ({ removals, stops }),
    tracker: () => { tracker = true; }, loseAck: () => { lostAck = true; },
    inFlight: () => {
      inFlightJobId = id;
      db.run("UPDATE operations SET status='ready',due_ms=? WHERE id=?", [Date.now()+3600000,run]);
    },
    restart: async () => { await runtime?.stop(); runtime = undefined; db.close(); db = openDatabase(app); repo = testStores(traceFixture(db)); },
    close: async () => { await runtime?.stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}
