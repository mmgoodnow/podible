import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { runMigrations } from "../../src/db";
import { inspectMetainfo } from "../../src/media/metainfo";
import { registerLibraryDownload, registerTransfer } from "../../src/media/transfer-manager";
import { idleTorrentUseRevision } from "../../src/media/torrent-retirement-admission";
import { withExecutionEffects } from "../../src/runtime/execution-effects";
import { pauseIfUnneeded, recheckDownload, resumeDownload } from "../../src/media/transfer-controls";
import { TorrentNotFoundError, type TorrentSnapshot } from "../../src/media/torrent-client";
import { BooksRepo } from "../../src/repo";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";

async function fixture() {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "transfer-manager-")));
  const db = new Database(":memory:");
  runMigrations(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "1", username: "fixture", isAdmin: true });
  const request = repo.movies.request(user.id, fixtureMovie, repo.getSettings().movies.qualityPolicy);
  const { acquisition } = repo.movies.startAcquisition(request.targetId, "initial",
    () => repo.createJob({ type: "movie_acquire" }).id);
  const { services, stats, addOffer } = createFixtureMovieServices(root);
  const offer = addOffer("test", 1920);
  const metainfo = await services.fetchMetainfo(offer);
  const layout = { rootId: "movies", owner: "Podible Movies", contentRoot: path.join(root, "objects"),
    downloadRoot: path.join(root, "downloads") };
  await mkdir(layout.contentRoot);
  const input: Parameters<typeof registerLibraryDownload>[1] = {
    client: services.client, records: repo.movies, layout,
    acquisitionId: acquisition.id, offerKey: offer.key,
    intent: { location: { rootId: "movies", relativePath: "one" } },
    metainfo, metadata: inspectMetainfo(metainfo), currentMetainfo: () => metainfo,
    assertActive() {}, blocked: () => false, async checkStorage() {}, recordPick() {},
  };
  return { repo, input, stats, request, async [Symbol.asyncDispose]() {
    db.close();
    await rm(root, { recursive: true, force: true });
  } };
}

test("concurrent registrations resolve a stale location inside the lock and share one transfer", async () => {
  await using f = await fixture();
  const a = registerLibraryDownload(f.repo, f.input);
  const b = registerLibraryDownload(f.repo, { ...f.input, intent: { location: { rootId: "movies", relativePath: "two" } } });
  expect(await a).toMatchObject({ location: f.input.intent.location, existingId: null });
  const existing = f.repo.movies.torrent(f.input.client.id, f.input.metadata.infoHash)!;
  expect(await b).toMatchObject({ location: f.input.intent.location, existingId: existing.id });
  expect(f.stats.snatches).toBe(1);
  await expect(registerLibraryDownload(f.repo, { ...f.input, layout: { ...f.input.layout, owner: "Other" } }))
    .rejects.toThrow("ownership conflicts");
});

test("a failed pick rolls back the binding; replay adopts the client's existing transfer", async () => {
  await using f = await fixture();
  const { client, metadata } = f.input;
  await expect(registerLibraryDownload(f.repo, { ...f.input, recordPick() { throw new Error("pick failed"); } }))
    .rejects.toThrow("pick failed");
  expect(f.repo.movies.torrent(client.id, metadata.infoHash)).toBeNull();
  await registerLibraryDownload(f.repo, f.input);
  expect(f.repo.movies.torrent(client.id, metadata.infoHash)).not.toBeNull();
  expect(f.stats.snatches).toBe(1);
});

test("a blocked add can reconcile a lost reply but cannot register, move or start a torrent", async () => {
  await using f = await fixture();
  const { client:base, metadata, intent } = f.input;
  const id = "transmission:" + crypto.randomUUID();
  const client = { ...base,id,async ensureAdded(input: Parameters<typeof base.ensureAdded>[0]) {
    return { ...await base.ensureAdded(input),clientId:id };
  }};
  const scope = { jobId:1,runId:crypto.randomUUID(),stepName:"add",signal:new AbortController().signal };
  const add = (options: Partial<typeof f.input>) => withExecutionEffects(scope,() =>
    registerLibraryDownload(f.repo,{...f.input,client,...options}));
  const idle = () => idleTorrentUseRevision(f.repo,{clientId:id,infoHash:metadata.infoHash});
  const blocked = () => true;
  const pinned = intent.location;
  const noAdd = { ...client, async ensureAdded(): Promise<never> { throw new Error("Unexpected add"); } };
  expect(await add({client:noAdd,blocked})).toEqual({blocked:true});
  await expect(add({recordPick() { throw new Error("Interrupted"); }}))
    .rejects.toThrow("Interrupted");
  expect(idle()).toBeNull();
  const moved = { ...noAdd, async inspect(ref: Parameters<typeof client.inspect>[0]) {
    return { ...await client.inspect(ref),location:{...pinned,relativePath:"elsewhere"} };
  }};
  await expect(add({blocked,pinned,client:moved}))
    .rejects.toThrow("changed identity or layout");
  const offline = { ...noAdd, async inspect(): Promise<never> { throw new Error("Offline"); } };
  await expect(add({ blocked, pinned, client: offline })).rejects.toThrow("Offline");
  const unknown = { ...noAdd, async inspect() { return JSON.parse("null"); } };
  await expect(add({ blocked, pinned, client: unknown })).rejects.toThrow("changed identity or layout");
  expect(idle()).toBeNull();
  expect(f.repo.movies.torrent(client.id,metadata.infoHash)).toBeNull();
  expect(await add({blocked,pinned,client:noAdd})).toEqual({blocked:true, reconciliation:"bound"});
  expect(idle()).not.toBeNull();
  expect(f.repo.movies.torrent(client.id,metadata.infoHash)).not.toBeNull();
  expect(f.stats.snatches).toBe(1);
});

test("a pinned blocked add can settle as absent only after a definitive not-found", async () => {
  await using f = await fixture();
  const { intent, metadata } = f.input;
  const client = { ...f.input.client,
    async ensureAdded(): Promise<never> { throw new Error("Lost reply"); },
    async inspect(): Promise<never> { throw new TorrentNotFoundError(); },
  };
  await expect(registerLibraryDownload(f.repo, { ...f.input, client })).rejects.toThrow("Lost reply");
  const result = await registerLibraryDownload(f.repo, {
    ...f.input, client, pinned: intent.location, blocked: () => true,
    recordPick() { throw new Error("Unexpected pick"); },
  });
  expect(result).toEqual({ blocked: true, reconciliation: "absent" });
  expect(f.repo.movies.torrent(client.id, metadata.infoHash)).toBeNull();
});

test("a client identity mismatch cannot bind or record a pick", async () => {
  await using f = await fixture();
  let picked = false;
  const client = { ...f.input.client, ensureAdded: async () => ({ clientId: f.input.client.id, nativeId: "a".repeat(40) }) };
  await expect(registerLibraryDownload(f.repo, { ...f.input, client, recordPick() { picked = true; } }))
    .rejects.toThrow("another torrent identity");
  expect(picked).toBe(false);
  expect(f.repo.movies.torrent(client.id, "a".repeat(40))).toBeNull();
});

test("an upgrade requiring local reuse never falls back to a full download", async () => {
  await using f = await fixture();
  const result = await registerLibraryDownload(f.repo, {
    ...f.input, intent: { ...f.input.intent, canonicalDownload: true },
    requireReuse: { eligible: () => true, mayRejoin: () => false, assertActive() {}, plan: async () => null },
  });
  expect(result).toEqual({ skipped: true });
  expect(f.stats.snatches).toBe(0);
});

test("seed-only mode reaches the client and changed metainfo is rejected before add", async () => {
  await using f = await fixture();
  const { client, metadata, metainfo, intent } = f.input;
  const modes: (boolean | undefined)[] = [];
  const recorder = { id: client.id, ensureAdded: async (input: Parameters<typeof client.ensureAdded>[0]) => {
    modes.push(input.seedOnly);
    return client.ensureAdded(input);
  } };
  const input = { mode: "seed-only" as const, infoHash: metadata.infoHash, location: intent.location, metainfo };
  await expect(registerTransfer(recorder, { ...input, infoHash: "b".repeat(40) })).rejects.toThrow("changed identity");
  await registerTransfer(recorder, input);
  expect(modes).toEqual([true]);
});

test("only the transfer manager may issue a torrent add in application code", async () => {
  const src = path.resolve(import.meta.dir, "../../src");
  const callers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (/\.ensureAdded\s*\(/.test(await Bun.file(path.join(src, file)).text())) callers.push(file);
  }
  expect(callers).toEqual(["media/transfer-manager.ts"]);
});

test("application workflows cannot bypass transfer controls", async () => {
  const src = path.resolve(import.meta.dir, "../../src");
  // Offline migration and repair require exclusive maintenance access. Retirement
  // has a separate daemon contract requiring its own durable deletion proof.
  const specialized = new Map([
    ["media/book-torrent-migration.ts", ["quiesce", "recheck", "resume"]],
    ["media/torrent-resume-repair.ts", ["quiesce", "recheck", "resume"]],
    ["media/torrent-retirement.ts", ["removeRecord"]],
    ["media/canonical-download.ts", ["sealDownload"]],
  ]);
  const bypasses: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (["media/transfer-controls.ts", "media/transmission-client.ts", "media/rtorrent-client.ts"].includes(file)) continue;
    const source = await Bun.file(path.join(src, file)).text();
    for (const [, method] of source.matchAll(/\.(resume|resumeWhenStable|resumeSeedOnly|quiesce|recheck|removeRecord|forgetSeedOnlyIntent|sealDownload)(?:!|\?\.)?\s*\(/g))
      if (!specialized.get(file)?.includes(method!)) bypasses.push(file + ":" + method);
  }
  expect(bypasses).toEqual([]);
});

test("a late join, resumed progress or loss of ownership revokes a stale pause", async () => {
  await using f = await fixture();
  const result = await registerLibraryDownload(f.repo, f.input);
  if (!("ref" in result)) throw new Error("Missing fixture transfer");
  const { ref, location } = result;
  const downloadId = f.repo.movies.torrent(ref.clientId, ref.nativeId)!.id;
  const observed: TorrentSnapshot = { ref, location, state: "downloading", complete: false, bytesDone: 10,
    sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
  let fresh = observed, joined = false, joinDuringRead = false, pauses = 0, rechecks = 0;
  const client = { id: ref.clientId, async inspect() { joined ||= joinDuringRead; return fresh; },
    async quiesce() { pauses++; }, async recheck() { rechecks++; } };
  const claim = { ref, location, downloadId, owner: f.input.layout.owner, acquisitionId: f.input.acquisitionId,
    assertActive() {}, records: { torrent: f.repo.movies.torrent.bind(f.repo.movies),
      hasOtherUnfinishedDownload: () => joined } };
  const pause = () => pauseIfUnneeded(client, { ...claim, observed });
  joinDuringRead = true;
  await pause();
  await expect(recheckDownload(client, claim)).rejects.toThrow("exclusively owned");
  expect(rechecks).toBe(0);
  joined = joinDuringRead = false;
  for (const change of [{ complete: true }, { state: "checking" as const }, { seedOnly: true },
    { bytesDone: 11 }, { downloadBytesPerSecond: 2 }]) {
    fresh = { ...observed, ...change };
    await pause();
  }
  fresh = { ...observed, location: { ...location, relativePath: "elsewhere" } };
  await expect(pause()).rejects.toThrow("changed identity or layout");
  fresh = observed;
  await pauseIfUnneeded(client, { ...claim, owner: "Other", observed });
  expect(pauses).toBe(0);
  await pause();
  expect(pauses).toBe(1);
});

test("withdrawal cannot stop a movie requested again during inspection", async () => {
  await using f = await fixture();
  const registered = await registerLibraryDownload(f.repo, f.input);
  if (!("ref" in registered)) throw new Error("Missing fixture transfer");
  const { ref, location } = registered;
  const records = f.repo.movies;
  const downloadId = records.torrent(ref.clientId, ref.nativeId)!.id;
  const claim = { ref, location, downloadId, owner: f.input.layout.owner, records, assertActive() {} };
  const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: "2", username: "second", isAdmin: false });
  let pauses = 0, inspections = 0;
  const client = {
    id: ref.clientId,
    async inspect() {
      inspections++;
      records.request(user.id, fixtureMovie, f.repo.getSettings().movies.qualityPolicy);
      return { ref, location, state: "downloading" as const, complete: false, bytesDone: 10,
        sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
    },
    async quiesce() { pauses++; },
  };
  await pauseIfUnneeded(client, claim);
  expect(inspections).toBe(0);
  records.withdrawRequest(f.request.requestId);
  await pauseIfUnneeded(client, claim);
  expect(inspections).toBe(1);
  expect(pauses).toBe(0);
});

test("a replayed resume reads current state and cannot start a seed-only or damaged download", async () => {
  const ref = { clientId: "fixture", nativeId: "a".repeat(40) };
  const location = { rootId: "books", relativePath: ref.nativeId };
  const binding = { ref, location, assertActive() {} };
  const inactive: TorrentSnapshot = { ref, location, state: "inactive", complete: false, bytesDone: 0,
    sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
  let current = inactive;
  const calls: string[] = [];
  const client = { id: ref.clientId, async inspect() { return current; },
    async resume() { calls.push("start"); }, async resumeWhenStable() { calls.push("defer"); } };
  for (const change of [{ complete: true }, { seedOnly: true }, { integrityError: "piece-mismatch" as const },
    { errorKind: "storage" as const }, { state: "downloading" as const }]) {
    current = { ...inactive, ...change };
    await resumeDownload(client, binding);
  }
  expect(calls).toEqual([]);
  current = { ...inactive, state: "checking" };
  await resumeDownload(client, binding);
  current = inactive;
  await resumeDownload(client, binding);
  expect(calls).toEqual(["defer", "start"]);
});
