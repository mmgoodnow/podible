import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { runMigrations } from "../../src/db";
import { inspectMetainfo } from "../../src/media/metainfo";
import { registerLibraryDownload, registerTransfer } from "../../src/media/transfer-manager";
import { BooksRepo } from "../../src/repo";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";

async function fixture() {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "transfer-manager-")));
  const db = new Database(":memory:");
  runMigrations(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const user = repo.upsertUser({ provider: "local", providerUserId: "1", username: "fixture", isAdmin: true });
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
    assertActive() {}, async checkStorage() {}, recordPick() {},
  };
  return { repo, input, stats, async [Symbol.asyncDispose]() {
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
