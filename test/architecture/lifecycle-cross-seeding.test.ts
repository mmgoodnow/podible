import { expect, spyOn, test } from "bun:test";
import { lstat, readFile, realpath } from "node:fs/promises";
import { join } from "node:path";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import * as openLibrary from "../../src/library/openlibrary";
import { calls, presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { book, scenario } from "./lifecycle-library";

type App = Awaited<ReturnType<typeof scenario>>;
const title = "A Fixture Film 2024 1080p WEB";
const film = (provider: string, file: string, visible = true): Offering => ({
  media: "movie", provider, title, path: title + " " + file + ".mkv", file: "video.mkv", visible,
});
const movie = { tmdbId: fixtureMovie.tmdbId };
const active = (app: App) => app.sql(`
  SELECT p.item_id,p.version_id,p.publisher_id,f.file_id,c.path FROM lifecycle_publications p
  JOIN lifecycle_version_files f USING(version_id,item_id) JOIN lifecycle_files c ON c.id=f.file_id
  WHERE p.status='active' ORDER BY p.item_id,f.file_id`);
const acquisitions = (app: App) => app.sql("SELECT id,reason FROM lifecycle_acquisitions ORDER BY id");
const registrations = (app: App) => app.sql(`
  SELECT t.native_id,s.file_id FROM lifecycle_seed_files s JOIN lifecycle_transfers t ON t.id=s.transfer_id
  WHERE s.acquisition_id IS NULL AND s.operation_id IS NOT NULL ORDER BY t.native_id,s.file_id`);
const effects = (app: App) => app.sql(`
  SELECT d.value->>'$.action.kind' FROM lifecycle_engine_events e, json_each(e.decision,'$.effects') d
  WHERE e.acquisition_id IS NULL ORDER BY e.id`).flat();
const subjects = (root: string, kind: string) => calls(root).filter(c => c.kind === kind).map(c => c.subject);

function assertUnchanged(app: App, root: string, baseline: {
  playback: ReturnType<typeof active>; acquisitions: ReturnType<typeof acquisitions>; notices: number; plex: number; searches: number;
}) {
  expect(active(app)).toEqual(baseline.playback);
  expect(acquisitions(app)).toEqual(baseline.acquisitions);
  expect(app.notices()).toBe(baseline.notices);
  expect(app.count("plex")).toBe(baseline.plex);
  expect(app.count("search")).toBe(baseline.searches);
  expect(app.count("model")).toBe(0);
  expect(app.count("client-recheck")).toBe(0);
  expect(app.count("prefill")).toBe(0);
  expect(app.sql("SELECT id FROM operations WHERE kind IN ('torrent_reuse', 'torrent_reuse_feed')")).toEqual([]);
  const actions = effects(app);
  expect(actions).not.toContain("publish");
  expect(actions.filter(a => a === "reuse-add")).toHaveLength(subjects(root, "linked-add").length);
}

function snapshot(app: App) {
  return { playback: active(app), acquisitions: acquisitions(app), notices: app.notices(),
    plex: app.count("plex"), searches: app.count("search") };
}

async function links(root: string, hash: string) {
  const client = JSON.parse(await readFile(join(root, hash + ".json"), "utf8"));
  expect(client).toMatchObject({ seedOnly: true, optimistic: true, started: true });
  const files: string[] = client.layout;
  return Promise.all(files.map(async file => {
    expect((await lstat(file)).isSymbolicLink()).toBe(true);
    return realpath(file);
  }));
}

test("the shared driver fences both acquisition and reuse after commit and before dispatch", async () => {
  await using f = await fixture();
  const app=await scenario(f,"shared-effect-boundary");
  await app.present([film("North","first"),film("South","renamed")]);
  await app.rpc("movies.request",movie);
  await app.run("crash-shared-acquisition");
  expect(subjects(f.root,"stopped-effect")).toEqual(["get-file-list"]);
  expect(app.count("file-list")).toBe(0);
  expect(app.count("add-request")).toBe(0);
  expect(active(app)).toEqual([]);
  expect(registrations(app)).toEqual([]);

  await app.run("crash-shared-reuse");
  expect(subjects(f.root,"stopped-effect")).toEqual(["get-file-list","reuse-add"]);
  const before=snapshot(app);
  expect(before.playback).toHaveLength(1);
  expect(app.count("add-request")).toBe(1);
  expect(app.count("linked-add")).toBe(0);
  expect(registrations(app)).toEqual([]);
  expect(effects(app)).toContain("reuse-add");

  await app.run();
  expect(app.count("add-request")).toBe(2);
  expect(app.count("linked-add")).toBe(1);
  expect(registrations(app)).toHaveLength(1);
  assertUnchanged(app,f.root,before);
  await app.save({stops:subjects(f.root,"stopped-effect")});
},45_000);

test("A crash while recording either add preserves the grant and reconciles exactly once", async () => {
  await using f = await fixture();
  const app = await scenario(f, "interrupted-registration");
  await app.present([film("North","first"),film("South","renamed")]);
  await app.rpc("movies.request",movie);
  const latest = () => app.sql(`SELECT event->>'$.kind', decision->>'$.effects[0].action.kind'
    FROM lifecycle_engine_events ORDER BY id DESC LIMIT 1`);
  const pending = () => app.sql("SELECT id FROM lifecycle_engine_events WHERE decision IS NULL");

  // The worker has inserted the client's response on its own connection,
  // but the transaction stops before it records transfer ownership. A second
  // connection must still see the grant protected by the withdrawal fence.
  await app.run("crash-record-add");
  expect(subjects(f.root,"stopped-receipt")).toEqual(["add"]);
  expect(app.count("accepted")).toBe(1);
  expect(latest()).toEqual([["receipt","add"]]);
  expect(pending()).toEqual([]);
  expect(active(app)).toEqual([]);
  expect(app.sql("SELECT transfer_id FROM lifecycle_acquisition_transfers")).toEqual([]);

  await app.run("crash-record-seed");
  const before=snapshot(app);
  expect(subjects(f.root,"stopped-receipt")).toEqual(["add","reuse-add"]);
  expect(latest()).toEqual([["receipt","reuse-add"]]);
  expect(pending()).toEqual([]);
  expect(before.playback).toHaveLength(1);
  expect(app.count("accepted")).toBe(2);
  expect(app.count("seed-start")).toBe(1);

  await app.run();
  expect(app.turns().filter(row=>row[2]==="reconcile")).toHaveLength(1);
  expect(effects(app).filter(kind=>kind==="reuse-reconcile")).toHaveLength(1);
  expect(app.count("add-request")).toBe(2);
  expect(app.count("seed-start")).toBe(1);
  expect(registrations(app)).toHaveLength(1);
  assertUnchanged(app,f.root,before);
  await app.save({stops:subjects(f.root,"stopped-receipt")});
}, 45_000);

test("A saved movie alternative survives a lost registration reply without another search, add or publication", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  await using f = await fixture();
  const { root } = f;
  const app = await scenario(f, "saved-movie-reuse");
  const candidates = [film("North", "first"), film("South", "renamed")];
  const conflict = { ...film("Other", "unrelated"), title: "A Fixture Film 2024 Director's Cut 1080p WEB",
    path: "A Fixture Film 2024 Director's Cut 1080p WEB.mkv" };
  const hashes = candidates.map(c => sourceRow(root,c).infoHash!);
  expect(new Set(hashes).size).toBe(2);
  await app.present(candidates);
  await app.rpc("movies.request", movie);
  await app.run("crash-linked-add");
  const before = snapshot(app);
  expect(before.playback).toHaveLength(1);
  expect(before.acquisitions).toHaveLength(1);
  expect(before.searches).toBe(1);
  expect(before.plex).toBe(1);
  expect(app.count("seed-start")).toBe(0);
  const [original, seed] = subjects(root, "accepted");
  expect([original,seed].sort()).toEqual([...hashes].sort());
  expect(subjects(root,"linked-add")).toEqual([seed]);
  expect(effects(app)).toContain("reuse-add");
  await app.run();
  expect(effects(app)).toContain("reuse-reconcile");
  expect(await links(root, seed!)).toEqual([await realpath(join(f.settings.movies.managedRoot,"objects",String(before.playback[0]![4])))]);
  expect(registrations(app)).toEqual([[seed, before.playback[0]![3]]]);
  const offer = candidates[hashes.indexOf(seed!)]!;
  await app.present([...candidates, conflict]);
  await presentFeed(root, "movie", [offer, conflict], "AnotherProvider");
  await app.rpc("indexerFeeds.sync", {});
  await app.run();
  await app.run();
  expect(subjects(root,"seed-start")).toEqual([seed]);
  expect(subjects(root,"add-request")).toEqual([original, seed]);
  expect(app.count("file-list")).toBe(2);
  expect(registrations(app)).toEqual([[seed, before.playback[0]![3]]]);
  assertUnchanged(app, root, before);
  expect(offline).not.toHaveBeenCalled();
  await app.save({original,seed});
}, 45_000);

test("RSS reuses a published episode on a second tracker and ignores duplicate delivery", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  await using f = await fixture();
  const app = await scenario(f, "rss-episode-reuse");
  const title = "A Work S02E01 1080p WEB";
  const first: Offering = { title, media: "tv", file: "video.mkv", path: title + ".mkv", provider: "North" };
  const second = { ...first, path: title + " Reissue.mkv", visible: false };
  const hash = sourceRow(f.root,second).infoHash!;
  await app.present([first, second]);
  await app.rpc("tv.request", { tmdbId:70, seasonNumbers:[2] });
  await app.run();
  const before = snapshot(app);
  expect(before.playback).toHaveLength(1);
  expect(app.count("accepted")).toBe(1);
  for (const provider of ["South","South","Mirror"]) {
    await presentFeed(f.root, "tv", [second], provider);
    await app.rpc("indexerFeeds.sync", {});
    if (!subjects(f.root,"stopped-effect").length) {
      await app.run("crash-shared-rss");
      expect(subjects(f.root,"stopped-effect")).toEqual(["read-listings"]);
      expect(app.count("file-list")).toBe(1);
      expect(app.count("add-request")).toBe(1);
      expect(registrations(app)).toEqual([]);
      expect(app.sql("SELECT id FROM operations WHERE kind='reuse'")).toEqual([]);
      assertUnchanged(app,f.root,before);
    }
    await app.run();
    expect(subjects(f.root,"linked-add")).toEqual([hash]);
    expect(subjects(f.root,"seed-start")).toEqual([hash]);
    expect(app.count("file-list")).toBe(2);
    expect(registrations(app)).toEqual([[hash, before.playback[0]![3]]]);
    assertUnchanged(app, f.root, before);
  }
  expect(await links(f.root, hash)).toEqual([await realpath(join(f.settings.tv.managedRoot,"objects",String(before.playback[0]![4])))]);
  expect(offline).not.toHaveBeenCalled();
  await app.save({hash});
}, 45_000);

test("Audiobook and ebook alternatives seed their respective active files without a second acquisition", async () => {
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...book, identifiers:{openlibrary:book.openLibraryKey}, series:[],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  await using f = await fixture();
  const app = await scenario(f, "saved-book-reuse");
  const offers = (["audio", "ebook"] as const).flatMap(media => ["North","South"].map(provider => {
    const format = media === "audio" ? "m4b" : "epub", title = "Low Tide Reed " + format;
    return { media, title, provider, path: "Low Tide Reed " + provider + "." + format,
      file: media === "audio" ? "audio.m4b" : "book.epub" };
  }));
  await app.present(offers);
  await app.rpc("library.create", {openLibraryKey: book.openLibraryKey});
  await app.run();
  const before = snapshot(app);
  expect(before.acquisitions).toHaveLength(2);
  expect(before.playback).toHaveLength(2);
  expect(app.count("search")).toBe(2);
  expect(app.count("linked-add")).toBe(2);
  expect(subjects(f.root,"accepted").sort()).toEqual(offers.map(o=>sourceRow(f.root,o).infoHash!).sort());
  const rows = registrations(app);
  expect(rows.map(row=>row[1]).sort()).toEqual(before.playback.map(row=>row[3]).sort());
  for (const [seed, id] of rows) {
    const path = before.playback.find(row => row[3] === id)![4];
    expect(await links(f.root, String(seed))).toEqual([await realpath(String(path))]);
  }
  await app.run();
  expect(app.count("file-list")).toBe(4);
  expect(app.count("seed-start")).toBe(2);
  assertUnchanged(app, f.root, before);
  expect(offline).not.toHaveBeenCalled();
  await app.save({seeds:rows});
}, 45_000);
