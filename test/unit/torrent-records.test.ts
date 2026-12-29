import { storedTvAttempt } from "../fixtures/jobs";
import { forMovieAdmission } from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { Database } from "bun:sqlite";
import { execFileSync } from "node:child_process";
import { archivedWorker, bridge, historicalFixture } from "../fixtures/application";
import { openDatabase } from "../../src/db";
import { InventoryStore } from "@podible/lifecycle/store";
import { journalDigest } from "@podible/lifecycle/registration";
import { storesForJobs, testStores, type TestStores } from "../fixtures/stores";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import type { TorrentSnapshot } from "../../src/media/torrent-client";
import { defaultVideoQualityPolicy } from "@podible/video/quality";

const clientId = "transmission:11111111-1111-4111-8111-111111111111";
const hash = "a".repeat(40);
const rootToken = "22222222-2222-4222-8222-222222222222";

function fixture() {
  const db = openDatabase(":memory:");
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const book = repo.catalog.createBook({ title: "Consolidation", author: "Fixture" });
  const release = repo.bookReleases.create({ bookId: book.id, provider: "fixture", title: "Consolidation", mediaType: "audio",
    infoHash: hash, url: "https://fixture.invalid", status: "downloading" });
  const reserve = { infoHash: hash, bookId: book.id, clientId, rootPath: "/library/.podible/downloads", rootToken,
    layout: [{path:"book.mp3", size:4}] };
  return { db, repo, book, release, reserve, records: new TorrentRecordsRepo(db) };
}

test("historical layouts restore both download modes and roll back on a changed root", () => {
  const file = historicalFixture();
  const managed = "b".repeat(40);
  const files = [{path:"book.mp3",size:42}];
  const key = "canonical-book-download:"+clientId+":"+managed;
  const members = "download-members:"+hash;
  execFileSync(process.execPath,["-e",`
    import { openDatabase } from "./src/db";
    import { BooksRepo } from "./src/repo";
    using db = openDatabase(process.env.FIXTURE);
    const repo = new BooksRepo(db);
    repo.ensureSettings();
    const book = repo.catalog.createBook({title:"Consolidation",author:"Fixture"});
    for (const infoHash of ["${hash}","${managed}"])
      repo.bookTorrents.reserve({infoHash,bookId:book.id,clientId:"${clientId}",rootPath:"/library/.podible/downloads",rootToken:"${rootToken}"});
  `],{cwd:archivedWorker(38),env:{...process.env,FIXTURE:file}});
  {
    using old = new Database(file);
    for (const [id,value] of [[members,files],[key,{rootToken:randomUUID()}]] as const)
      old.run("INSERT INTO app_state VALUES(?,?,?)",[id,JSON.stringify(value),new Date().toISOString()]);
  }
  expect(()=>bridge(file)).toThrow("Cannot associate");
  const count = "SELECT count(*) FROM app_state WHERE key IN (?,?)";
  {
    using old = new Database(file);
    expect(old.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[38]]);
    expect(old.query(count).values(key,members)).toEqual([[2]]);
    old.run("UPDATE app_state SET value_json=? WHERE key=?",[JSON.stringify({rootToken}),key]);
  }
  bridge(file);
  // Inspect only the two converted layouts. A revision 56 backup still
  // requires preparation before it can be opened as a live installation.
  expect(() => openDatabase(file)).toThrow("Unsupported lifecycle installation");
  using db = new Database(file,{readonly:true});
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[56]]);
  expect(InventoryStore.layout(db,clientId,hash)).toEqual(files);
  expect(InventoryStore.layout(db,clientId,managed)).toBe("canonical");
  expect(db.query(count).values(key,members)).toEqual([[0]]);
});

function screenAcquisitions(repo: TestStores) {
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "torrent-fixture", username: "fixture", isAdmin: false });
  const movie = repo.movies.request(user.id, { tmdbId: 1, title: "Movie", originalTitle: "Movie", year: 2026,
    overview: "", originalLanguage: "en", posterUrl: null, imdbId: null }, defaultVideoQualityPolicy);
  const tv = repo.tv.request(user.id, { key: "tvdb:1", tvdbId: 1, tmdbId: null, title: "TV", aliases: [], year: 2026,
    anime: false, source: "fixture", relations: [], episodes: [{ key: "tvdb:10", title: "Episode", airDate: null,
      runtimeMinutes: null, numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: null, source: "fixture" }] }] }, {}, ["tvdb:10"]);
  return { movie: queueMovieAcquisition(forMovieAdmission(repo), movie.targetId, "initial").acquisition,
    tv: storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial" }).primary!).acquisition };
}

test("book facade writes only the common identity and association, preserving pinned roots on replay", () => {
  const f = fixture();
  try {
    const binding = f.repo.bookTorrents.reserve(f.reserve);
    f.repo.bookTorrents.attach(hash,f.release.id);
    const record = f.records.get(clientId,hash)!;
    expect(record).toMatchObject({ backend: "transmission", root_path: f.reserve.rootPath, root_token: rootToken,
      ownership_tag: "Podible Books", location_json: JSON.stringify({ rootId: "books", relativePath: hash }) });
    expect(f.repo.bookTorrents.reserve(f.reserve)).toEqual({ ...binding, releaseIds: [f.release.id] });
    expect(() => f.repo.bookTorrents.reserve({ ...f.reserve, layout: "canonical" })).toThrow("Transfer layout changed");
    expect(() => f.repo.bookTorrents.reserve({ ...f.reserve, layout: [{path:"book.mp3", size:5}] })).toThrow("Transfer layout changed");
    expect(f.repo.bookTorrents.members(binding)).toEqual(f.reserve.layout);
    expect(() => f.repo.bookTorrents.reserve({ ...f.reserve, rootPath: "/replacement" })).toThrow("root_path");
    expect(() => f.repo.bookTorrents.reserve({ ...f.reserve, rootToken: randomUUID() })).toThrow("root_token");
    expect(f.db.query("SELECT COUNT(*) AS n FROM lifecycle_transfers WHERE registration_id IS NOT NULL").get()).toEqual({ n: 1 });
    expect(f.db.query("SELECT work_id FROM lifecycle_transfer_custody").values()).toEqual([["book:" + f.book.id]]);
    f.repo.catalog.deleteBook(f.book.id);
    expect(f.repo.bookTorrents.get(hash)).toEqual({ ...binding, releaseIds: [] });
    const next = f.repo.catalog.createBook({ title: "Reclaimed", author: "Fixture" });
    expect(f.repo.bookTorrents.reclaimOrphan(f.repo.bookTorrents.get(hash)!,next.id).book_id).toBe(next.id);
    expect(f.records.get(clientId,hash)).toEqual(record);
  } finally { f.db.close(); }
});

test("book reservations cannot omit a layout or refill a missing one on retry", () => {
  const f = fixture();
  try {
    const {layout, ...missing} = f.reserve;
    // @ts-expect-error Also reject untyped callers before committing ownership.
    expect(() => f.repo.bookTorrents.reserve(missing)).toThrow("Invalid book torrent intent");
    expect(f.repo.bookTorrents.get(hash)).toBeNull();
    const binding = f.repo.bookTorrents.reserve(f.reserve);
    expect(f.db.run("UPDATE lifecycle_transfers SET layout_json=NULL WHERE id=?", [binding.transferId]).changes).toBe(1);
    expect(() => f.repo.bookTorrents.reserve(f.reserve)).toThrow("Missing approved file list");
    expect(() => f.repo.bookTorrents.members(binding)).toThrow("Missing approved file list");
  } finally { f.db.close(); }
});

test("all domain writers share ownership checks and keep conflicting acquisition associations absent", () => {
  const f = fixture();
  try {
    const acq = screenAcquisitions(f.repo);
    f.repo.bookTorrents.reserve(f.reserve);
    expect(() => f.repo.movies.bindDownload(acq.movie.id,{ clientId, nativeId: hash },{ rootId: "movies", relativePath: hash },"offer")).toThrow("another layout");
    expect(() => f.repo.tv.bindDownload(acq.tv.id,{ clientId, nativeId: hash },{ rootId: "books", relativePath: hash },"offer")).toThrow("ownership_tag");
    expect(f.repo.movies.downloads(acq.movie.target_id)).toEqual([]);
    expect(f.repo.tv.downloads(acq.tv.target_id)).toEqual([]);
    const ref = { clientId, nativeId: "b".repeat(40) }, location = { rootId: "movies", relativePath: "pack" };
    const id = f.repo.movies.bindDownload(acq.movie.id,ref,location,"first");
    expect(f.repo.movies.bindDownload(acq.movie.id,ref,location,"retry")).toBe(id);
    expect(f.records.get(clientId,ref.nativeId)?.offer_key).toBe("first");
    expect(() => f.repo.tv.bindDownload(acq.tv.id,ref,location,"offer")).toThrow("ownership_tag");
    expect(() => f.repo.movies.bindDownload(999,ref,location,"offer")).toThrow("Unknown movie acquisition");
    expect(() => f.repo.tv.bindDownload(999,ref,location,"offer")).toThrow("Unknown TV acquisition");
    expect(f.db.query("SELECT COUNT(*) AS n FROM lifecycle_transfers WHERE registration_id IS NOT NULL").get()).toEqual({ n: 2 });
  } finally { f.db.close(); }
});

test("common health cannot be overwritten by a foreign identity or location", () => {
  const f = fixture();
  try {
    const ref = { clientId, nativeId: hash }, location = { rootId: "books", relativePath: hash };
    f.repo.bookTorrents.reserve(f.reserve);
    const id = f.records.get(clientId,hash)!.id;
    const snapshot: TorrentSnapshot = { ref, location, state: "seeding", complete: true, bytesDone: 4, sizeBytes: 4,
      downloadBytesPerSecond: 0, message: null, observedAt: "2026-01-01T00:00:00.000Z" };
    f.records.observe(id,snapshot);
    expect(JSON.parse(f.repo.movies.torrent(clientId,hash)!.observation_json!)).toEqual(snapshot);
    expect(f.repo.tv.torrent(clientId,hash)?.observation_json).toBe(JSON.stringify(snapshot));
    expect(() => f.records.observe(id,{ ...snapshot, ref: { ...ref, nativeId: "b".repeat(40) } })).toThrow("another identity");
    expect(() => f.records.observe(id,{ ...snapshot, location: { ...location, relativePath: "replacement" } })).toThrow("another layout");
    expect(f.records.get(clientId,hash)?.observation_json).toBe(JSON.stringify(snapshot));
  } finally { f.db.close(); }
});

test("retired tombstones and execution fencing protect every shared/domain binding writer", () => {
  const f = fixture();
  try {
    const acq = screenAcquisitions(f.repo), ref = { clientId, infoHash: hash };
    f.repo.jobs.transaction(() => f.repo.registrations.admit(ref,randomUUID()));
    const key = journalDigest([clientId,hash]);
    const admission = f.db.query<{ value_json: string }, [string]>("SELECT value_json FROM lifecycle_admissions WHERE key=?");
    const before = { ...JSON.parse(admission.get(key)!.value_json), users: [], retired: true };
    expect(f.db.run("UPDATE lifecycle_admissions SET value_json=? WHERE key=?", [JSON.stringify(before),key]).changes).toBe(1);
    expect(() => f.repo.bookTorrents.reserve(f.reserve)).toThrow(/retir/i);
    expect(() => f.repo.movies.bindDownload(acq.movie.id,{ clientId, nativeId: hash },{ rootId: "movies", relativePath: hash },"offer")).toThrow(/retir/i);
    expect(() => f.repo.tv.bindDownload(acq.tv.id,{ clientId, nativeId: hash },{ rootId: "tv", relativePath: hash },"offer")).toThrow(/retir/i);
    expect(JSON.parse(admission.get(key)!.value_json)).toEqual(before);
    const fenced = storesForJobs(f.repo.db, f.repo.jobs.guarded(() => { throw new Error("stale execution"); }));
    expect(() => fenced.bookTorrents.reserve({ ...f.reserve, infoHash: "b".repeat(40) })).toThrow("stale execution");
    expect(() => fenced.movies.bindDownload(acq.movie.id,{ clientId, nativeId: "b".repeat(40) },{ rootId: "movies", relativePath: hash },"offer")).toThrow("stale execution");
    expect(f.db.query("SELECT COUNT(*) AS n FROM lifecycle_transfers WHERE registration_id IS NOT NULL").get()).toEqual({ n: 0 });
    expect(f.db.query("SELECT COUNT(*) AS n FROM lifecycle_transfer_custody").get()).toEqual({ n: 0 });
  } finally { f.db.close(); }
});

test("common identity is client-scoped; ambiguous hash-only book associations fail closed", () => {
  const f = fixture();
  try {
    f.repo.bookTorrents.reserve(f.reserve);
    const other = f.records.reserve({ clientId: "transmission:33333333-3333-4333-8333-333333333333", nativeId: hash },
      { rootId: "books", relativePath: hash },"",{ backend: "transmission", root_path: f.reserve.rootPath,
        root_token: rootToken, ownership_tag: "Podible Books" });
    f.db.query("INSERT INTO lifecycle_transfer_custody(transfer_id,work_id,created_at) VALUES('torrent:'||?,'book:'||?,?)")
      .run(other.id,f.book.id,new Date().toISOString());
    expect(() => f.repo.bookTorrents.get(hash)).toThrow("ambiguous client");
    expect(f.db.query("SELECT COUNT(*) AS n FROM lifecycle_transfers WHERE registration_id IS NOT NULL").get()).toEqual({ n: 2 });
  } finally { f.db.close(); }
});
