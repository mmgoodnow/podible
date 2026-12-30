import { registerVideo, requestFixtureSeasons } from "../fixtures/video-state";
import { storedTvAttempt } from "../fixtures/jobs";
import {
  forMovieAdmission, forSettingsRead, forStewardshipBindingPage, forTorrentStewardship,
} from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { expect, spyOn, test } from "bun:test";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { TorrentStewardship, stewardshipBinding, stewardshipBindingPage } from "../../src/media/torrent-stewardship";
import { readStewardshipTitles, type StewardshipTitleInput } from "../../src/media/stewardship-titles";
import { readStewardshipInventory } from "../../src/media/stewardship-inventory";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

const clientId = "transmission:11111111-1111-4111-8111-111111111111";
function fixture() {
  const db = openDatabase(":memory:"); const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.libraryRoot = "/fixture/books"; settings.movies.managedRoot = "/fixture/movies"; settings.tv.managedRoot = "/fixture/tv"; repo.settings.updateSettings(settings);
  const calls: StewardshipTitleInput[] = [];
  Object.assign(repo, { readStewardshipTitles(input: StewardshipTitleInput) { calls.push(input); return readStewardshipTitles(db, input); },
    readStewardshipInventory(input: Parameters<typeof readStewardshipInventory>[1]) { return readStewardshipInventory(db, input); } });
  const service = new TorrentStewardship(forTorrentStewardship(repo), { connection: { clientId, async get() { throw new Error("Status must never collect"); } } });
  return { db, repo, settings, service, calls };
}

test("combined raw pagination crosses producers once without duplicate or skipped binding keys past 25/50", () => {
  const f = fixture(); const book = f.repo.catalog.createBook({ title: "Actual book title", author: "Author" });
  try {
    for (let n = 1; n <= 27; n++) f.repo.bookTorrents.reserve({ infoHash: n.toString(16).padStart(40, "0"), bookId: book.id,
      clientId, rootPath: "/fixture/books/.podible/downloads", rootToken: "11111111-1111-4111-8111-111111111111",
      layout: [{ path: "book.m4b", size: 123 }] });
    const records = new TorrentRecordsRepo(f.db);
    for (let n = 100; n < 131; n++) records.reserve({ clientId, nativeId: n.toString(16).padStart(40, "0") },
      { rootId: "movies", relativePath: String(n) }, "fixture");
    const before = f.db.query("SELECT total_changes() AS n").get();
    const pages = [0, 25, 50].map(offset => f.service.status({ source: "all", offset, limit: 25 }));
    expect(pages.map(page => [page.scannedCount, page.nextOffset, page.sourceRows])).toEqual([[25, 25, 58], [25, 50, 58], [8, null, 58]]);
    expect(pages[1]!.items.filter(item => item.media === "books")).toHaveLength(2);
    const keys = pages.flatMap(page => page.items.map(item => item.key));
    expect(new Set(keys).size).toBe(58);
    expect(keys).toEqual([...stewardshipBindingPage(forStewardshipBindingPage(f.repo), "books", 0, 50, clientId).bindings,
      ...stewardshipBindingPage(forStewardshipBindingPage(f.repo), "screen", 0, 50, clientId).bindings].map(binding => binding.key));
    expect(pages[0]!.items.every(item => item.label === "Actual book title")).toBe(true);
    const direct = stewardshipBinding(forSettingsRead(f.repo), "books", { ...f.repo.bookTorrents.get("1".padStart(40, "0"))! }, clientId)!;
    expect(stewardshipBindingPage(forStewardshipBindingPage(f.repo), "books", 0, 1, clientId).bindings[0]!.bindingDigest).toBe(direct.bindingDigest);
    expect(f.calls[0]!.books).toEqual([book.id]);
    expect(f.calls.every(input => input.books.length + input.screen.length <= 50)).toBe(true);
    expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
    expect(f.service.status({ offset: 100 }).nextOffset).toBeNull();
  } finally { f.db.close(); }
});

test("title projection uses one bounded catalog read", () => {
  const f = fixture();
  try {
    const user = f.repo.identity.upsertUser({ provider: "local", providerUserId: "titles", username: "Reader", isAdmin: true });
    const book = f.repo.catalog.createBook({ title: "A named book", author: "Author" });
    const movie = f.repo.movies.request(user.id, { ...fixtureMovie, title: "A named movie" }, f.settings.movies.qualityPolicy);
    const a = queueMovieAcquisition(forMovieAdmission(f.repo), movie.targetId, "initial").acquisition;
    const movieTorrent = registerVideo(f.repo.movies, a.id, { clientId, nativeId: "a".repeat(40) }, { rootId: "movies", relativePath: "movie" }, "fixture");
    const tv = requestFixtureSeasons(f.repo.tv, user.id, { ...fixtureTvEntry(), title: "A named series" }, f.settings.movies.qualityPolicy, [1]);
    const b = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial" }).primary!).acquisition;
    const tvTorrent = registerVideo(f.repo.tv, b.id, { clientId, nativeId: "b".repeat(40) }, { rootId: "tv", relativePath: "tv" }, "fixture");
    const queries = spyOn(f.db, "query");
    try {
      const rows = readStewardshipTitles(f.db, { books: [book.id, book.id], screen: [movieTorrent, tvTorrent] });
      expect(queries).toHaveBeenCalledTimes(1);
      expect(queries.mock.calls.filter(([sql]) => sql.includes("FROM books"))).toHaveLength(1);
      expect(rows.map(row => row.titles[0]!.title)).toEqual(["A named book", "A named movie", "A named series"]);
      expect(rows[0]!.titles[0]!.href).toBe(`/book/${book.id}`);
      expect(rows[1]!.titles[0]!.href).toBe(`/movies/${fixtureMovie.tmdbId}`);
      expect(rows[2]!.titles[0]!.href).toBe("/tv/70");
    } finally { queries.mockRestore(); }
    expect(() => readStewardshipTitles(f.db, { books: Array.from({ length: 51 }, (_, i) => i + 1), screen: [] })).toThrow();
  } finally { f.db.close(); }
});

test("adding a consumer invalidates observation identity without duplicating the torrent", () => {
  const {db,repo,settings} = fixture();
  try {
    const book = repo.catalog.createBook({title:"Bundle",author:"Writer"});
    const infoHash = "a".repeat(40);
    repo.bookTorrents.reserve({infoHash, bookId:book.id, clientId, rootPath:"/fixture/books/.podible/downloads",
      rootToken:"11111111-1111-4111-8111-111111111111", layout:[{path:"book.m4b",size:123},{path:"book.epub",size:42}]});
    const attach = (mediaType:"audio"|"ebook") => {
      const item = repo.bookReleases.create({bookId:book.id,mediaType,infoHash,title:"Bundle",provider:"fixture",url:"fixture"});
      repo.bookTorrents.attach(infoHash,item.id);
    };
    const snapshot = () => {
      const binding = stewardshipBinding(forSettingsRead(repo),"books",repo.bookTorrents.get(infoHash)!,clientId)!;
      expect(stewardshipBindingPage(forStewardshipBindingPage(repo),"books",0,25,clientId).bindings).toEqual([binding]);
      const attention = readStewardshipInventory(db, {source:"all",offset:0,limit:25,attention:{
        clientId,now:new Date().toISOString(),libraryRoot:settings.libraryRoot,movieRoot:null,tvRoot:null,
      }});
      expect(attention.total).toBe(1);
      expect(stewardshipBinding(forSettingsRead(repo),"books",attention.rows[0]!.row,clientId)).toEqual(binding);
      return binding;
    };
    attach("audio");
    const before = snapshot();
    attach("ebook");
    const after = snapshot();
    expect(after.key).toEqual(before.key);
    expect(after.bindingDigest).not.toEqual(before.bindingDigest);
  } finally { db.close(); }
});
