import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { bookInventory, videoTarget, videoAttempt } from "../fixtures/current-inventory";
import { bindTransfer } from "../../src/db/lifecycle/bindings";
import { requests } from "../../src/db/lifecycle/demand";
import { recordVideoDecision } from "../../src/db/lifecycle/video-attempts";
import { reserveRelease } from "../../src/db/lifecycle/releases";
import { BookReleases } from "../../src/library/book-releases";
import { TorrentRecordsRepo } from "../../src/media/torrent-records";
import { TvRepo } from "../../src/tv/repo";

function setup() {
  const db = bookInventory();
  const torrents = new TorrentRecordsRepo(db);
  const location = {rootId:"tv",relativePath:"path"};
  torrents.reserve({clientId:"client",nativeId:book.infoHash},location,"shared");
  torrents.reserve({clientId:"client",nativeId:"other"},location,"");
  db.exec(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,5,'{}','now');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','now');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(1,'episode','{}','now');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,1);
  `);
  videoTarget(db,"movie",1,1,"p");
  videoTarget(db,"tv",1,1,"p");
  videoAttempt(db,"movie",1,4);
  videoAttempt(db,"tv",1,6);
  return db;
}

function snapshot(db: Database) {
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  const releases = db.query<{ id: string; provider: string; external_id: string | null }, []>(
    "SELECT id,provider,external_id FROM lifecycle_releases ORDER BY id").all();
  return {
    releases: releases.map(row => [row.id, row.provider, row.external_id]),
    links: db.query("SELECT acquisition_id,release_id FROM lifecycle_acquisition_releases ORDER BY 1,2").values(),
  };
}

const book = { bookId: 7, provider: "index", providerGuid: "guid", title: "Title",
  mediaType: "audio" as const, infoHash: "a".repeat(40), url: "url" };

test("book provider and mutable GUID live only on the shared release, not the bound offer", () => {
  using db = setup();
  const repo = new BookReleases(db, () => {});
  const first = repo.create(book);
  db.transaction(() => bindTransfer(db,"book",first.id,1))();
  expect(repo.get(1)).toEqual(first);
  expect(db.query("SELECT name FROM pragma_table_info('book_offers') WHERE name LIKE 'provider%'").all()).toEqual([]);
  const second = repo.create({ ...book, infoHash: "b".repeat(40) });
  expect(repo.byProviderGuid("index", "guid")).toEqual(second);
  expect(() => repo.create({ ...book, providerGuid: "other" })).toThrow();
  db.exec("UPDATE lifecycle_releases SET provider='updated', external_id=NULL WHERE id='book:1'");
  expect(repo.forBook(7)).toEqual([second, { ...first, provider: "updated", provider_guid: null }]);
  expect(snapshot(db).links).toEqual([["book:1","book:1"],["book:1","offer:shared"],["book:2","book:2"]]);
  db.transaction(() => {
    requests(db).removeBook(7);
    db.exec("DELETE FROM books WHERE id=7");
  })();
  expect(snapshot(db)).toEqual({ releases: [["offer:shared","unknown",null]], links: [] });
});

test("release writes roll back with their owning transaction", () => {
  using db = setup();
  expect(() => reserveRelease(db, "unused")).toThrow("transaction");
  const before = snapshot(db);
  expect(() => db.transaction(() => {
    reserveRelease(db, "reuse");
    new BookReleases(db, () => {}).create({ ...book, providerGuid: null });
    expect(snapshot(db).releases).toContainEqual(["book:1","index",null]);
    throw new Error("abort");
  })()).toThrow("abort");
  expect(snapshot(db)).toEqual(before);
  expect(db.query("SELECT * FROM book_offers").all()).toEqual([]);
});

test("replayed reservations and bindings preserve a matching manual provider", () => {
  using db = setup();
  db.transaction(() => {
    recordVideoDecision(db, "movie", 4, JSON.stringify({
      manualOffer: { key: "shared", provider: "index" }, selection: { offerKey: "shared" },
    }));
    reserveRelease(db, "shared");
    bindTransfer(db, "movie", 4, 1);
    bindTransfer(db, "movie", 4, 1);
  })();
  expect(snapshot(db)).toEqual({ releases: [["offer:shared","index",null]], links: [["movie:4","offer:shared"]] });
});

const decision = JSON.stringify({ manualOffer: { key: "shared", provider: "one" },
  selection: { offerKey: "shared" }, publication: { offerKey: "published" }, feedOffers: [{ key: "unused" }] });
const facts = { identityVerified: true, source: { offerKey: "shared", provider: "two" },
  selectedOfferKey: "selected", provider: "index" };

function writeVideo(db: Database) {
  const tv = new TvRepo(db, () => {});
  const torrents = new TorrentRecordsRepo(db);
  const ref = { clientId: "client", nativeId: "reserved" };
  const location = { rootId: "tv", relativePath: "path" };
  torrents.reserve(ref, location, "reuse");
  torrents.reserve(ref, location, "not-persisted");

  db.transaction(() => {
    for (const id of [1,2]) bindTransfer(db, "movie", 4, id);
    recordVideoDecision(db, "movie", 4, decision);
  })();
  tv.recordEpisodeRejection(6, "attempt", 1, "rejected", [1]);
  tv.recordEpisodeRejection(6, "attempt", 1, "not-persisted", [1]);
  tv.recordVersion(6, facts,
    [{ id: "f", relativePath: "path", sizeBytes: 10, episodeIds: [1], probe: {} }]);
  db.transaction(() => recordVideoDecision(db, "movie", 4, decision))();
}

test("video releases track reservations, bindings, decisions, TV rejections and facts", () => {
  using live = setup();
  writeVideo(live);
  expect(snapshot(live).links).toEqual([
    ["movie:4","offer:published"],["movie:4","offer:shared"],
    ["tv:6","offer:rejected"],["tv:6","offer:selected"],["tv:6","offer:shared"],
  ]);
  expect(snapshot(live).releases).toEqual([["offer:published","unknown",null],["offer:rejected","unknown",null],
    ["offer:reuse","unknown",null],["offer:selected","index",null],["offer:shared","unknown",null]]);
  live.transaction(() => {
    const decide = (json: string) => recordVideoDecision(live, "movie", 4, json);
    decide(JSON.stringify({ manualOffer: { key: "different", provider: "one" }, selection: { offerKey: "new" } }));
    expect(snapshot(live).releases).toContainEqual(["offer:new","unknown",null]);
    decide('{"selection":{"offerKey":{"bad":1}}}');
    expect(snapshot(live).links).not.toContainEqual(["movie:4",'offer:{"bad":1}']);
    decide("malformed");
    recordVideoDecision(live, "tv", 6, '{"selection":{"offerKey":"unused"}}');
  })();
  expect(snapshot(live).releases).toEqual([["offer:rejected","unknown",null],["offer:reuse","unknown",null],
    ["offer:selected","index",null],["offer:shared","two",null]]);
  expect(snapshot(live).links).toContainEqual(["movie:4","offer:shared"]);
});
