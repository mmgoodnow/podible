import type { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import type { ReleaseRow } from "../../src/app-types";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { bindTransfer } from "../../src/db/lifecycle/bindings";
import { requests } from "../../src/db/lifecycle/demand";
import { recordVideoDecision } from "../../src/db/lifecycle/video-attempts";
import { reserveRelease } from "../../src/db/lifecycle/releases";
import { BookReleases } from "../../src/library/book-releases";
import { TorrentRecordsRepo } from "../../src/media/torrent-records";
import { TvRepo } from "../../src/tv/repo";

function setup() {
  const db = offlineDatabase();
  db.exec(`
    INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Book','Writer','now','now');
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
      VALUES(1,'client','hash','{}','shared'),(2,'client','other','{}','');
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,5,'{}','now');
    INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES(1,1,'p','{}','now');
    INSERT INTO movie_acquisitions(id,target_id,reason,created_at) VALUES(4,1,'initial','now');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','now');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(1,'episode','{}','now');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,1);
    INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(1,1,'p','{}','now');
    INSERT INTO tv_acquisitions(id,target_id,reason,created_at) VALUES(6,1,'initial','now');
  `);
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
  db.run(`INSERT INTO releases(id,book_id,provider,provider_guid,title,media_type,info_hash,url,snatched_at,status,updated_at)
    VALUES(1,7,'index','guid','Title','audio',?,'url','then','snatched','then')`, [book.infoHash]);
  db.exec("INSERT INTO book_torrent_bindings(torrent_id,book_id,release_id,created_at) VALUES(1,7,1,'now')");
  const first = db.query<ReleaseRow, []>("SELECT * FROM releases WHERE id=1").get()!;
  convertAndStart(db);
  const repo = new BookReleases(db, () => {});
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
  convertAndStart(db);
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
  convertAndStart(db);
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

test("video releases match migration for reservations, bindings, decisions, TV rejections and facts", () => {
  using imported = setup();
  using live = setup();
  imported.exec(`INSERT INTO media_torrents(client_id,native_id,location_json,offer_key)
      VALUES('client','reserved','{"rootId":"tv","relativePath":"path"}','reuse');
    INSERT INTO movie_acquisition_downloads VALUES(4,1),(4,2);
    UPDATE movie_acquisitions SET decision_json='${decision}' WHERE id=4;
    INSERT INTO tv_acquisition_rejections VALUES(6,'attempt',1,'rejected','[1]');
    INSERT INTO managed_content_files VALUES('f','path',10,'{}','then');
    INSERT INTO tv_versions VALUES(1,1,1,6,'${JSON.stringify(facts)}','then');
    INSERT INTO tv_version_files VALUES(1,1,'f',0);
    INSERT INTO tv_version_file_episodes VALUES(1,'f',1,1)`);
  convertAndStart(imported);
  convertAndStart(live);
  writeVideo(live);
  expect(snapshot(live)).toEqual(snapshot(imported));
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
