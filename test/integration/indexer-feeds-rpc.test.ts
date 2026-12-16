import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { finalizeJobJournalMigration, initializeApplication } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { defaultSettings } from "../../src/settings";
import { runMigrations } from "../../src/db/offline-migrations";
import { BooksRepo } from "../../src/repo";
import { hashSessionToken } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import { indexerFailure } from "../../src/media/indexer-errors";
import type { IndexerMedia } from "../../src/media/indexer-gateway";
import { indexerFeedsRouter } from "../../src/rpc/indexer-feeds-router";
import { audioReleases, makeReleaseFeedFixture, seedReceipt, stamp } from "../fixtures/release-feed";
import { fixtureMovie } from "../fixtures/movie-services";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { crossSeedStateKey } from "../../src/media/cross-seed-state";

test("RSS controls and coverage are admin-only and never expose feed credentials or payloads", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const settings = repo.ensureSettings();
  settings.prowlarr = {
    url: "https://prowlarr.invalid",
    apiKey: "private-key",
  };
  repo.updateSettings(settings);
  for (const name of ["admin", "reader"]) {
    const u = repo.identity.upsertUser({
      provider: "local",
      providerUserId: name,
      username: name,
      isAdmin: name === "admin",
    });
    repo.identity.createSession(u.id, hashSessionToken(name), null, "browser");
  }
  const now = new Date().toISOString();
  repo.releaseInbox.ensureFeed("opaque", "Fixture", "movie", now);
  repo.releaseInbox.fail(
    "opaque",
    indexerFailure("Fixture", 429, Date.now() + 60_000),
    now,
  );
  const handler = createPodibleFetchHandler(repo, Date.now());
  async function rpc(method: string, token: string, params: unknown = {}) {
    const r = await handler(
      new Request("http://localhost/rpc", {
        method: "POST",
        headers: {
          cookie: "podible_session=" + token,
          "content-type": "application/json",
        },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
      }),
    );
    return (await r.json()) as any;
  }
  for (const method of ["indexerFeeds.status", "indexerFeeds.sync"]) {
    expect((await rpc(method, "bad")).error.code).toBe(-32001);
    expect((await rpc(method, "reader")).error.code).toBe(-32003);
  }
  const status = (await rpc("indexerFeeds.status", "admin")).result;
  expect(status.intervalMinutes).toBe(15);
  expect(status.feeds[0].error).toContain("HTTP 429");
  expect(JSON.stringify(status)).not.toContain("private-key");
  expect(JSON.stringify(status)).not.toContain("prowlarr.invalid");
  expect(status.feeds[0]).not.toHaveProperty("payload_json");
  expect(
    (await rpc("indexerFeeds.sync", "admin")).result.jobId,
  ).toBeGreaterThan(0);
  expect(
    (
      await rpc("indexerFeeds.sync", "admin", {
        url: "https://client-authored.invalid",
      })
    ).error,
  ).toBeTruthy();
  const allowed = await handler(
    new Request("http://localhost/api/trpc/indexerFeeds.status?input=%7B%7D", {
      headers: { cookie: "podible_session=admin" },
    }),
  );
  expect(allowed.status).toBe(200);
  const forbidden = await handler(
    new Request("http://localhost/api/trpc/indexerFeeds.status?input=%7B%7D", {
      headers: { cookie: "podible_session=reader" },
    }),
  );
  expect(forbidden.status).toBe(403);
});

test("release feed reads are admin-only and expose only safe display fields and linked titles", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const handler = createPodibleFetchHandler(repo, Date.now());
  for (const name of ["admin", "reader"]) {
    const user = repo.identity.upsertUser({
      provider: "local", providerUserId: name, username: name, isAdmin: name === "admin",
    });
    repo.identity.createSession(user.id, hashSessionToken(name), null, "browser");
  }
  async function trpc(token: string, input: object = {}) {
    return handler(new Request(
      "http://localhost/api/trpc/indexerFeeds.releases?input=" + encodeURIComponent(JSON.stringify(input)),
      { headers: { cookie: "podible_session=" + token } },
    ));
  }
  async function rpc(token: string) {
    const response = await handler(new Request("http://localhost/rpc", {
      method: "POST",
      headers: { cookie: "podible_session=" + token, "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "indexerFeeds.releases" }),
    }));
    return response.json();
  }
  expect(indexerFeedsRouter.routes.releases.readOnly).toBe(true);
  for (const [token, status, code] of [["bad", 401, -32001], ["reader", 403, -32003]] as const) {
    expect((await trpc(token)).status).toBe(status);
    expect(await rpc(token)).toMatchObject({ error: { code } });
  }

  const now = "2026-11-14T20:00:00.000Z";
  const infoHash = "abcdef1234".repeat(4);
  const url = "https://tracker.invalid/download?passkey=private-passkey";
  const provider = "Fixture https://tracker.invalid/api?apikey=private-api-key";
  const title = `Fixture Audiobook ${url} ${infoHash}`;
  repo.releaseInbox.ensureFeed("private-feed-id", provider, "audio", now);
  const [unrouted, routed] = repo.releaseInbox.ingest("private-feed-id", [
    {
      title: "Unrouted Audiobook", provider, mediaType: "audio", url, infoHash,
      guid: "private-guid-unrouted", seeders: 10, leechers: 1, sizeBytes: null, raw: {},
    },
    {
      title, provider, mediaType: "audio", url, infoHash, guid: "private-guid-routed",
      seeders: 10, leechers: 1, sizeBytes: null,
      raw: { attr: [{ name: "private-attribute", value: "private-attribute-value" }] },
    },
  ], now);
  const book = repo.catalog.createBook({ title: "Fixture Book", author: "Author" });
  for (const revision of ["v1", "v2"]) {
    const job = repo.createJob({ type: "acquire", payload: { secret: "private-job-payload", considerUpgrade: true } });
    repo.releaseInbox.consider(routed!, "book:audio", book.id, revision, job.id, "private-matcher-note");
  }

  const expected = {
    items: [
      {
        id: routed, title: "Fixture Audiobook [redacted] [redacted]", provider: "Fixture [redacted]",
        media: "audio", receivedAt: now, actions: [{ targetKind: "audio", targetId: book.id,
          title: "Fixture Book", href: `/book/${book.id}`, purpose: "upgrade", status: "candidate", seedOrdinal: null }],
      },
      {
        id: unrouted, title: "Unrouted Audiobook", provider: "Fixture [redacted]",
        media: "audio", receivedAt: now, actions: [],
      },
    ],
    nextCursor: null,
  };
  db.exec("PRAGMA query_only = ON");
  const response = await trpc("admin");
  expect(response.status).toBe(200);
  expect(await response.json()).toEqual({ result: { data: expected } });
  expect(await rpc("admin")).toEqual({ jsonrpc: "2.0", id: 1, result: expected });
  for (const input of [
    { media: "other" }, { cursor: 0 }, { cursor: Number.MAX_SAFE_INTEGER + 1 },
    { cursor: 1.5 }, { limit: 0 }, { limit: 101 }, { url }, { pickedOnly: "yes" },
  ]) expect((await trpc("admin", input)).status).toBe(400);
});

function offlineDatabase(db: Database) {
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
}

function convertedRepo(db: Database) {
  convertApplication(db);
  initializeApplication(db);
  return new BooksRepo(db);
}

function historicalFeed(db: Database) {
  offlineDatabase(db);
  const book = 1;
  db.run("INSERT INTO books(id,title,author,added_at,updated_at) VALUES(1,'Picked Fixture Book','Fixture Author',?,?)", [stamp, stamp]);
  db.run("INSERT INTO indexer_feeds(id,provider,media_type,updated_at) VALUES('audio','Fixture Indexer','audio',?)", [stamp]);
  const insert = db.query<{ id: number }, [string, string, string, string, string]>(`INSERT INTO release_inbox(feed_id,release_key,content_key,payload_json,first_seen_at)
    VALUES(?,?,?,?,?) RETURNING id`);
  const releases = audioReleases.map(row => insert.get("audio", row.guid, row.guid, JSON.stringify(row), stamp)!.id);
  function state(key: string, value: unknown) {
    db.run("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)", [key, JSON.stringify(value), stamp]);
  }
  function receipt(releaseId: number, torrentId?: number) {
    const entry = seedReceipt(book, releaseId);
    const outcome = torrentId === undefined ? undefined : { kind: "seeding", at: stamp, torrentId, reason: "Fixture seed" };
    state(crossSeedStateKey(entry.command.operationId), { ...entry, outcome });
    return entry.command.operationId;
  }
  return { book, releases, receipt, state };
}

test("live feed counts registered seeds and rejects another operation's registration", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const feed = makeReleaseFeedFixture(repo);
  const first = feed.recordSeed(feed.first, ["fixture-file"], stamp);
  feed.recordSeed(feed.second, ["fixture-file", "fixture-file"], stamp);
  const pending = feed.recordSeed(feed.pending, []);
  const seeded = repo.crossSeed.receipt(first.command.operationId)!;
  expect(repo.crossSeed.hasRegistration(seeded)).toBe(true);
  expect(() => repo.crossSeed.recordOutcome(pending, seeded.outcome!, ["fixture-file"])).toThrow("Seed registration");
  expect(repo.crossSeed.receipt(pending.command.operationId)?.outcome).toBeUndefined();
  expect(db.query("SELECT count(*) FROM lifecycle_seed_files WHERE transfer_id IS NOT NULL").values()).toEqual([[2]]);
  const page = repo.releaseInbox.releaseFeedPage({ pickedOnly: true, limit: 10 });
  expect(page.items.map(item => [item.id, item.actions[0]?.seedOrdinal])).toEqual([
    [feed.picked, null], [feed.second, { min: 2, max: 2 }], [feed.first, { min: 1, max: 1 }],
  ]);
});

test("picked-only feed seeks past skips, links the titles and counts completed cross-seeds per file", () => {
  using db = new Database(":memory:");
  const { book, releases, receipt } = historicalFeed(db);
  const [first, , , second, pending, picked, ignored] = releases;
  db.run("INSERT INTO release_feed_picks VALUES(?, 'audio', ?, 'initial')", [picked!, book]);
  function seed(release: number, torrent: number, files: string[]) {
    const operation = receipt(release, torrent);
    for (const file of files) db.run("INSERT INTO cross_seed_file_history VALUES(?,?,?,?)",
      [file, torrent, operation, stamp]);
  }
  seed(first!, 31, ["file-one"]);
  seed(second!, 32, ["file-one", "file-two"]);
  receipt(pending!);
  const repo = convertedRepo(db);
  const rows = repo.releaseInbox.releaseFeedPage({ pickedOnly: true, limit: 2 });
  expect(rows.items.map(item => item.id)).toEqual([picked, second]);
  expect(rows.items[0]!.actions).toEqual([{ href: `/book/${book}`, purpose: "initial", seedOrdinal: null,
    status: "picked", targetId: book, targetKind: "audio", title: "Picked Fixture Book" }]);
  expect(rows.items[1]!.actions).toEqual([{ href: `/book/${book}`, purpose: "cross-seed", seedOrdinal: { min: 1, max: 2 },
    status: "cross-seeded", targetId: book, targetKind: "audio", title: "Picked Fixture Book" }]);
  const older = repo.releaseInbox.releaseFeedPage({ media: "audio", pickedOnly: true, cursor: rows.nextCursor!, limit: 2 });
  expect(older.items.map(item => [item.id, item.actions[0]?.seedOrdinal])).toEqual([[first, { min: 1, max: 1 }]]);
  expect(older.nextCursor).toBeNull();
  expect(db.query("SELECT count(*) FROM lifecycle_seed_files WHERE transfer_id IS NULL").values()).toEqual([[3]]);
  expect(db.query("SELECT * FROM lifecycle_transfer_files").all()).toEqual([]);
  expect(repo.releaseInbox.releaseFeedPage({ pickedOnly: true, limit: 2 })).toEqual(rows);
  expect(repo.releaseInbox.releaseFeedPage({ media: "audio", pickedOnly: true, cursor: rows.nextCursor!, limit: 2 })).toEqual(older);
  expect(repo.releaseInbox.releaseFeedPage({ media: "tv", pickedOnly: true, limit: 50 }).items).toEqual([]);
  expect(repo.releaseInbox.releaseFeedPage({ limit: 50 }).items.find(item => item.id === ignored)?.actions).toEqual([]);
});

test("release feed keysets seek across providers by inbox ID without duplicating concurrent arrivals", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const inbox = repo.releaseInbox;
  const now = "2026-11-14T20:00:00.000Z";
  const add = (guid: string, mediaType: IndexerMedia, feedId = mediaType as string) => {
    inbox.ensureFeed(feedId, feedId, mediaType, now);
    return inbox.ingest(feedId, [{
      title: guid, provider: feedId, mediaType, guid, url: "https://tracker.invalid/download",
      infoHash: null, seeders: null, leechers: null, sizeBytes: null, raw: {},
    }], now)[0]!;
  };
  const movie1 = add("Movie 1", "movie");
  const tv = add("TV", "tv");
  const audio = add("Audiobook", "audio");
  const movie2 = add("Movie 2", "movie", "autobrr:fixture");
  const ebook = add("Ebook", "ebook");
  const movie3 = add("Movie 3", "movie");
  inbox.ensureFeed("empty-movie-feed", "Empty", "movie", now);

  const first = inbox.releaseFeedPage({ limit: 2 });
  expect(first.items.map(item => item.id)).toEqual([movie3, ebook]);
  expect(first.nextCursor).toBe(ebook);
  const movies = inbox.releaseFeedPage({ media: "movie", limit: 2 });
  expect(movies.items.map(item => item.id)).toEqual([movie3, movie2]);
  expect(movies.nextCursor).toBe(movie2);
  const movie4 = add("Movie 4", "movie");
  const second = inbox.releaseFeedPage({ limit: 2, cursor: first.nextCursor! });
  expect(second.items.map(item => item.id)).toEqual([movie2, audio]);
  expect(second.nextCursor).toBe(audio);
  const last = inbox.releaseFeedPage({ limit: 2, cursor: second.nextCursor! });
  expect(last.items.map(item => item.id)).toEqual([tv, movie1]);
  expect(last.nextCursor).toBeNull();
  const moreMovies = inbox.releaseFeedPage({ media: "movie", limit: 2, cursor: movies.nextCursor! });
  expect(moreMovies.items.map(item => item.id)).toEqual([movie1]);
  expect(moreMovies.nextCursor).toBeNull();
  expect(inbox.releaseFeedPage({ limit: 1 }).items[0]?.id).toBe(movie4);
  for (const [media, id] of [["tv", tv], ["audio", audio], ["ebook", ebook]] as const) {
    const filtered = inbox.releaseFeedPage({ media, limit: 1 });
    expect(filtered.items.map(item => [item.id, item.media])).toEqual([[id, media]]);
    expect(filtered.nextCursor).toBeNull();
    expect(inbox.releaseFeedPage({ media, limit: 1, cursor: id })).toEqual({ items: [], nextCursor: null });
  }
});

test("release history migration recovers only bound older picks and cross-seeds with saved file IDs", () => {
  using db = new Database(":memory:");
  const { releases, receipt, state } = historicalFeed(db);
  const first = releases[0]!;
  const operation = receipt(first, 51);
  state("cross-seed:optimistic:" + operation, {
    torrentId: 51, plan: { files: [{ role: "content", source: { id: "known-file" } }, { role: "sidecar", source: { id: "sidecar" } }] },
  });
  db.run("INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,?,?,?)",
    [fixtureMovie.tmdbId, JSON.stringify(fixtureMovie), stamp]);
  db.run("INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES(1,1,'fixture',?,?)",
    [JSON.stringify(defaultSettings().movies.qualityPolicy), stamp]);
  db.run("INSERT INTO movie_acquisitions(id,target_id,reason,created_at,finished_at) VALUES(1,1,'upgrade',?,?)", [stamp, stamp]);
  db.run("INSERT INTO indexer_feeds(id,provider,media_type,updated_at) VALUES('movie','Fixture','movie',?)", [stamp]);
  const results = ["Bound movie", "Unbound movie"].map(title => ({
    title, provider: "Fixture", mediaType: "movie" as const, url: "https://fixture.invalid/torrent", guid: title,
    seeders: null, leechers: null, sizeBytes: null, infoHash: null, raw: {},
  }));
  const [bound, unbound] = results.map(result => {
    const inboxId = Number(db.run(`INSERT INTO release_inbox(feed_id,release_key,content_key,payload_json,first_seen_at)
      VALUES('movie',?,?,?,?)`, [result.guid, result.guid, JSON.stringify(result), stamp]).lastInsertRowid);
    const selected = { ...releaseOfferFromResult(result), inboxId };
    state("release-selection:movie:1:" + createHash("sha256").update(selected.key).digest("hex"), { selected, copies: [] });
    return selected;
  });
  db.run(`INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key) VALUES(1,'fixture',?,?,?)`,
    ["aa".repeat(20), JSON.stringify({ rootId: "movies", relativePath: "fixture" }), bound!.key]);
  db.exec("INSERT INTO movie_acquisition_downloads(acquisition_id,torrent_id) VALUES(1,1)");

  db.exec(`DROP TABLE release_feed_picks; DROP TABLE cross_seed_file_history;
    DROP INDEX release_feed_seed_operations; DROP INDEX release_feed_picked_seeds;
    DELETE FROM schema_migrations WHERE id=68;`);
  runMigrations(db);
  expect(db.query("SELECT source_id FROM cross_seed_file_history").values()).toEqual([["known-file"]]);
  const repo = convertedRepo(db);
  const page = repo.releaseInbox.releaseFeedPage({ pickedOnly: true, limit: 20 });
  expect(page.items.map(item => item.id)).toEqual([bound!.inboxId, first]);
  expect(repo.releaseInbox.releaseFeedPage({ limit: 20 }).items.find(item => item.id === unbound!.inboxId)?.actions).toEqual([]);
  expect(page.items[0]?.actions[0]).toMatchObject({ purpose: "upgrade", status: "picked", href: `/movies/${fixtureMovie.tmdbId}` });
  expect(page.items[1]?.actions[0]).toMatchObject({ status: "cross-seeded", seedOrdinal: { min: 1, max: 1 } });
  expect(db.query<{ source_key: string; transfer_id: string | null }, []>(
    "SELECT source_key,transfer_id FROM lifecycle_seed_files"
  ).all()).toEqual([{ source_key: "known-file", transfer_id: null }]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("migration removes the periodic movie search setting without changing customized policy", () => {
  using db = new Database(":memory:");
  offlineDatabase(db);
  const s = defaultSettings();
  const legacy = {
    ...s,
    movies: {
      ...s.movies,
      searchIntervalHours: 24,
      qualityPolicy: { ...s.movies.qualityPolicy, cut: "director" },
    },
  };
  db.query("INSERT INTO settings(id,value_json) VALUES(1,?)").run(
    JSON.stringify(legacy),
  );
  // Rebuild the inbox, including the later additions to indexer_feeds.
  db.exec("DELETE FROM schema_migrations WHERE id IN (42,49,54)");
  for (const table of [
    "release_considerations",
    "release_inbox",
    "indexer_feeds",
  ])
    db.exec("DROP TABLE " + table);
  runMigrations(db);
  expect(db.query<{ interval_type: string | null }, []>(
    "SELECT json_type(value_json,'$.movies.searchIntervalHours') AS interval_type FROM settings"
  ).all()).toEqual([{ interval_type: null }]);
  const repo = convertedRepo(db);
  expect(repo.getSettings().movies.qualityPolicy.cut).toBe("director");
  expect(repo.getSettings().movies).not.toHaveProperty("searchIntervalHours");
});
