import { forRefreshFeedOffer, forStateRead } from "../fixtures/inputs";
import { feedTask, type FeedHost } from "../fixtures/feed-worker";
import { expect, test } from "bun:test";
import { storedTvAttempt } from "../fixtures/jobs";
import { finishFixtureVideo } from "../fixtures/pressure";
import { feedInventory, refreshFeedOffer } from "../../src/media/feed-offers";
import { plausibleEpisodes } from "@podible/tv/episodes";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import type { TvCatalogEntry } from "../../src/tv/types";
import type { IndexerMedia, SearchResult } from "../../src/media/indexer-gateway";
import { appSettingsSchema } from "../../src/rpc/schemas";
import { TV_SEASON_PACK_PROMOTION_MAX_TARGETS, TV_SEASON_PACK_PROMOTION_PILOT, tvSeasonPackPromotionTargets } from "../../src/tv/season-promotion-pilot";

function catalog(key = "anidb:5373", episodeBase = 100): TvCatalogEntry {
  return { key, tvdbId: 79525, tmdbId: null, title: "Independent anime work R2", aliases: ["Native release alias"],
    year: null, anime: true, refs: [], source: "explicit:fixture", relations: [
      { key: "anidb:4521", title: "Independent predecessor", relation: "PREQUEL", source: "anilist:2904" },
    ], episodes: [1, 2, 3, 4].map(i => ({ key: `tvdb:${episodeBase + i}`, title: `Episode ${i}`,
      airDate: i === 3 ? "2099-01-01" : i === 4 ? null : "2008-04-06", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 2, episode: i + 12, absolute: i + 37, source: "provider:aired" },
        { scheme: "anidb", season: 1, episode: i, absolute: null, source: "anime-list:explicit" }],
    })) };
}
function release(id: string, mediaType: IndexerMedia = "tv"): SearchResult<IndexerMedia> {
  return { title: `Native release alias ${id} [pack]`, provider: "Shared TV provider", mediaType,
    guid: id, url: `https://private.invalid/${id}?apikey=private-feed-secret`, sizeBytes: 1000,
    infoHash: null, seeders: 2, leechers: null, raw: { attr: [
      { name: "tvdbid", value: "79525" }, { name: "anidbid", value: "5373" },
      { name: "description", value: "untrusted-private-description" },
    ] } };
}
function setup() {
  const db = openDatabase(":memory:");
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  const users = ["first", "second"].map(username => repo.identity.upsertUser({ provider: "local",
    providerUserId: username, username, isAdmin: false }));
  const input = catalog();
  const requested = repo.tv.request(users[0]!.id, input, settings.movies.qualityPolicy,
    [input.episodes[0]!.key, input.episodes[2]!.key, input.episodes[3]!.key]);
  const feedId = "tv-shared-fixture";
  repo.releaseInbox.ensureFeed(feedId, "Shared TV provider", "tv", new Date().toISOString());
  const ingest = (...results: SearchResult<IndexerMedia>[]) => repo.releaseInbox.ingest(feedId, results, new Date().toISOString());
  const ids = ingest(release("one"), release("two"));
  const job = (releaseIds = ids) => repo.jobs.schedule({ type: "tv_feed_match", payload: { releaseIds }, maxAttempts: 3 });
  const ctx: FeedHost = { db, getSettings: () => settings };
  const acquisitions = () => repo.tv.acquisitions(requested.targetId);
  const receipts = () => db.query("SELECT * FROM release_considerations ORDER BY release_id,target_revision").all();
  return { db, repo, settings, users, input, requested, feedId, ids, ingest, job, ctx, acquisitions, receipts };
}
type Fixture = ReturnType<typeof setup>;
async function fixture(action: (f: Fixture) => Promise<void> | void) {
  const f = setup();
  try { await action(f); } finally { f.db.close(); }
}
function publish(f: Fixture, episodeIds: number[]) {
  const a = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: f.requested.requestId, reason: "initial" }).primary!).acquisition;
  const versionId = f.repo.tv.recordVersion(a.id, { identityVerified: true, source: "web" }, [{ id: `content-${a.id}`,
    relativePath: `files/${a.id}.mkv`, sizeBytes: 42, probe: { streams: [] }, episodeIds }]);
  const revision = f.repo.tv.target(f.requested.targetId)!.revision;
  f.repo.tv.stagePublication(f.requested.targetId, versionId, revision);
  f.repo.tv.promotePublication(f.requested.targetId, versionId, revision, {verified:episodeIds.map(id=>"tv:"+f.requested.targetId+":"+id)});
  f.repo.tv.clearPublication(f.requested.targetId, versionId);
  finishFixtureVideo(f.repo, "tv", a.id);
  return a.id;
}

test("published coverage, withdrawn requests, future/undated episodes never trigger feed acquisitions", () => fixture(async f => {
  publish(f, [f.requested.episodeIds[0]!]);
  const before = f.acquisitions().length;
  let calls = 0;
  await feedTask(f.ctx, f.job(), async () => { calls++; return []; });
  expect(calls).toBe(0);
  expect(f.acquisitions()).toHaveLength(before);
  expect(f.receipts()).toEqual([]);
  const requested = f.repo.tv.request(f.users[1]!.id, f.input, f.settings.movies.qualityPolicy, ["tvdb:102"]);
  f.repo.tv.withdrawRequest(requested.requestId);
  await feedTask(f.ctx, f.job(), async () => { calls++; return []; });
  expect(calls).toBe(0);
}));

test("operator pilot state stays private, bounded, and independent of Settings replacement", () => fixture(f => {
  const id = f.requested.targetId;
  const read = () => [...tvSeasonPackPromotionTargets(forStateRead(f.repo))];
  expect(read()).toEqual([]);
  for (const invalid of [[id, 0], [id, "wrong"], [id, Number.MAX_SAFE_INTEGER + 1],
    Array.from({ length: TV_SEASON_PACK_PROMOTION_MAX_TARGETS + 1 }, () => id), { targets: [id] }]) {
    f.repo.settings.setJsonState(TV_SEASON_PACK_PROMOTION_PILOT, invalid);
    expect(read()).toEqual([]);
    expect(f.repo.tv.feedInventory(true).get(id)?.optedIn).toBe(false);
  }
  f.repo.settings.setJsonState(TV_SEASON_PACK_PROMOTION_PILOT, [id]);
  const existing = appSettingsSchema.parse(f.repo.settings.ensureSettings());
  const updated = appSettingsSchema.parse({ ...existing, feed: { ...existing.feed, title: "Edited in Settings" } });
  f.repo.settings.updateSettings(updated);
  expect(f.repo.settings.ensureSettings()).toEqual(updated);
  expect(JSON.stringify(updated)).not.toContain("seasonPackPromotion");
  expect(read()).toEqual([id]);
  expect(f.repo.tv.feedInventory(true).get(id)?.optedIn).toBe(true);
}));

test("a TV title may narrow routing on any explicit numbering, not prove episode identity", () => {
  const episodes = catalog().episodes.map((ep,i) => ({...ep,id:i+1}));
  expect(plausibleEpisodes("Alias S01E01",episodes)).toEqual(new Set([1]));
  expect(plausibleEpisodes("Alias S02E13",episodes)).toEqual(new Set([1]));
  for (const name of ["S02E13-E14","S02E13E14","S02E13 + S01E02","S02E13 + 14","S02E13 & E14",
    "S02E13,E14","S02E13 and 14","Season 1-2","S04E99","vol. 3"])
    expect(plausibleEpisodes(name,episodes)).toBeNull();
});

test("TV feed refresh uses current provider URL but rejects identity drift or cross-domain rows", () => fixture(async f => {
  const original = feedInventory(f.repo,"tv",f.ids)(f.ids[0]!).offer;
  const changedUrl = { ...release("one"), url: "https://private.invalid/renewed?apikey=new-secret" };
  expect(f.ingest(changedUrl)).toEqual([]);
  const fresh = refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", original);
  expect(fresh.key).toBe(original.key);
  expect(fresh.url).toBe(changedUrl.url);
  expect(original.url).toBe(release("one").url);
  f.db.query("UPDATE release_inbox SET payload_json=? WHERE id=?").run(JSON.stringify({ ...changedUrl, title: "Different release identity" }), original.inboxId!);
  expect(() => refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", original)).toThrow("immutable identity");
  f.db.query("UPDATE release_inbox SET payload_json=? WHERE id=?").run(JSON.stringify(release("one", "movie")), original.inboxId!);
  expect(() => refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", original)).toThrow("missing from the inbox");
  expect(() => refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", { ...original, inboxId: 999999 })).toThrow("missing");
}));



test("withdrawing between RSS admission and dispatch leaves no demand or new acquisition", () => fixture(async f => {
  const job = f.job();
  f.repo.tv.withdrawRequest(f.requested.requestId);
  expect(f.db.query("SELECT id FROM lifecycle_demands WHERE id=? AND withdrawn_at IS NULL").all("tv:" + f.requested.requestId)).toEqual([]);
  await feedTask(f.ctx, job);
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));

test("missing and cross-domain inbox entries cannot become TV offers", () => fixture(f => {
  const [movie] = f.ingest(release("movie", "movie"));
  const lookup = feedInventory(f.repo, "tv", [...f.ids, movie!, 999999]);
  expect(() => lookup(movie!)).toThrow("missing from the inbox");
  expect(() => lookup(999999)).toThrow("missing from the inbox");
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));
