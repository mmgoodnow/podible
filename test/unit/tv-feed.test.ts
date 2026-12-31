import { traceFixture } from "../fixtures/engine-history";
import { storeVideo, stageVideo, publishVideo, clearVideo } from "../fixtures/video-state";
import { feedTask, type FeedHost } from "../fixtures/feed-worker";
import { expect, test } from "bun:test";
import { storedTvAttempt } from "../fixtures/jobs";
import { finishFixtureVideo } from "../fixtures/pressure";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import type { TvCatalogEntry } from "../../src/tv/types";
import type { IndexerMedia, SearchResult } from "../../src/media/indexer-gateway";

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
function release(episode: number, guid: string): SearchResult<"tv"> {
  return { title: `Native release alias S02E${episode} 1080p WEB`, provider: "Shared TV provider", mediaType: "tv",
    guid, url: `https://private.invalid/${guid}`, sizeBytes: 1000, infoHash: null, seeders: 2,
    leechers: null, raw: { attr: [{ name: "tvdbid", value: "79525" }] } };
}
function setup() {
  const db = openDatabase(":memory:");
  const repo = testStores(traceFixture(db));
  const settings = repo.settings.ensureSettings();
  const users = ["first", "second"].map(username => repo.identity.upsertUser({ provider: "local",
    providerUserId: username, username, isAdmin: false }));
  const input = catalog();
  const requested = repo.tv.request(users[0]!.id, input, settings.movies.qualityPolicy,
    [input.episodes[0]!.key, input.episodes[2]!.key, input.episodes[3]!.key]);
  const feedId = "tv-shared-fixture";
  repo.releaseInbox.ensureFeed(feedId, "Shared TV provider", "tv", new Date().toISOString());
  const ingest = (...results: SearchResult<IndexerMedia>[]) => repo.releaseInbox.ingest(feedId, results, new Date().toISOString());
  const ids = ingest(release(13,"covered"),release(14,"withdrawn"),release(15,"future"),release(16,"undated"));
  const job = (releaseIds = ids) => repo.jobs.schedule({ type: "tv_feed_match", payload: { releaseIds }, maxAttempts: 3 });
  const ctx: FeedHost = { db, getSettings: () => settings };
  const acquisitions = () => repo.tv.acquisitions(requested.targetId);
  return { db, repo, settings, users, input, requested, feedId, ids, ingest, job, ctx, acquisitions };
}
type Fixture = ReturnType<typeof setup>;
async function fixture(action: (f: Fixture) => Promise<void> | void) {
  const f = setup();
  try { await action(f); } finally { f.db.close(); }
}
function publish(f: Fixture, episodeIds: number[]) {
  const a = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: f.requested.requestId, reason: "initial" }).primary!).acquisition;
  const versionId = storeVideo(f.repo.tv, a.id, { identityVerified: true, source: "web" }, [{ id: `content-${a.id}`,
    relativePath: `files/${a.id}.mkv`, sizeBytes: 42, probe: { streams: [] }, episodeIds }]);
  const revision = f.repo.tv.target(f.requested.targetId)!.revision;
  stageVideo(f.repo.tv, f.requested.targetId, versionId, revision);
  publishVideo(f.repo.tv, f.requested.targetId, versionId, revision, {verified:episodeIds.map(id=>"tv:"+f.requested.targetId+":"+id)});
  clearVideo(f.repo.tv, f.requested.targetId, versionId);
  finishFixtureVideo(f.repo, "tv", a.id);
  return a.id;
}

test("published coverage, withdrawn requests, future/undated episodes never trigger feed acquisitions", () => fixture(async f => {
  publish(f, [f.requested.episodeIds[0]!]);
  const before = f.acquisitions().length;
  const requested = f.repo.tv.request(f.users[1]!.id, f.input, f.settings.movies.qualityPolicy, ["tvdb:102"]);
  const job = f.job();
  f.repo.tv.withdrawRequest(requested.requestId);
  expect(await feedTask(f.ctx,job)).toBe("done");
  expect(f.acquisitions()).toHaveLength(before);
  const events = f.db.query("SELECT event->>'$.kind' FROM engine_trace WHERE source_job_id=? ORDER BY id");
  expect(events.values(job.id)).toContainEqual(["batch"]);
  const deliveries = f.db.query("SELECT release_id FROM lifecycle_engine_deliveries WHERE source_job_id=?");
  expect(deliveries.values(job.id)).toEqual([]);

  // A fresh request for the very same aired episode must now match.
  const restored = f.repo.tv.request(f.users[1]!.id, f.input, f.settings.movies.qualityPolicy, ["tvdb:102"]);
  const next = f.job(f.ingest(release(14,"requested")));
  expect(await feedTask(f.ctx,next)).toBe("done");
  expect(f.acquisitions()).toHaveLength(before+1);
  const assigned = f.db.query(`SELECT DISTINCT item_id FROM lifecycle_engine_deliveries
    JOIN lifecycle_acquisition_items USING(acquisition_id) WHERE source_job_id=?`);
  expect(assigned.values(next.id)).toEqual([["tv:"+restored.targetId+":"+restored.episodeIds[0]]]);
}));

test("withdrawing between RSS admission and dispatch leaves no demand or new acquisition", () => fixture(async f => {
  const job = f.job();
  f.repo.tv.withdrawRequest(f.requested.requestId);
  expect(f.db.query("SELECT id FROM lifecycle_demands WHERE id=? AND withdrawn_at IS NULL").all("tv:" + f.requested.requestId)).toEqual([]);
  await feedTask(f.ctx, job);
  expect(f.acquisitions()).toEqual([]);
  expect(f.db.query("SELECT release_id FROM lifecycle_engine_deliveries WHERE source_job_id=?").all(job.id)).toEqual([]);
}));
