import { storedTvAttempt } from "../fixtures/jobs";
import {
  forJobCreation, forRefreshFeedOffer, forScreenWithdrawal, forStateRead,
} from "../fixtures/inputs";
import { expireCurrentLease, feedTask, type FeedHost } from "../fixtures/feed-worker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { enqueueReleaseMatches } from "../../src/media/enqueue-release-matches";
import { expect, spyOn, test } from "bun:test";
import { currentEffects } from "../../src/runtime/execution-effects";
import { TvRepo } from "../../src/tv/repo";
import { plausibleEpisodes } from "@podible/tv/episodes";
import { openDatabase } from "../../src/db";
import { withdrawTvRequest } from "../../src/tv/service";
import { testStores } from "../fixtures/stores";
import { ReleaseIndexerError, type ReleaseOffer } from "../../src/media/offers";
import { refreshFeedOffer } from "../../src/media/feed-offers";
import type { TvFeedMatcher } from "../../src/tv/feed";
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
  const job = (releaseIds = ids) => repo.jobs.createJob({ type: "tv_feed_match", payload: { releaseIds }, maxAttempts: 3 });
  const ctx: FeedHost = { db: repo.db, getSettings: () => settings };
  const matches: TvFeedMatcher = async ({ targets, offers }) => targets.map(t => ({
    targetId: t.targetId, releaseIndexes: offers.map((_, i) => i), reason: "Plausible native numbering or partial pack; verify downstream",
  }));
  const acquisitions = () => repo.tv.acquisitions(requested.targetId);
  const receipts = () => db.query("SELECT * FROM release_considerations ORDER BY release_id,target_revision").all() as {
    target_kind: string; target_id: number; target_revision: string; source_job_id: number; job_id: number; decision_note: string;
  }[];
  const decision = (index = 0) => JSON.parse(acquisitions()[index]!.decision_json!) as {
    feedOffers: ReleaseOffer[]; feedEvidence: { source: string; sourceJobId: number; requestId: number;
      entryKey: string; requestedEpisodeIds: number[]; releases: { inboxId: number; feedId: string }[];
      episodes: { id: number; key: string; numbering: unknown[] }[] };
  };
  return { db, repo, settings, users, input, requested, feedId, ids, ingest, job, ctx, matches, acquisitions, receipts, decision };
}
type Fixture = ReturnType<typeof setup>;
async function fixture(action: (f: Fixture) => Promise<void> | void) {
  const f = setup();
  try { await action(f); } finally { f.db.close(); }
}
async function waitOnBusyTarget(f: Fixture) {
  const job = f.job();
  const run = f.repo.jobs.getJobExecution(job.id)!.run_id;
  f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, run]);
  f.ctx.tvFeedMatcher = f.matches;
  const started = Date.now();
  await operationDispatcher(f.ctx)();
  const row = f.repo.operations.get(run)!;
  expect(row.status).toBe("waiting");
  expect(row.due_ms).toBeGreaterThanOrEqual(started + 60_000);
  expect(row.due_ms).toBeLessThanOrEqual(Date.now() + 60_000);
  expect(f.receipts()).toEqual([]);
  return async () => {
    f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), run]);
    await operationDispatcher(f.ctx)();
    expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  };
}
function publish(f: Fixture, episodeIds: number[]) {
  const a = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: f.requested.requestId, reason: "initial" }).primary!).acquisition;
  const versionId = f.repo.tv.recordVersion(a.id, { identityVerified: true, source: "web" }, [{ id: `content-${a.id}`,
    relativePath: `files/${a.id}.mkv`, sizeBytes: 42, probe: { streams: [] }, episodeIds }]);
  const revision = f.repo.tv.target(f.requested.targetId)!.revision;
  f.repo.tv.stagePublication(f.requested.targetId, versionId, revision);
  f.repo.tv.promotePublication(f.requested.targetId, versionId, revision, {verified:episodeIds.map(id=>"tv:"+f.requested.targetId+":"+id)});
  f.repo.tv.clearPublication(f.requested.targetId, versionId);
  f.repo.tv.finishAcquisition(a.id);
  return a.id;
}

test("joint TV routing shares series evidence, never episode coverage, and survives replay", () => fixture(async f => {
  const id = f.requested.targetId;
  const entry = f.repo.tv.entry(f.repo.tv.target(id)!.entry_id!)!;
  publish(f, [entry.episodes[1]!.id]);
  enqueueReleaseMatches(forJobCreation(f.repo), f.feedId, "tv", f.ids);
  const job = f.repo.jobs.listJobsByType("tv_feed_match")[0]!;
  let calls = 0;
  f.ctx.tvFeedMatcher = async () => {
    calls++;
    return [
      { targetId: id, releaseIndexes: [0], reason: "Alias and wanted episode", reuseOnly: false },
      { targetId: id, releaseIndexes: [1], reason: "Already owned episode", reuseOnly: true },
    ];
  };
  const run = f.repo.jobs.getJobExecution(job.id)!.run_id;
  f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, run]);
  f.db.exec(`CREATE TRIGGER interrupt_completion BEFORE UPDATE OF status ON operations
    WHEN NEW.status='done' BEGIN SELECT RAISE(ABORT,'interrupted completion'); END`);
  await expect(operationDispatcher(f.ctx)()).rejects.toThrow("interrupted completion");
  f.db.exec("DROP TRIGGER interrupt_completion");
  expect(f.repo.operations.get(run)?.status).toBe("ready");
  f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, run]);
  f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), run]);
  await operationDispatcher(f.ctx)();
  expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  expect(f.decision().feedOffers.map(row => row.inboxId)).toEqual([f.ids[0]]);
  const jobs = f.repo.jobs.listJobsByType("torrent_reuse_feed");
  expect(jobs).toHaveLength(1);
  await feedTask(f.ctx, jobs[0]!);
  expect(calls).toBe(1);
  expect(f.repo.crossSeed.receipts().map(row => row.command.releaseId).sort()).toEqual([...f.ids].sort());
}));

test("joint TV routing still checks retained shows with no wanted episodes", () => fixture(async f => {
  publish(f, [f.requested.episodeIds[0]!]);
  enqueueReleaseMatches(forJobCreation(f.repo), f.feedId, "tv", f.ids);
  f.ctx.tvFeedMatcher = async ({ targets }) => {
    expect(targets[0]!.episodes).toEqual([]);
    return [{ targetId: f.requested.targetId, releaseIndexes: [1], reason: "Retained show" }];
  };
  await feedTask(f.ctx, f.repo.jobs.listJobsByType("tv_feed_match")[0]!);
  await feedTask(f.ctx, f.repo.jobs.listJobsByType("torrent_reuse_feed")[0]!);
  expect(f.repo.crossSeed.receipts().map(row => row.command.releaseId)).toEqual([f.ids[1]]);
}));

test("TV feed routes only aired requested missing episodes, persists exact offers/evidence, never starts a search", () => fixture(async f => {
  let calls = 0;
  f.ctx.getSettings = () => { throw new Error("Feed routing must not initialize per-title search services"); };
  f.ctx.tvFeedMatcher = async ({ targets, offers }) => {
    calls++;
    expect(targets).toHaveLength(1);
    expect(targets[0]!.entry.key).toBe("anidb:5373");
    expect(targets[0]!.entry.tvdbId).toBe(79525);
    expect(targets[0]!.episodes.map(e => e.key)).toEqual(["tvdb:101"]);
    expect(targets[0]!.entry.episodes.map(e => e.key)).toEqual(["tvdb:101"]);
    expect(targets[0]!.episodes[0]!.numbering.map(n => [n.scheme, n.episode])).toEqual([["anidb", 1], ["tvdb:aired", 13]]);
    const modelInput = JSON.stringify({ targets, offers });
    expect(modelInput).not.toContain("private-feed-secret");
    expect(modelInput).not.toContain("untrusted-private-description");
    expect(offers[0]!.attributes).toEqual([{ name: "tvdbid", value: "79525" }, { name: "anidbid", value: "5373" }]);
    return [{ targetId: targets[0]!.targetId, releaseIndexes: [1, 0, 0], reason: "Native alias and partial pack may match" }];
  };
  const job = f.job();
  expect(await feedTask(f.ctx, job)).toBe("done");
  expect(calls).toBe(1);
  expect(f.acquisitions()).toHaveLength(1);
  const decision = f.decision();
  expect(decision.feedOffers.map(o => o.inboxId)).toEqual([f.ids[1], f.ids[0]]);
  expect(decision.feedOffers[0]!.url).toContain("private-feed-secret");
  expect(decision.feedEvidence.sourceJobId).toBe(job.id);
  expect(decision.feedEvidence.requestId).toBe(f.requested.requestId);
  expect(decision.feedEvidence.requestedEpisodeIds).toEqual([f.requested.episodeIds[0]!]);
  expect(decision.feedEvidence.episodes[0]!.key).toBe("tvdb:101");
  expect(decision.feedEvidence.releases.map(r => r.feedId)).toEqual([f.feedId, f.feedId]);
  expect(f.receipts()).toHaveLength(2);
  expect(f.receipts().every(r => r.target_kind === "tv" && r.target_id === f.requested.targetId && r.source_job_id === job.id)).toBe(true);
  expect(f.repo.jobs.getJob(f.acquisitions()[0]!.job_id!)!.payload_json).toBe(JSON.stringify({ acquisitionId: f.acquisitions()[0]!.id }));
}));

test("one compatible target unions separate active requests without losing per-request episode ownership", () => fixture(async f => {
  const second = f.repo.tv.request(f.users[1]!.id, f.input, f.settings.movies.qualityPolicy, ["tvdb:102"]);
  let episodeKeys: string[] = [];
  await feedTask(f.ctx, f.job(), async input => {
    expect(input.targets).toHaveLength(1);
    episodeKeys = input.targets[0]!.episodes.map(e => e.key);
    return f.matches(input);
  });
  expect(second.targetId).toBe(f.requested.targetId);
  expect(episodeKeys).toEqual(["tvdb:101", "tvdb:102"]);
  expect(f.acquisitions().map(a => a.request_id).sort()).toEqual([f.requested.requestId, second.requestId].sort());
  const evidence = f.acquisitions().map(a => JSON.parse(a.decision_json!).feedEvidence);
  expect(evidence.find(e => e.requestId === second.requestId).requestedEpisodeIds).toEqual(second.episodeIds);
  expect(f.receipts()).toHaveLength(2); // One receipt per release/target, not per user request.
}));

test("RSS allocates a shared episode once and keeps it for the remaining viewer", () => fixture(async f => {
  const second = f.repo.tv.request(f.users[1]!.id, f.input, f.settings.movies.qualityPolicy, ["tvdb:101"]);
  await feedTask(f.ctx,f.job(),f.matches);
  expect(f.acquisitions()).toHaveLength(1);
  const job = f.acquisitions()[0]!;
  expect(f.decision().feedEvidence.requestedEpisodeIds).toEqual(second.episodeIds);
  expect(f.receipts()).toHaveLength(2);
  const other = job.request_id === second.requestId ? f.requested.requestId : second.requestId;
  withdrawTvRequest(forScreenWithdrawal(f.repo),job.request_id!);
  expect(f.repo.jobs.admit({ kind: "tv", requestId: other, reason: "initial", seasons: true }).all.map(row => storedTvAttempt(f.repo, row))).toMatchObject([{shared:true,acquisition:{id:job.id}}]);
  expect(f.repo.jobs.getJobStatus(job.job_id!)).toBe("queued");
  withdrawTvRequest(forScreenWithdrawal(f.repo),other);
  expect(f.repo.jobs.getJobStatus(job.job_id!)).toBe("cancelled");
}));

test("a partial overlap defers a whole RSS receipt until both episodes can be considered", () => fixture(async f => {
  const both = f.repo.tv.request(f.users[1]!.id,f.input,f.settings.movies.qualityPolicy,["tvdb:101","tvdb:102"]);
  const first = f.repo.jobs.admit({ kind: "tv", requestId: f.requested.requestId, reason: "initial", episodes: [both.episodeIds[0]!] }).primary!.acquisition;
  const resume = await waitOnBusyTarget(f);
  expect(f.acquisitions()).toHaveLength(1);
  f.repo.tv.finishAcquisition(first.key!);
  await resume();
  const dispatched = f.acquisitions().filter(a => a.id !== first.key!);
  const items = dispatched.flatMap(a => JSON.parse(a.decision_json!).feedEvidence.requestedEpisodeIds);
  expect(items.sort()).toEqual([...both.episodeIds].sort());
  expect(f.receipts()).toHaveLength(2);
}));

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

test("default-off season pack hint adds no SQL round trips or catalog hydration for a ready target", () => fixture(async f => {
  publish(f, f.requested.episodeIds);
  const ordinary = f.job();
  const hinted = f.job(f.ingest({ ...release("hinted"), title: "Native release alias S02 WEB" }));
  const query = f.db.query.bind(f.db);
  let reads = 0;
  f.db.query = ((sql: string) => {
    // Count the selector and task, not the scheduler or its lease checks.
    if (currentEffects() && !/\b(?:operations|job_executions|execution_generation)\b/i.test(sql)) reads++;
    return query(sql);
  }) as typeof f.db.query;
  using hydration = spyOn(TvRepo.prototype, "entry").mockImplementation(() => {
    throw new Error("Default-off ready scope must not hydrate the catalog");
  });
  const matcher: TvFeedMatcher = async () => { throw new Error("Default-off ready scope must not match packs"); };
  await feedTask(f.ctx, ordinary, matcher);
  const ordinaryReads = reads;
  reads = 0;
  await feedTask(f.ctx, hinted, matcher);
  expect(hydration).not.toHaveBeenCalled();
  expect(ordinaryReads).toBeGreaterThan(0);
  expect(reads).toBe(ordinaryReads);
  expect(reads).toBeLessThanOrEqual(4);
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

test("retention uses tv-target identity and desired eviction, including eviction after semantic routing", () => fixture(async f => {
  const key = { namespace: "tv-target", id: String(f.requested.targetId) };
  f.repo.retention.evict(key, { expectedRevision: 0, reason: "Explicit user eviction" });
  let calls = 0;
  await feedTask(f.ctx, f.job(), async () => { calls++; return []; });
  expect(calls).toBe(0);
  f.repo.retention.request(key, { expectedRevision: 1, reason: "Wanted again" });
  await feedTask(f.ctx, f.job(), async input => {
    calls++;
    f.repo.retention.evict(key, { expectedRevision: 2, reason: "Evicted while matching" });
    return f.matches(input);
  });
  expect(calls).toBe(1);
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));

test("withdrawal during matching cannot enqueue or consume a receipt", () => fixture(async f => {
  await feedTask(f.ctx, f.job(), async input => {
    f.repo.tv.withdrawRequest(f.requested.requestId);
    return f.matches(input);
  });
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));

test("same-batch replay and a later source job do not overwrite offers or duplicate acquisition/receipts", () => fixture(async f => {
  const job = f.job();
  let calls = 0;
  const matcher: TvFeedMatcher = async input => { calls++; return f.matches(input); };
  await feedTask(f.ctx, job, matcher);
  const first = structuredClone(f.acquisitions());
  await feedTask(f.ctx, job, matcher); // Still queued: replay must not wait for its own dispatch.
  await feedTask(f.ctx, f.job(), matcher);
  expect(f.acquisitions()).toEqual(first);
  expect(f.receipts()).toHaveLength(2);
  expect(calls).toBe(1);
}));

test("scope changes are semantically rechecked before dispatch and retain request-specific evidence", () => fixture(async f => {
  let calls = 0;
  await feedTask(f.ctx, f.job(), async input => {
    calls++;
    if (calls === 1) f.repo.tv.request(f.users[1]!.id, f.input, f.settings.movies.qualityPolicy, ["tvdb:102"]);
    if (calls === 2) expect(input.targets[0]!.episodes.map(e => e.key)).toEqual(["tvdb:101", "tvdb:102"]);
    return f.matches(input);
  });
  expect(calls).toBe(2);
  expect(f.acquisitions()).toHaveLength(2);
}));

test("a transient scope rematch failure defers without consuming the original route", () => fixture(async f => {
  let calls = 0;
  const job = f.job(), started = Date.now();
  await expect(feedTask(f.ctx, job, async input => {
    if (++calls === 2) throw new DOMException("matcher timeout", "TimeoutError");
    f.repo.tv.request(f.users[1]!.id, f.input, f.settings.movies.qualityPolicy, ["tvdb:102"]);
    return f.matches(input);
  })).resolves.toBe("waiting");
  const deadline = f.repo.operations.get(f.repo.jobs.getJobExecution(job.id)!.run_id)!.due_ms;
  expect(deadline).toBeGreaterThanOrEqual(started + 60_000);
  expect(deadline).toBeLessThanOrEqual(Date.now() + 60_000);
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));

test("source-job receipts survive revision changes and prevent replay into a later target state", () => fixture(async f => {
  const job = f.job();
  await feedTask(f.ctx, job, f.matches);
  f.repo.tv.finishAcquisition(f.acquisitions()[0]!.id);
  f.db.query("UPDATE lifecycle_publication_scopes SET revision=revision+1 WHERE id='tv:' || ?").run(f.requested.targetId);
  await feedTask(f.ctx, job, f.matches);
  expect(f.acquisitions()).toHaveLength(1);
  await feedTask(f.ctx, f.job(), f.matches);
  expect(f.acquisitions()).toHaveLength(2);
  expect(new Set(f.receipts().map(r => r.target_revision)).size).toBe(2);
}));

test("provider/matcher failure propagates with retry metadata, not a negative receipt", () => fixture(async f => {
  const failure = new ReleaseIndexerError("Provider temporarily unavailable", 90_000, true);
  const job = f.job();
  try { await feedTask(f.ctx, job, async () => { throw failure; }); throw new Error("expected upstream failure"); }
  catch (error) { expect(error).toBe(failure); }
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
  await feedTask(f.ctx, job, f.matches);
  expect(f.acquisitions()).toHaveLength(1);
}));

test("genuine no-match is distinct from an unavailable semantic matcher", () => fixture(async f => {
  await expect(feedTask(f.ctx, f.job())).rejects.toThrow();
  expect(await feedTask(f.ctx, f.job(), async () => [])).toBe("done");
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));

for (const bad of [
  { targetId: 999999, releaseIndexes: [0], reason: "Unknown target" },
  { targetId: 1, releaseIndexes: [99], reason: "Unknown release" },
  { targetId: 1, releaseIndexes: [-1], reason: "Negative index" },
  { targetId: 1, releaseIndexes: [0], reason: "Injected release", url: "https://attacker.invalid" },
]) test(`invalid matcher output is atomic: ${bad.reason}`, () => fixture(async f => {
  await expect(feedTask(f.ctx, f.job(), async () => [
    { targetId: f.requested.targetId, releaseIndexes: [0], reason: "Valid first match" }, bad,
  ])).rejects.toThrow();
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));

test("mutating matcher projections cannot change server-owned offers or request identity", () => fixture(async f => {
  await feedTask(f.ctx, f.job(), async input => {
    const match = await f.matches(input);
    input.targets[0]!.entry.key = "anidb:999";
    input.targets[0]!.episodes[0]!.key = "tvdb:999";
    Object.assign(input.offers[0]!, { title: "Changed", key: "attacker", url: "https://attacker.invalid", inboxId: 999 });
    return match;
  });
  expect(f.decision().feedEvidence.entryKey).toBe("anidb:5373");
  expect(f.decision().feedEvidence.episodes[0]!.key).toBe("tvdb:101");
  expect(f.decision().feedOffers[0]!.url).not.toContain("attacker");
  expect(f.decision().feedOffers[0]!.key).not.toBe("attacker");
}));

test("receipt insertion failure rolls back acquisition, immutable evidence, job and outbox atomically", () => fixture(async f => {
  const job = f.job();
  const before = f.repo.jobs.listJobsByType("tv_acquire").length;
  f.db.exec("CREATE TRIGGER reject_tv_receipt BEFORE INSERT ON release_considerations BEGIN SELECT RAISE(ABORT,'receipt fault'); END");
  await expect(feedTask(f.ctx, job, f.matches)).rejects.toThrow("receipt fault");
  expect(f.acquisitions()).toEqual([]);
  expect(f.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(before);
  expect(f.receipts()).toEqual([]);
  f.db.exec("DROP TRIGGER reject_tv_receipt");
  await feedTask(f.ctx, job, f.matches);
  expect(f.acquisitions()).toHaveLength(1);
}));

test("busy targets defer without receipts, then dispatch after durable waiting", () => fixture(async f => {
  const active = f.repo.jobs.admit({ kind: "tv", requestId: f.requested.requestId, reason: "initial" }).primary!.acquisition;
  const resume = await waitOnBusyTarget(f);
  f.repo.tv.finishAcquisition(active.key!);
  await resume();
  expect(f.acquisitions()).toHaveLength(2);
  expect(f.receipts()).toHaveLength(2);
}));

test("a TV title may narrow routing on any explicit numbering, not prove episode identity", () => {
  const episodes = catalog().episodes.map((ep,i) => ({...ep,id:i+1}));
  expect(plausibleEpisodes("Alias S01E01",episodes)).toEqual(new Set([1]));
  expect(plausibleEpisodes("Alias S02E13",episodes)).toEqual(new Set([1]));
  for (const name of ["S02E13-E14","S02E13E14","S02E13 + S01E02","S02E13 + 14","S02E13 & E14",
    "S02E13,E14","S02E13 and 14","Season 1-2","S04E99","vol. 3"])
    expect(plausibleEpisodes(name,episodes)).toBeNull();
});

test("feed dispatch reaches later seasons and batches before consuming receipts", () => fixture(async f => {
  f.repo.tv.withdrawRequest(f.requested.requestId);
  const entry = catalog("tvdb:900", 900);
  entry.tvdbId = 900;
  const template = entry.episodes[0]!;
  entry.episodes = Array.from({length:66}, (_,i) => ({...template,key:`tvdb:${901+i}`,
    numbering:[{...template.numbering[0]!, season:i<65 ? 1 : 2, episode:i<65 ? i+1 : 1}]}));
  const request = f.repo.tv.request(f.users[0]!.id,entry,f.settings.movies.qualityPolicy,entry.episodes.map(e => e.key));
  const inbox = f.ingest(release("S02E01"),release("S01E65"),release("S01"),release("unknown"));
  const job = f.job(inbox);
  await feedTask(f.ctx,job,f.matches);
  const scopes = () => f.repo.tv.acquisitions(request.targetId).map(a => {
    const { batchEpisodeIds,feedOffers } = JSON.parse(a.decision_json!);
    return { ids:batchEpisodeIds, titles:feedOffers.map((offer:ReleaseOffer) => offer.title).sort() };
  }).sort((a,b) => a.ids[0]-b.ids[0]);
  const titles = (...ids:string[]) => ids.map(id => release(id).title).sort();
  expect(scopes()).toEqual([
    {ids:request.episodeIds.slice(0,64),titles:titles("S01","unknown")},
    {ids:request.episodeIds.slice(64,65),titles:titles("S01","S01E65","unknown")},
    {ids:request.episodeIds.slice(65),titles:titles("S02E01","unknown")},
  ]);
  expect(f.receipts()).toHaveLength(4);
  await feedTask(f.ctx,job,f.matches);
  expect(scopes()).toHaveLength(3);
  expect(f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", seasons: true }).all.every(q => q.shared)).toBe(true);
}));

for (const manualFirst of [false, true]) {
  test(`RSS and manual search share only overlapping TV episodes (${manualFirst ? "manual" : "RSS"} first)`, () => fixture(async f => {
    f.repo.tv.withdrawRequest(f.requested.requestId);
    const entry = catalog("tvdb:900", 900);
    entry.tvdbId = 900;
    const template = entry.episodes[0]!;
    entry.episodes = Array.from({ length: 65 }, (_, i) => ({ ...template, key: `tvdb:${901 + i}`, title: `Episode ${i + 1}`,
      numbering: [{ ...template.numbering[0]!, season: i < 64 ? 1 : 2, episode: i < 64 ? i + 1 : 1 }] }));
    const request = f.repo.tv.request(f.users[0]!.id, entry, f.settings.movies.qualityPolicy, entry.episodes.map(ep => ep.key));
    const scope = (a: { decision_json: string | null }) => JSON.parse(a.decision_json!).batchEpisodeIds as number[];
    if (manualFirst) f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "recovery", episodes: [request.episodeIds[64]!] });
    await feedTask(f.ctx, f.job(f.ingest(release("S01E02"),release("S01"))), f.matches);
    const rss = f.repo.tv.acquisitions(request.targetId).find(a => JSON.parse(a.decision_json!).feedOffers)!;
    expect(scope(rss)).toEqual(request.episodeIds.slice(0, 64));
    expect(f.receipts()).toHaveLength(2);
    const manual = f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "recovery", seasons: true }).all.map(row => storedTvAttempt(f.repo, row));
    expect(manual.find(work => work.acquisition.id === rss.id)?.shared).toBe(true);
    const other = manual.find(work => work.acquisition.id !== rss.id)!;
    expect(scope(other.acquisition)).toEqual(request.episodeIds.slice(64));
    expect(other.shared).toBe(manualFirst);
    expect(f.repo.tv.acquisitions(request.targetId)).toHaveLength(2);
  }));
}

test("execution ownership loss after semantic work prevents dispatch and receipts", () => fixture(async f => {
  await expect(feedTask(f.ctx, f.job(), async input => {
    expireCurrentLease(f.repo);
    return f.matches(input);
  })).rejects.toThrow("Operation lost exclusive ownership");
  expect(f.acquisitions()).toEqual([]);
  expect(f.receipts()).toEqual([]);
}));

test("all bounded target batches must succeed before any dispatch; successful durable matcher work replays", () => fixture(async f => {
  for (let i = 1; i <= 100; i++) {
    const entry = catalog(`anidb:${10_000 + i}`, 10_000 + i * 10);
    f.repo.tv.request(f.users[0]!.id, entry, f.settings.movies.qualityPolicy, [entry.episodes[0]!.key]);
  }
  const job = f.job();
  let calls = 0, fail = true;
  const matcher: TvFeedMatcher = async input => {
    calls++;
    expect(input.targets.length).toBeLessThanOrEqual(100);
    if (input.targets.length === 1 && fail) throw new ReleaseIndexerError("retryable semantic/provider failure", 10_000);
    return f.matches(input);
  };
  f.ctx.tvFeedMatcher = matcher;
  const run = f.repo.jobs.getJobExecution(job.id)!.run_id;
  await expect(operationDispatcher(f.ctx)()).rejects.toThrow("retryable");
  expect(f.repo.operations.get(run)?.status).toBe("ready");
  expect(calls).toBe(2);
  expect(f.repo.jobs.listJobsByType("tv_acquire")).toEqual([]);
  expect(f.receipts()).toEqual([]);
  fail = false;
  f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), run]);
  await operationDispatcher(f.ctx)();
  expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  expect(calls).toBe(3);
  expect(f.repo.jobs.listJobsByType("tv_acquire")).toHaveLength(101);
}));

test("TV feed refresh uses current provider URL but rejects identity drift or cross-domain rows", () => fixture(async f => {
  await feedTask(f.ctx, f.job(), f.matches);
  const original = f.decision().feedOffers[0]!;
  const changedUrl = { ...release("one"), url: "https://private.invalid/renewed?apikey=new-secret" };
  expect(f.ingest(changedUrl)).toEqual([]);
  const fresh = refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", original);
  expect(fresh.key).toBe(original.key);
  expect(fresh.url).toBe(changedUrl.url);
  expect(f.decision().feedOffers[0]!.url).toBe(original.url);
  f.db.query("UPDATE release_inbox SET payload_json=? WHERE id=?").run(JSON.stringify({ ...changedUrl, title: "Different release identity" }), original.inboxId!);
  expect(() => refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", original)).toThrow("immutable identity");
  f.db.query("UPDATE release_inbox SET payload_json=? WHERE id=?").run(JSON.stringify(release("one", "movie")), original.inboxId!);
  expect(() => refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", original)).toThrow("missing from the inbox");
  expect(() => refreshFeedOffer(forRefreshFeedOffer(f.repo), "tv", { ...original, inboxId: 999999 })).toThrow("missing");
}));

test("invalid/cross-domain inbox batches fail before semantic routing", () => fixture(async f => {
  const movieIds = f.ingest(release("movie", "movie"));
  let calls = 0;
  const matcher: TvFeedMatcher = async () => { calls++; return []; };
  await expect(feedTask(f.ctx, f.job([999999]), matcher)).rejects.toThrow("missing");
  await expect(feedTask(f.ctx, f.job([...f.ids, ...movieIds]), matcher)).rejects.toThrow("Not a TV feed");
  await expect(feedTask(f.ctx, f.repo.jobs.createJob({ type: "tv_feed_match", payload: { releaseIds: f.ids, offers: [] } }), matcher)).rejects.toThrow();
  await expect(feedTask(f.ctx, f.job(Array.from({ length: 101 }, () => f.ids[0]!)), matcher)).rejects.toThrow();
  expect(calls).toBe(0);
}));
