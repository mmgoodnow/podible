import { forMovieAdmission, forTvAdmission } from "../fixtures/inputs";
import { expireCurrentLease, feedTask, type FeedHost } from "../fixtures/feed-worker";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { RecentWorkMatches } from "../../src/media/feed-identity";
import { matchRetainedItem } from "../../src/media/reuse-matching";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { APIError, APIUserAbortError } from "openai";
import { LostLease } from "../../src/runtime/lease";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixtureMovie, fixtureFacts } from "../fixtures/movie-services";

const unavailable = () => new APIError(503, { message: "SECRET_PROVIDER_BODY" }, undefined, new Headers());

async function fixture(beforeMatch: () => void = () => {}, media: "movie" | "tv" | "ebook" = "ebook") {
  const root = await mkdtemp(path.join(os.tmpdir(), "reuse-feed-retry-"));
  const db = new Database(path.join(root, "app.sqlite")); initializeApplication(db);
  const repo = testStores(db); repo.settings.ensureSettings();
  const book = repo.catalog.createBook({ title: "Retained work", author: "Fixture Author" });
  const manifestation = repo.assets.addManifestation({ bookId: book.id, kind: "ebook" });
  repo.assets.addAsset({ bookId: book.id, manifestationId: manifestation.id, kind: "single", mime: "application/epub+zip", totalSize: 8,
    files: [{ path: "/fixture/book.epub", size: 8, start: 0, end: 8, durationMs: 0 }] });
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "fixture", username: "fixture", isAdmin: true });
  const id = randomUUID(), file = { id, relativePath: `files/${id.slice(0, 2)}/${id}.mkv`, sizeBytes: 8, probe: {} };
  if (media === "movie") {
    const request = repo.movies.request(user.id, fixtureMovie, repo.settings.ensureSettings().movies.qualityPolicy);
    const acquisition = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
    const version = repo.movies.recordVersion(acquisition.id, fixtureFacts(), [file]);
    publishFixtureMovie(repo.movies, request.targetId, version, repo.movies.target(request.targetId)!.revision);
    repo.movies.finishAcquisition(acquisition.id);
  } else if (media === "tv") {
    const request = repo.tv.request(user.id, { key: "tvdb:123", tvdbId: 123, tmdbId: null, title: "Fixture TV", year: 2020,
      aliases: [], anime: false, relations: [], episodes: [{ key: "tvdb:1234", title: "Pilot", airDate: "2020-01-01", runtimeMinutes: 24,
        numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: 1 }] }] }, repo.settings.ensureSettings().movies.qualityPolicy, ["tvdb:1234"]);
    const acquisition = queueTvAcquisition(forTvAdmission(repo), request.requestId, "initial").acquisition;
    const version = repo.tv.recordVersion(acquisition.id, { identityVerified: true }, [{ ...file, episodeIds: request.episodeIds }]);
    const revision = repo.tv.target(request.targetId)!.revision;
    repo.tv.stagePublication(request.targetId, version, revision);
    repo.tv.promotePublication(request.targetId, version, revision, {
      verified: request.episodeIds.map(id => "tv:" + request.targetId + ":" + id)
    });
    repo.tv.clearPublication(request.targetId, version); repo.tv.finishAcquisition(acquisition.id);
  }
  const now = new Date().toISOString();
  repo.releaseInbox.ensureFeed("fixture", "Fixture", media, now);
  const releaseIds = repo.releaseInbox.ingest("fixture", [{ title: book.title, provider: "Fixture", mediaType: media,
    guid: "candidate", url: "https://fixture.invalid/book", infoHash: null, sizeBytes: 8, seeders: 1, leechers: 0, raw: {} }], now);
  const job = repo.jobs.createJob({ type: "torrent_reuse_feed", payload: { releaseIds }, maxAttempts: 3 });
  const ctx: FeedHost = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {}, bookFeedMatcher: async ({ targets }) => {
    beforeMatch();
    return targets.map(target => ({ bookId: target.bookId, media: target.media, releaseIndexes: [0], reason: "Same work" }));
  }, movieFeedMatcher: async ({ targets }) => {
    beforeMatch(); return targets.map(target => ({ targetId: target.targetId, releaseIndexes: [0], reason: "Same work" }));
  }, tvFeedMatcher: async ({ targets }) => {
    beforeMatch(); return targets.map(target => ({ targetId: target.targetId, releaseIndexes: [0], reason: "Same work" }));
  } };
  return { root, db, repo, ctx, job, releaseIds, book,
    async close() { db.close(); await rm(root, { recursive: true, force: true }); } };
}

test("reuse matcher outages outlive the job retry budget, back off durably, and queue once", async () => {
  let calls = 0;
  const f = await fixture(() => { if (++calls <= 8) throw calls === 3 ? new APIUserAbortError() : unavailable(); });
  try {
    const run = f.repo.jobs.getJobExecution(f.job.id)!.run_id;
    for (let attempt = 1; attempt <= 8; attempt++) {
      const started = Date.now();
      await operationDispatcher(f.ctx)();
      const row = f.repo.operations.get(run)!;
      expect(row.status).toBe("waiting");
      expect(row.due_ms).toBeGreaterThanOrEqual(started + 60_000);
      expect(row.state_json).not.toContain("SECRET_PROVIDER_BODY");
      expect(calls).toBe(attempt);
      expect(f.repo.crossSeed.receipts()).toHaveLength(0);
      f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), run]);
    }
    await operationDispatcher(f.ctx)();
    expect(f.repo.jobs.getJobStatus(f.job.id)).toBe("succeeded");
    expect(calls).toBe(9);
    expect(f.repo.crossSeed.receipts()).toHaveLength(1);
    expect(f.repo.crossSeed.receipts()[0]!.command.releaseId).toBe(f.releaseIds[0]);
  } finally { await f.close(); }
});

for (const media of ["movie", "tv", "ebook"] as const) test(media + ": backfill reuses RSS work identity, not its batch positions", async () => {
  let calls = 0;
  const f = await fixture(() => { calls++; }, media);
  try {
    const ctx = { ...f.ctx, recentWorkMatches: new RecentWorkMatches() };
    await feedTask(ctx, f.job);
    const scope = f.repo.crossSeed.receipts()[0]!.command.scope;
    const [entry] = f.repo.releaseInbox.entries(f.releaseIds);
    const rotated = { ...entry!, result: { ...entry!.result, url: "https://fixture.invalid/new" } };
    const check = (...entries: typeof rotated[]) => matchRetainedItem({
      identify: ctx.recentWorkMatches.identify.bind(ctx.recentWorkMatches),
      book: id => {
        const {title, author, language} = f.repo.catalog.getBookRow(id)!;
        return {title, author, language};
      },
      movie: id => f.repo.movies.movie(f.repo.movies.target(id)!.movie_id)!,
      series: id => f.repo.tv.entry(f.repo.tv.target(id)!.entry_id)!,
      matchBooks: ctx.bookFeedMatcher!, matchSeries: ctx.tvFeedMatcher!, matchMovies: ctx.movieFeedMatcher!,
    }, scope, entries);
    expect(await check(rotated)).toEqual([0]);
    expect(calls).toBe(1);
    const other = { ...rotated, id: 600, result: { ...rotated.result, title: "Another release" } };
    const third = { ...other, id: 601 };
    expect(await check(other, rotated, third)).toEqual([0, 1]);
    expect(await check(third, rotated, other)).toEqual([1, 2]);
    expect(calls).toBe(2);
    expect(await check({ ...rotated, result: { ...rotated.result, sizeBytes: 77 } })).toEqual([0]);
    expect(calls).toBe(3);
    expect(f.repo.crossSeed.receipts()).toHaveLength(1);
  } finally { await f.close(); }
});

for (const change of ["url", "release", "catalog"] as const) test(`shared negative survives replay and invalidates on identity changes: ${change}`, async () => {
  const f = await fixture();
  try {
    const settings = f.repo.settings.ensureSettings();
    settings.agents.apiKey = "fixture";
    f.repo.settings.updateSettings(settings);
    const job = f.repo.jobs.createJob({ type: "book_feed_match", payload: { releaseIds: f.releaseIds, shareIdentity: 1 } });
    let attempts = 0;
    f.ctx.bookFeedMatcher = async () => {
      if (++attempts === 1) throw unavailable();
      return [];
    };
    const run = f.repo.jobs.getJobExecution(job.id)!.run_id;
    f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, run]);
    await operationDispatcher(f.ctx)();
    expect(f.repo.operations.get(run)?.status).toBe("waiting");
    expect(f.repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
    f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), run]);
    f.db.exec(`CREATE TRIGGER interrupt_completion BEFORE UPDATE OF status ON operations
      WHEN NEW.status='done' BEGIN SELECT RAISE(ABORT,'interrupted completion'); END`);
    await expect(operationDispatcher(f.ctx)()).rejects.toThrow("interrupted completion");
    f.db.exec("DROP TRIGGER interrupt_completion");
    expect(f.repo.operations.get(run)?.status).toBe("ready");
    f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, run]);
    f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), run]);
    await operationDispatcher(f.ctx)();
    expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
    expect(attempts).toBe(2);
    const jobs = f.repo.jobs.listJobsByType("torrent_reuse_feed").filter(j => j.id !== f.job.id);
    expect(jobs).toHaveLength(1);
    expect(jobs[0]!.payload_json).not.toContain("SECRET_PROVIDER_BODY");
    expect(jobs[0]!.payload_json).not.toContain("fixture.invalid");
    if (change === "catalog") f.repo.catalog.updateBookMetadata(f.book.id, { language: "de" });
    else {
      const entry = f.repo.releaseInbox.entries(f.releaseIds)[0]!;
      const result = { ...entry.result, url: "https://fixture.invalid/rotated" };
      if (change === "release") result.raw = { attr: [{ name: "isbn", value: "changed" }] };
      expect(f.repo.releaseInbox.ingest(entry.feed_id, [result], new Date().toISOString())).toEqual([]);
    }
    let rematches = 0;
    await feedTask({ ...f.ctx, bookFeedMatcher: async ({ targets }) => {
      rematches++;
      return targets.map(target => ({ bookId: target.bookId, media: target.media, releaseIndexes: [0], reason: "Same work" }));
    } }, jobs[0]!);
    expect(rematches).toBe(change === "url" ? 0 : 1);
    expect(f.repo.crossSeed.receipts()).toHaveLength(rematches);
  } finally { await f.close(); }
});

test("repeated discovery uses the same registration receipt and job", async () => {
  const f = await fixture();
  try {
    const ctx = f.ctx;
    await feedTask(ctx, f.job);
    const receipt = f.repo.crossSeed.receipts()[0]!;
    await feedTask(ctx, f.job);
    expect(f.repo.crossSeed.receipts()).toEqual([receipt]);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1);
  } finally { await f.close(); }
});

test("permanent failures, run controls, and lost ownership never become provider cooldowns", async () => {
  for (const error of [new APIError(401, {}, "Not authorized", new Headers()), new Error("Invalid matcher output"),
    new LostLease("fixture"), new LostLease("fixture")]) {
    const f = await fixture(() => { throw error; });
    try {
      await expect(feedTask(f.ctx, f.job)).rejects.toBe(error);
      expect(f.repo.crossSeed.receipts()).toEqual([]);
    } finally { await f.close(); }
  }
  const f = await fixture(() => { throw new APIUserAbortError(); });
  try {
    await expect(feedTask({ ...f.ctx, bookFeedMatcher: async input => {
      expireCurrentLease(f.repo);
      return f.ctx.bookFeedMatcher!(input);
    } }, f.job)).rejects.toBeInstanceOf(LostLease);
    expect(f.repo.crossSeed.receipts()).toEqual([]);
    // The real handler turn translates a transient provider error into a suspension.
    const match = f.ctx.bookFeedMatcher!;
    let failure: unknown;
    f.ctx.bookFeedMatcher = async input => {
      try { return await match(input); }
      catch (error) { failure = error; throw error; }
    };
    await expect(feedTask(f.ctx, f.job)).resolves.toBe("waiting");
    expect(failure).toBeInstanceOf(APIUserAbortError);
    expect(f.repo.crossSeed.receipts()).toEqual([]);
  } finally { await f.close(); }
});

for (const media of ["movie", "tv", "ebook"] as const) test(`${media} SQLite restart resumes a persisted cooldown without replaying failures or duplicating dispatch`, async () => {
  let calls = 0;
  const f = await fixture(() => { if (++calls <= 4) throw calls === 3 ? new APIUserAbortError() : unavailable(); }, media);
  try {
    const run = f.repo.jobs.getJobExecution(f.job.id)!.run_id;
    f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, run]);
    await operationDispatcher(f.ctx)();
    expect(f.repo.operations.get(run)?.status).toBe("waiting");
    expect(f.repo.jobs.getJobStatus(f.job.id)).toBe("queued");
    expect(calls).toBe(1);
    const db = new Database(f.db.filename);
    try {
      const repo = testStores(db);
      const resume = operationDispatcher({ ...f.ctx, db: repo.db, getSettings: () => repo.settings.ensureSettings() });
      for (let attempt = 1; attempt <= 4; attempt++) {
        expect(repo.operations.get(run)?.state_json).not.toContain("SECRET_PROVIDER_BODY");
        expect(repo.operations.get(run)?.status).toBe("waiting");
        db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), run]);
        await resume();
      }
      expect(repo.jobs.getJobStatus(f.job.id)).toBe("succeeded");
      expect(repo.jobs.getJobExecution(f.job.id)?.run_id).toBe(run);
      expect(calls).toBe(5);
      expect(repo.crossSeed.receipts()).toHaveLength(1);
      expect(repo.operations.get(run)?.status).toBe("done");
    } finally { db.close(); }
  } finally { await f.close(); }
}, 15_000);

test.each(["movie", "tv", "ebook"] as const)("a retry reuses %s identity but checks changed release evidence", async media => {
  let calls = 0;
  const f = await fixture(() => { calls++; }, media);
  try {
    const id = f.repo.jobs.getJobExecution(f.job.id)!.run_id;
    f.db.exec(`CREATE TRIGGER interrupt_reuse BEFORE UPDATE OF status ON operations
      WHEN NEW.status='done' BEGIN SELECT RAISE(ABORT,'interrupted reuse'); END`);
    const interrupt = async () => {
      f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, id]);
      f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now(), id]);
      await expect(operationDispatcher(f.ctx)()).rejects.toThrow("interrupted reuse");
      expect(f.repo.operations.get(id)?.state_json).not.toContain("fixture.invalid");
    };
    await interrupt();
    await interrupt();
    expect(calls).toBe(1);
    const entry = f.repo.releaseInbox.entries(f.releaseIds)[0]!;
    const result = { ...entry.result, url: "https://fixture.invalid/rotated" };
    f.repo.releaseInbox.ingest(entry.feed_id, [result], new Date().toISOString());
    await interrupt();
    expect(calls).toBe(1);
    f.repo.releaseInbox.ingest(entry.feed_id, [{ ...result, raw: { attr: [{ name: "year", value: "2021" }] } }],
      new Date().toISOString());
    f.db.exec("DROP TRIGGER interrupt_reuse");
    expect(f.repo.jobs.getJobStatus(f.job.id)).toBe("failed");
    f.repo.jobs.retryJob(f.job.id);
    f.db.run("UPDATE operations SET due_ms=? WHERE id<>?", [Date.now() + 120_000, id]);
    await operationDispatcher(f.ctx)();
    expect(f.repo.jobs.getJobStatus(f.job.id)).toBe("succeeded");
    expect(calls).toBe(2);
    expect(f.repo.crossSeed.receipts()).toHaveLength(1);
    expect(f.repo.jobs.listJobsByType("torrent_reuse")).toHaveLength(1);
  } finally { await f.close(); }
});
