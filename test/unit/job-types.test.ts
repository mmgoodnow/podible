import { forBookAdmission, forMovieAdmission, forTvAdmission } from "../fixtures/inputs";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { Database } from "bun:sqlite";
import { mkdtempDisposableSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, spyOn, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { admitBookFormats } from "../../src/library/service";
import { queueMovieAcquisition } from "../../src/movies/service";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { albumClients } from "../fixtures/album";
import { linkedFamilies } from "../../src/media/formats";
import * as binding from "../../src/worker/binding";
import { isMachineJob, JOB_TYPES, jobPolicy } from "../../src/job-types";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { jobTypeSchema } from "../../src/rpc/schemas";
import { jobsRouter } from "../../src/rpc/jobs-router";

test("every execution job type is accepted and visible through the admin jobs API", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "job-types", username: "admin", isAdmin: true });
  const token = rpcToken(repo, admin.id);
  const ctx = () => rpcContext(repo, token);
  for (const type of JOB_TYPES) {
    expect(jobTypeSchema.parse(type)).toBe(type);
    if (type === "item_lifecycle") {
      repo.itemJobs.request(admin.id, "album", {
        workId: "album:1", items: [{ id: "track:1", format: "album-track", policyKey: "standard" }],
      });
    } else if (type === "movie_acquire") {
      const movie = repo.movies.request(admin.id, fixtureMovie, repo.settings.ensureSettings().movies.qualityPolicy);
      queueMovieAcquisition(forMovieAdmission(repo), movie.targetId, "initial");
    } else if (type === "tv_acquire") {
      const tv = repo.tv.request(admin.id, fixtureTvEntry(), {}, ["tvdb:7001"]);
      queueTvAcquisition(forTvAdmission(repo), tv.requestId, "initial", tv.episodeIds);
    } else if (type === "acquire") {
      const book = repo.catalog.createBook({ title: "Fixture", author: "Writer", addedByUserId: admin.id });
      admitBookFormats(forBookAdmission(repo), book.id, ["audio"]);
    } else {
      repo.jobs.createJob({ type });
    }
  }
  const all = await ctx().execute(jobsRouter.routes.list, { limit: 100 });
  expect(all.jobs.map((job) => job.type).sort()).toEqual([...JOB_TYPES].sort());
  for (const type of JOB_TYPES) {
    const result = await ctx().execute(jobsRouter.routes.list, { type });
    expect(result.jobs).toHaveLength(1);
    expect(result.jobs[0]!.type).toBe(type);
  }
});

test("job definitions have handlers, real limits and unambiguous periodic keys", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  using root = mkdtempDisposableSync(join(tmpdir(), "worker-bindings-"));
  const { services } = albumClients(root.path);
  using registrations = spyOn(binding, "bind");
  using selected = spyOn(binding, "bindSelected");
  const host = { db: repo.db, getSettings: () => repo.settings.ensureSettings() };
  const installed = () => selected.mock.results.map(result => {
    if (result.type !== "return") throw Error("Worker binding failed");
    expect(typeof result.value.select).toBe("function");
    return result.value.kind;
  });
  operationDispatcher(host);
  const production = installed();
  for (const { jobs } of linkedFamilies.descriptors)
    expect(production).toEqual(expect.arrayContaining([jobs.acquire, jobs.feed]));
  for (const { jobs } of services.registrations)
    if (!linkedFamilies.descriptors.some(entry => entry.jobs.acquire === jobs.acquire))
      expect(production).not.toContain(jobs.acquire);
  registrations.mockClear();
  selected.mockClear();
  const job = repo.jobs.createJob({ type: "metadata_hydration" });
  expect(await operationDispatcher({ ...host, itemServices: services })()).toBe(true);
  expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  const kinds = installed();
  expect(kinds.sort()).toEqual([...JOB_TYPES].sort());
  const direct = new Set(registrations.mock.calls.map(([kind]) => kind));
  const dynamic = kinds.filter(kind => !direct.has(kind));
  expect(dynamic.sort()).toEqual([...new Set(services.registrations.flatMap(({ jobs }) => [jobs.acquire, jobs.feed]))].sort());
  for (const [, select] of selected.mock.calls) expect(typeof select).toBe("function");
  for (const [, operation, select] of registrations.mock.calls) {
    expect(typeof operation).toBe("function");
    expect(typeof select).toBe("function");
  }
  expect(kinds.filter(isMachineJob)).toEqual(["acquire", "chapter_analysis", "import", "item_lifecycle",
    "movie_acquire", "torrent_reuse", "torrent_reuse_backfill", "tv_acquire"]);
  const periodic = new Set<string>();
  for (const type of JOB_TYPES) {
    const policy = jobPolicy[type];
    expect(policy.stage).toMatch(/^[a-z-]+$/);
    if (policy.expireRoutineSuccess) {
      expect(policy.periodic?.length).toBeGreaterThan(0);
      expect(policy.stage).toBe("sync");
    }
    if (policy.mode === "maintenance") expect(["exclusive", "stewardship"]).toContain(policy.resource);
    expect(policy.concurrency).toBeGreaterThan(0);
    expect(policy.attempts).toBeGreaterThan(0);
    for (const key of policy.periodic ?? []) {
      expect(periodic.has(key)).toBe(false);
      periodic.add(key);
    }
  }
  expect(JOB_TYPES.filter(type => jobPolicy[type].completionEvents).sort()).toEqual(["acquire", "item_lifecycle", "movie_acquire", "torrent_reuse", "tv_acquire"]);
});
