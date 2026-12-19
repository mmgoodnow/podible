import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { handlers } from "../../src/worker/dispatcher";
import { isMachineJob, JOB_TYPES, jobPolicy } from "../../src/job-types";
import { machineHandlers } from "../../src/worker/operation-dispatcher";
import { jobTypeSchema } from "../../src/rpc/schemas";
import { jobsRouter } from "../../src/rpc/jobs-router";
import { executeMethod } from "../../src/rpc/framework";

test("every execution job type is accepted and visible through the admin jobs API", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "job-types", username: "admin", isAdmin: true });
  const session = repo.identity.createSession(admin.id, "job-types-session");
  const ctx = { repo, session, startTime: Date.now(), request: new Request("http://localhost/rpc") };
  for (const type of JOB_TYPES) {
    expect(jobTypeSchema.parse(type)).toBe(type);
    repo.createJob({ type });
  }
  const all = await executeMethod(jobsRouter.routes.list, ctx, { limit: 100 });
  expect(all.jobs.map((job) => job.type).sort()).toEqual([...JOB_TYPES].sort());
  for (const type of JOB_TYPES) {
    const result = await executeMethod(jobsRouter.routes.list, ctx, { type });
    expect(result.jobs).toHaveLength(1);
    expect(result.jobs[0]!.type).toBe(type);
  }
});

test("job definitions have handlers, real limits and unambiguous periodic keys", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const machines = machineHandlers({repo,getSettings:() => repo.ensureSettings()});
  expect(Object.keys(machines).sort()).toEqual(JOB_TYPES.filter(isMachineJob).sort());
  expect(Object.keys({...handlers,...machines}).sort()).toEqual([...JOB_TYPES].sort());
  expect(Object.keys(machines).filter(kind => Object.hasOwn(handlers,kind))).toEqual([]);
  const periodic = new Set<string>();
  for (const type of JOB_TYPES) {
    const policy = jobPolicy[type];
    expect(typeof (isMachineJob(type) ? machines[type] : handlers[type])).toBe("function");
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
  expect(JOB_TYPES.filter(type => jobPolicy[type].completionEvents).sort()).toEqual(["acquire", "download", "item_lifecycle", "movie_acquire", "torrent_reuse", "tv_acquire"]);
});
