import { rpcContext, rpcToken } from "../fixtures/rpc";
import { Database } from "bun:sqlite";
import { mkdtempDisposableSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, spyOn, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { albumClients } from "../fixtures/album";
import * as binding from "../../src/worker/binding";
import { READABLE_JOB_TYPES } from "../../src/job-types";
import { isMachine, serviceKinds, servicePolicy } from "../../src/service-operations";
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
  for (const type of serviceKinds) {
    expect(jobTypeSchema.parse(type)).toBe(type);
    repo.jobs.schedule({ type });
  }
  for (const type of READABLE_JOB_TYPES) {
    expect(jobTypeSchema.parse(type)).toBe(type);
    if (!serviceKinds.some(kind => kind === type))
      expect(() => repo.jobs.schedule({ type: type as never })).toThrow();
  }
  const all = await ctx().execute(jobsRouter.routes.list, { limit: 100 });
  expect(all.jobs.map((job) => job.type).sort()).toEqual([...serviceKinds].sort());
  for (const type of serviceKinds) {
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
  const host = { db: repo.db, getSettings: () => repo.settings.ensureSettings() };
  const installed = () => registrations.mock.results.map(result => {
    if (result.type !== "return") throw Error("Worker binding failed");
    expect(typeof result.value.select).toBe("function");
    return result.value.kind;
  });
  operationDispatcher(host);
  const production = installed();
  expect(production.sort()).toEqual([...serviceKinds].sort());
  registrations.mockClear();
  const job = repo.jobs.schedule({ type: "metadata_hydration" });
  expect(await operationDispatcher({ ...host, itemServices: services })()).toBe(true);
  expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  const kinds = installed();
  expect(kinds.sort()).toEqual([...serviceKinds].sort());
  for (const [, operation, select] of registrations.mock.calls) {
    expect(typeof operation).toBe("function");
    expect(typeof select).toBe("function");
  }
  expect(kinds.filter(isMachine)).toEqual(["chapter_analysis", "torrent_reuse_backfill"]);
  const periodic = new Set<string>();
  for (const type of serviceKinds) {
    const policy = servicePolicy[type];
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
});
