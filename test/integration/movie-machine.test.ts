import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { z } from "zod";
import { runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { scheduler } from "../fixtures/movie-machine/scheduler";

const state = z.object({ stage: z.enum(["start", "waiting", "done"]) });
type State = z.infer<typeof state>;
function setup(db: Database, advance: Parameters<typeof scheduler<State>>[2]["advance"]) {
  runMigrations(db);
  const repo = new BooksRepo(db);
  const worker = scheduler<State>(db, repo, {
    initial: { stage: "start" },
    decode: (s) => state.parse(s),
    leaseMs: 30000,
    advance,
    checkpoint: async () => {},
  });
  const job = repo.createJob({ type: "movie_reconcile", maxAttempts: 1 });
  return { worker, job, repo };
}

test("pilot renews a lease while a parallel stage is still working", async () => {
  using db = new Database(":memory:");
  runMigrations(db);
  const repo = new BooksRepo(db);
  const worker = scheduler<State>(db, repo, {
    initial: { stage: "start" },
    decode: (s) => state.parse(s),
    leaseMs: 300,
    renewLease: true,
    checkpoint: async () => {},
    advance: async () => {
      await Bun.sleep(500);
      return { commit: () => ({ stage: "done" }) };
    },
  });
  const job = repo.createJob({ type: "movie_reconcile", maxAttempts: 1 });
  const running = worker.tick();
  await Bun.sleep(375);
  expect(await worker.tick()).toBe(false);
  await running;
  expect(repo.getJobStatus(job.id)).toBe("succeeded");
});

test("pilot rolls back domain writes if advancing fails, then retries the same stage", async () => {
  using db = new Database(":memory:");
  let attempts = 0;
  const { worker, repo, job } = setup(db, async (_, s, scoped) => ({
    commit() {
      scoped.setJsonState("cursor-check", s.stage);
      if (++attempts === 1) throw new Error("injected failure");
      return { stage: "done" };
    },
  }));
  await worker.tick();
  expect(repo.getJobStatus(job.id)).toBe("failed");
  expect(repo.getJsonState("cursor-check")).toBeNull();
  const run = repo.getJobExecution(job.id);
  repo.retryJob(job.id);
  await worker.tick();
  expect(repo.getJobExecution(job.id)?.run_id).toBe(run?.run_id);
  expect(repo.getJsonState<string>("cursor-check")).toBe("start");
  expect(repo.getJobStatus(job.id)).toBe("succeeded");
});

for (const scenario of ["cancel", "takeover"] as const) {
  test(`pilot prevents stale publication after ${scenario}`, async () => {
    using db = new Database(":memory:");
    const resume = Promise.withResolvers<void>();
    let first = true;
    const { worker, repo, job } = setup(db, async (_, s, scoped) => {
      if (!first) return { commit: () => ({ stage: "done" }) };
      first = false;
      await resume.promise;
      scoped.setJsonState("stale", "must not commit");
      return { commit: () => ({ stage: "done" }) };
    });
    const stalled = worker.tick();
    expect(repo.getJobStatus(job.id)).toBe("running");
    if (scenario === "cancel") repo.markJobCancelled(job.id);
    else db.run("UPDATE pilot_runs SET lease=0");
    await worker.tick();
    resume.resolve();
    await stalled;
    expect(repo.getJsonState("stale")).toBeNull();
    expect(repo.getJobStatus(job.id)).toBe(scenario === "cancel" ? "cancelled" : "succeeded");
  });
}

for (const scenario of ["during inspection", "after inspection", "deadline"] as const) {
  test(`pilot wakes a persisted wait: ${scenario}`, async () => {
    using db = new Database(":memory:");
    const { worker, repo, job } = setup(db, async (_, s) =>
      s.stage === "start"
        ? { commit: () => ({ stage: "waiting" }), delay: 60000 }
        : { commit: () => ({ stage: "done" }) },
    );
    const pending = worker.tick();
    if (scenario === "during inspection") worker.wake(job.id);
    await pending;
    if (scenario !== "during inspection") {
      expect(await worker.tick()).toBe(false);
      if (scenario === "after inspection") worker.wake(job.id);
      else db.run("UPDATE pilot_runs SET wake=0");
    }
    await worker.tick();
    expect(repo.getJobStatus(job.id)).toBe("succeeded");
  });
}
