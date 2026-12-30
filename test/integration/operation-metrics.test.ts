import { operationRow } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { Worker } from "node:worker_threads";
import { once } from "node:events";
import { hashSessionToken } from "../../src/auth";
import { initializeApplication } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores } from "../fixtures/stores";

test("oldest queue age starts at eligibility, including due waits and expired leases", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const now = Date.now();
  const age = () => repo.operations.queueAgeSeconds(now);
  expect(age()).toBe(0);
  function add(status: string, due: number) {
    const job = repo.jobs.schedule({ type: "metadata_hydration" });
    const id = operationRow(repo.db, job.id)!.id;
    db.query("UPDATE operations SET status=?, due_ms=?, lease=? WHERE id=?")
      .run(status, now + due, status === "running" ? "owner" : null, id);
    return id;
  }
  for (const status of ["done", "failed", "cancelled"]) add(status, -120_000);
  for (const status of ["ready", "waiting", "running"]) add(status, 60_000);
  repo.operations.enqueue("independent", "sample", "observe", {});
  db.exec("UPDATE operations SET due_ms=0 WHERE id='independent'");
  expect(age()).toBe(0);
  add("ready", -1250);
  expect(age()).toBe(1.25);
  add("waiting", -4000);
  expect(age()).toBe(4);
  const expired = add("running", -8500);
  expect(age()).toBe(8.5);
  repo.operations.cancel(expired);
  expect(age()).toBe(4);
});

test("authenticated metrics see background stalls through late settlement without identity labels", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "test", username: "Admin", isAdmin: true });
  repo.identity.createSession(admin.id, hashSessionToken("test-token"), null, "app");
  repo.jobs.schedule({ type: "metadata_hydration", payload: { secret: "private-payload" } });
  db.query("UPDATE operations SET due_ms=?").run(Date.now() - 5000);
  const handler = createPodibleFetchHandler(repo.db, Date.now());
  async function scrape() {
    const response = await handler(new Request("http://fixture.invalid/metrics", { headers: { Authorization: "Bearer test-token" } }));
    expect(response.status).toBe(200);
    const text = await response.text();
    expect(text).not.toMatch(/private-payload|private-phase|service:|job:metadata_hydration|podible_operation\w+\{/);
    function value(name: string) {
      return Number(text.split("\n").find(line => line.startsWith(name + " "))?.split(" ")[1]);
    }
    return { count: value("podible_operations_stalled"), total: value("podible_operation_stalls_total"),
      age: value("podible_operation_queue_age_seconds") };
  }
  const before = await scrape();
  expect(before.count).toBe(0);
  expect(before.age).toBeGreaterThanOrEqual(5);
  const worker = new Worker(new URL("../fixtures/operation-stall-worker.ts", import.meta.url));
  const exited = once(worker, "exit");
  try {
    expect(await Promise.race([
      once(worker, "message"),
      exited.then(([code]) => { throw Error("Worker exited before reporting a stall (" + code + ")"); }),
    ])).toEqual(["aborted"]);
    // BroadcastChannel and the worker port are independently ordered.
    async function waitFor(count: number) {
      for (let i = 0; i < 40; i++) {
        const sample = await scrape();
        if (sample.count === count && sample.total === before.total + 1) return;
        await Bun.sleep(10);
      }
      throw new Error("Missing worker stall sample: " + count);
    }
    await waitFor(1);
    worker.postMessage("release");
    expect(await exited).toEqual([0]);
    await waitFor(0);
  } finally {
    await worker.terminate();
  }
});
