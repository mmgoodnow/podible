import { operationRow } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";

async function fixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-command-transaction-"));
  const filename = path.join(root, "app.sqlite"), db = openDatabase(filename);
  const repo = testStores(db);


  const writer = new Database(filename);
  writer.exec("PRAGMA busy_timeout=1");
  return { db, repo, writer, async close() { writer.close(); db.close(); await rm(root, { recursive: true, force: true }); } };
}

for (const nested of [false, true]) test(`cancel/retry reserve the WAL writer before reading job state${nested ? " inside an outer repo transaction" : ""}`, async () => {
  const f = await fixture();
  try {
    const job = f.repo.jobs.schedule({ type: "metadata_hydration" });
    const original = f.repo.jobs.getJob.bind(f.repo.jobs);
    let armed = false, blocked = 0;
    f.repo.jobs.getJob = id => {
      const result = original(id);
      if (armed) {
        armed = false;
        try {
          f.writer.query("INSERT OR REPLACE INTO app_state(key,value_json,updated_at) VALUES('competing-worker','true','fixture')").run();
        } catch (error) {
          if ((error as { code?: string }).code !== "SQLITE_BUSY") throw error;
          blocked++;
        }
      }
      return result;
    };
    const execute = (action: () => unknown) => nested ? f.repo.jobs.transaction(action) : action();
    armed = true;
    execute(() => f.repo.jobs.cancel(job.id));
    expect(blocked).toBe(1);
    expect(f.repo.jobs.getJobStatus(job.id) === "cancelled").toBe(true);
    armed = true;
    execute(() => f.repo.jobs.retry(job.id));
    expect(blocked).toBe(2);
    expect(operationRow(f.repo.db, job.id)?.generation).toBe(1);
    expect(f.repo.jobs.listActivityJobs().filter(job => job.status === "queued" || job.status === "running").some(command => command.id === job.id)).toBe(true);
    expect(f.repo.settings.getJsonState("competing-worker")).toBeNull();
    f.writer.query("INSERT INTO app_state(key,value_json,updated_at) VALUES('after-commit','true','fixture')").run();
    expect(f.repo.settings.getJsonState<boolean>("after-commit")).toBe(true);
  } finally { await f.close(); }
});

test("immediate command transactions retain beforeWrite fencing and nested rollback semantics", async () => {
  const f = await fixture();
  try {
    const job = f.repo.jobs.schedule({ type: "metadata_hydration" });
    const before = f.repo.jobs.listActivityJobs().filter(job => job.status === "queued" || job.status === "running");
    expect(() => f.repo.jobs.transaction(() => {
      f.repo.jobs.cancel(job.id);
      f.repo.jobs.retry(job.id);
      throw new Error("rollback outer operation");
    })).toThrow("rollback outer operation");
    expect(operationRow(f.repo.db, job.id)?.generation).toBe(0);
    expect(f.repo.jobs.listActivityJobs().filter(job => job.status === "queued" || job.status === "running")).toEqual(before);
    f.repo.jobs.transaction(() => {
      expect(() => f.repo.jobs.transaction(() => {
        f.repo.jobs.cancel(job.id);
        throw new Error("rollback savepoint");
      })).toThrow("rollback savepoint");
      expect(f.repo.jobs.getJobStatus(job.id) === "cancelled").toBe(false);
      f.repo.settings.setJsonState("outer-continues", true);
    });
    expect(f.repo.settings.getJsonState<boolean>("outer-continues")).toBe(true);
    const fenced = testStores(f.db, () => { throw new Error("execution ownership lost"); });
    expect(() => fenced.jobs.cancel(job.id)).toThrow("execution ownership lost");
    expect(f.repo.jobs.listActivityJobs().filter(job => job.status === "queued" || job.status === "running")).toEqual(before);
    f.writer.query("INSERT INTO app_state(key,value_json,updated_at) VALUES('after-fence','true','fixture')").run();
    expect(f.repo.settings.getJsonState<boolean>("after-fence")).toBe(true);
  } finally { await f.close(); }
});
