import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { rehearse } from "../../scripts/rehearse-architecture";

function snapshots() {
  const dir = mkdtempSync(join(tmpdir(), "rehearsal-test-"));
  const domain = join(dir, "app.sqlite");
  const execution = join(dir, "execution.sqlite");
  using app = new Database(domain);
  using journal = new Database(execution);
  runMigrations(app);
  finalizeJobJournalMigration(app);
  app.exec("DROP TABLE operations; DELETE FROM schema_migrations WHERE id=70");
  journal.exec("CREATE TABLE workflow_runs(id TEXT PRIMARY KEY, status TEXT); INSERT INTO workflow_runs VALUES ('run', 'waiting')");
  const repo = new BooksRepo(app);
  repo.setJsonState("agent-usage:v1", { "tv:responses:private": { calls: 5, usd: 1.1, missing: 1, unpriced: 0 } });
  repo.setJsonState("acquisition-latency:v1", { tv: { complete_to_ready: { sum: 50, count: 2 } } });
  repo.createJob({ type: "movie_acquire", payload: { title: "private" } });
  const linked = repo.createJob({ type: "tv_acquire" });
  repo.attachJobExecution(linked.id, "run");
  app.exec("DELETE FROM job_commands WHERE job_id=2");
  return { domain, execution, [Symbol.dispose]() { rmSync(dir, { recursive: true, force: true }); } };
}

test("offline rehearsal migrates a previous snapshot, preserves pending work and restores both originals", () => {
  using f = snapshots();
  const app = readFileSync(f.domain), journal = readFileSync(f.execution);
  const report = rehearse(f.domain, f.execution);
  expect(report).toMatchObject({ from: 69, to: 70, restored: 69,
    statuses: { movie_acquire: { outbox: 1 }, tv_acquire: { queued: 1 } },
    latency: { tv: { complete_to_ready: { sum: 50, count: 2 } } }, cost: { estimatedUsd: 1.1, calls: 5 } });
  expect(JSON.stringify(report)).not.toContain("private");
  expect(readFileSync(f.domain).equals(app)).toBe(true);
  expect(readFileSync(f.execution).equals(journal)).toBe(true);
});

test("rehearsal fails closed for lost execution links or non-standalone backups", () => {
  using f = snapshots();
  { using db = new Database(f.execution); db.exec("DELETE FROM workflow_runs"); }
  expect(() => rehearse(f.domain, f.execution)).toThrow("Missing execution");
  writeFileSync(f.domain + "-wal", "");
  expect(() => rehearse(f.domain, f.execution)).toThrow("sidecars");
});
