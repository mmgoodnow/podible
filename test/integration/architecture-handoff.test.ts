import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { runMigrations, finalizeJobJournalMigration } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { key, latestKey, targetKey } from "../../src/media/backfill-progress";
import { rehearseHandoff } from "../../scripts/rehearse-handoff";

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "handoff-test-"));
  const domain = join(root, "app.sqlite"), journal = join(root, "history.sqlite");
  using db = new Database(domain);
  using history = new Database(journal);
  runMigrations(db);
  finalizeJobJournalMigration(db);
  const repo = new BooksRepo(db);
  const requestId = crypto.randomUUID();
  const job = repo.createJob({ type: "torrent_reuse_backfill", payload: { requestId } });
  repo.attachJobExecution(job.id, "sleep");
  const other = repo.createJob({ type: "tv_sync" });
  repo.attachJobExecution(other.id, "failed");
  db.exec("DELETE FROM job_commands");
  const summary = { jobId: job.id, requestId, status: "waiting", total: 1, scanned: 0, errors: 0,
    queued: 2, skipped: 1, createdAt: "", updatedAt: "", limitPerProvider: 50 };
  const scope = { media: "audio", targetId: 5 };
  repo.setJsonState(latestKey, requestId);
  repo.setJsonState(key(requestId), summary);
  repo.setJsonState(key(requestId) + ":snapshot", { targets: [{ title: "private", query: "private", scope }], throughId: 5 });
  repo.setJsonState(targetKey(requestId, 0), { title: "private", scope, retainedDone: true,
    retainedQueued: 2, retainedSkipped: 1, providers: [{ key: "private", provider: "private",
      queued: 0, skipped: 0, status: "waiting", error: null, retryAt: 2000 }] });
  history.exec(`CREATE TABLE workflow_runs(id TEXT PRIMARY KEY, status TEXT, workflow TEXT, input TEXT, wake_at INTEGER);
    INSERT INTO workflow_runs VALUES ('sleep','sleeping','media-torrent_reuse_backfill-v1','{"jobId":1}',2000),
      ('failed','failed','media-tv_sync-v1','{"jobId":2}',NULL);
    CREATE TABLE workflow_steps(run_id TEXT, name TEXT, kind TEXT, status TEXT, output TEXT);
    INSERT INTO workflow_steps VALUES ('sleep','backfill:wait:109','sleep','sleeping',NULL)`);
  history.query("INSERT INTO workflow_steps VALUES ('sleep','backfill:round:109:finish','step','completed',?)").run(JSON.stringify(summary));
  return { domain, journal, run: () => rehearseHandoff(domain,journal),
    [Symbol.dispose]() { rmSync(root,{ recursive: true, force: true }); } };
}

test("only the sleeping backfill gets a cursor; source work and terminal failures stay untouched", () => {
  using f = fixture();
  const report = f.run();
  expect(report).toEqual({ inactive: 1, backfills: [{ scanned: 0, total: 1, queued: 2, skipped: 1,
    errors: 0, waiting: 1, round: 110, wake: "1970-01-01T00:00:02.000Z" }] });
  expect(f.run()).toEqual(report);
  using db = new Database(f.domain, { readonly: true });
  expect(db.query("select * from operations").all()).toEqual([]);
});

test("handoff refuses missing progress, a stale generation or another in-flight effect", () => {
  for (const [sql, reason] of [
    ["UPDATE workflow_runs SET input='{\"jobId\":1,\"generation\":1}' WHERE id='sleep'", "generation"],
    ["DELETE FROM workflow_steps WHERE kind='step'", "completion"],
    ["UPDATE workflow_runs SET status='running' WHERE id='failed'", "Unmapped"],
    ["INSERT INTO workflow_steps VALUES ('sleep','search','step','running',NULL)", "Ambiguous"],
  ] as const) {
    using f = fixture();
    { using db = new Database(f.journal); db.exec(sql); }
    expect(f.run).toThrow(reason);
  }
  using f = fixture();
  { using db = new Database(f.domain);
    db.exec("UPDATE app_state SET value_json=json_set(value_json,'$.retainedQueued',1) WHERE key LIKE '%:target:0'"); }
  expect(f.run).toThrow("progress mismatch");
});
