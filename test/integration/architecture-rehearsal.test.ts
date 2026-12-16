import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { finalizeJobJournalMigration, initializeApplication, openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { revision } from "../../src/db/lifecycle/installation";
import { BooksRepo } from "../../src/repo";
import { rehearse } from "../../scripts/rehearse-architecture";
import { publishRailMovie, publishRailTv } from "../fixtures/home-rails-data";

function snapshots() {
  const dir = mkdtempSync(join(tmpdir(), "rehearsal-test-"));
  const domain = join(dir, "app.sqlite");
  const execution = join(dir, "execution.sqlite");
  using app = new Database(domain);
  using journal = new Database(execution);
  runMigrations(app);
  finalizeJobJournalMigration(app);
  journal.exec(`CREATE TABLE workflow_runs(id TEXT PRIMARY KEY, status TEXT, workflow TEXT, input TEXT);
    INSERT INTO workflow_runs VALUES ('run', 'waiting', 'media-tv_acquire-v1', '{"jobId":2,"generation":0}')`);
  app.exec(`
    INSERT INTO app_state(key,value_json,updated_at) VALUES
      ('agent-usage:v1','{"tv:responses:private":{"calls":5,"usd":1.1,"missing":1,"unpriced":0}}','now'),
      ('acquisition-latency:v1','{"tv":{"complete_to_ready":{"sum":50,"count":2}}}','now');
    INSERT INTO jobs(id,type,payload_json,created_at) VALUES
      (1,'movie_acquire','{"title":"private"}','now'),(2,'tv_acquire',NULL,'now');
    INSERT INTO job_executions(job_id,run_id) VALUES(2,'run');
    INSERT INTO job_commands(job_id,kind,generation,created_at) VALUES (1,'enqueue',0,'now');
    DROP TABLE book_requests;
    DROP TABLE tv_episode_absences;
    DROP INDEX jobs_by_release;
    DROP TABLE operations;
    DELETE FROM schema_migrations WHERE id>=70;
  `);
  return { domain, execution, [Symbol.dispose]() { rmSync(dir, { recursive: true, force: true }); } };
}

function sharedSnapshots(baseline: number) {
  const dir = mkdtempSync(join(tmpdir(), "shared-rehearsal-"));
  const domain = join(dir, "app.sqlite");
  const execution = join(dir, "execution.sqlite");
  using app = openDatabase(":memory:");
  using journal = new Database(execution);
  const repo = new BooksRepo(app);
  repo.ensureSettings();
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader", isAdmin: true });
  repo.catalog.createBook({ title: "Book", author: "Fixture", addedByUserId: user.id });
  publishRailMovie(repo, app, user.id, 101, "Movie", "2026-01-01");
  publishRailTv(repo, app, user.id, 700, "Show", "2026-01-01", "2025-01-01");
  journal.exec("CREATE TABLE workflow_runs(id TEXT PRIMARY KEY, status TEXT, workflow TEXT, input TEXT)");
  for (const job of app.query<{ id: number; type: string; run_id: string }, []>(
    "SELECT j.id,j.type,e.run_id FROM jobs j JOIN job_executions e ON e.job_id=j.id").all()) {
    journal.run("INSERT INTO workflow_runs VALUES (?,'completed',?,?)",
      [job.run_id, "media-" + job.type + "-v1", JSON.stringify({ jobId: job.id })]);
  }
  // Revision 20 has the same physical owners. Do not supply compatibility views.
  app.run("UPDATE lifecycle_installation SET revision=?", [baseline]);
  app.query("VACUUM INTO ?").run(domain);
  return { domain, execution, [Symbol.dispose]() { rmSync(dir, { recursive: true, force: true }); } };
}

test.each([20, 21, 22, 23, 24, revision])("shared rehearsal preserves ownership and restores revision %i", baseline => {
  using f = sharedSnapshots(baseline);
  const app = readFileSync(f.domain), journal = readFileSync(f.execution);
  expect(rehearse(f.domain, f.execution)).toMatchObject({
    from: 74, to: 74, restored: 74,
    lifecycle: { from: baseline, to: revision, restored: baseline },
    counts: { movie_versions: 1, tv_versions: 1, book_requests: 1 },
    executionStates: { completed: 2 },
  });
  expect(readFileSync(f.domain).equals(app)).toBe(true);
  expect(readFileSync(f.execution).equals(journal)).toBe(true);
});

test("shared rehearsal rejects changed facts or history even when counts match", () => {
  using f = sharedSnapshots(20);
  for (const change of [
    "UPDATE movie_version_keys SET facts_json='{}'",
    "UPDATE lifecycle_versions SET created_at='changed' WHERE id GLOB 'tv:*'",
  ]) {
    {
      using db = new Database(f.domain);
      db.exec(`DROP TRIGGER IF EXISTS corrupt;
        CREATE TRIGGER corrupt AFTER UPDATE ON lifecycle_installation BEGIN ${change}; END`);
    }
    expect(() => rehearse(f.domain, f.execution)).toThrow("Ownership or work changed");
  }
});

test("shared rehearsal rejects unsupported, ambiguous and missing installation markers", () => {
  using f = sharedSnapshots(20);
  for (const change of [
    "UPDATE lifecycle_installation SET revision=19",
    `UPDATE lifecycle_installation SET revision=${revision + 1}`,
    "UPDATE lifecycle_installation SET revision=20; INSERT INTO lifecycle_installation VALUES(20)",
    "DELETE FROM lifecycle_installation",
    "DROP TABLE lifecycle_installation",
  ]) {
    { using db = new Database(f.domain); db.exec(change); }
    expect(() => rehearse(f.domain, f.execution)).toThrow("Unsupported lifecycle snapshot");
  }
});

test("a supported marker cannot certify incomplete shared storage", () => {
  using f = sharedSnapshots(20);
  { using db = new Database(f.domain); db.exec("DELETE FROM schema_migrations WHERE id=74"); }
  expect(() => rehearse(f.domain, f.execution)).toThrow("Unsupported lifecycle snapshot");
  {
    using db = new Database(f.domain);
    db.exec("INSERT INTO schema_migrations VALUES (74,'now'); ALTER TABLE movie_attempt_keys RENAME TO missing_keys");
  }
  expect(() => rehearse(f.domain, f.execution)).toThrow("Unsupported lifecycle snapshot");
});

test("offline rehearsal migrates a previous snapshot, preserves pending work and restores both originals", () => {
  using f = snapshots();
  const app = readFileSync(f.domain), journal = readFileSync(f.execution);
  const report = rehearse(f.domain, f.execution);
  expect(report).toMatchObject({ from: 69, to: 74, restored: 69,
    executionStates: { waiting: 1 }, commands: { enqueue: 1 },
    statuses: { movie_acquire: { outbox: 1 }, tv_acquire: { queued: 1 } },
    latency: { tv: { complete_to_ready: { sum: 50, count: 2 } } }, cost: { estimatedUsd: 1.1, calls: 5 } });
  expect(JSON.stringify(report)).not.toContain("private");
  expect(readFileSync(f.domain).equals(app)).toBe(true);
  expect(readFileSync(f.execution).equals(journal)).toBe(true);
});

test("existing dispatches survive the stage cursor migration unchanged", () => {
  using f = snapshots();
  {
    using db = new Database(f.domain);
    runMigrations(db);
    db.exec(`ALTER TABLE operations DROP COLUMN state_json;
      DROP TABLE book_requests; DROP TABLE tv_episode_absences;
      DROP INDEX jobs_by_release;
      DELETE FROM schema_migrations WHERE id >= 71;
      INSERT INTO operations(id, kind, stage, input_json, status, due_ms, updated_ms)
      VALUES ('a', 'dispatch-selected-copies', 'enqueue', '{}', 'ready', 100, 90)`);
  }
  expect(rehearse(f.domain, f.execution)).toMatchObject({
    from: 70, to: 74, restored: 70, operations: [{ status: "ready", n: 1 }],
  });
});

test("release lookup upgrade restores schema 71 and avoids scanning unrelated jobs", () => {
  using f = snapshots();
  {
    using db = new Database(f.domain);
    runMigrations(db);
    db.exec("DROP TABLE book_requests; DROP TABLE tv_episode_absences; DROP INDEX jobs_by_release; DELETE FROM schema_migrations WHERE id>=72");
  }
  const original = readFileSync(f.domain);
  expect(rehearse(f.domain, f.execution)).toMatchObject({ from: 71, to: 74, restored: 71 });
  expect(readFileSync(f.domain).equals(original)).toBe(true);
  using db = new Database(f.domain);
  runMigrations(db);
  const plan = db.query("EXPLAIN QUERY PLAN SELECT id FROM jobs WHERE release_id=? AND type=?").all(1, "import");
  expect(JSON.stringify(plan)).toContain("jobs_by_release");
  expect(rehearse(f.domain, f.execution)).toMatchObject({ from: 74, to: 74, restored: 74 });
});

test("request history migration restores schema 73 without changing active demand", () => {
  using f = snapshots();
  {
    using db = new Database(f.domain);
    runMigrations(db);
    db.exec("ALTER TABLE book_requests DROP COLUMN withdrawn_at; DELETE FROM schema_migrations WHERE id=74");
  }
  expect(rehearse(f.domain, f.execution)).toMatchObject({ from: 73, to: 74, restored: 73 });
});

test("season absence migration restores schema 72 without inventing any evictions", () => {
  using f = snapshots();
  {
    using db = new Database(f.domain);
    runMigrations(db);
    db.exec("DROP TABLE book_requests; DROP TABLE tv_episode_absences; DELETE FROM schema_migrations WHERE id>=73");
  }
  expect(rehearse(f.domain, f.execution)).toMatchObject({ from: 72, to: 74, restored: 72 });
  using db = new Database(f.domain);
  runMigrations(db);
  expect(db.query("SELECT * FROM tv_episode_absences").all()).toEqual([]);
});

test("rehearsal fails closed for lost execution links or non-standalone backups", () => {
  using f = snapshots();
  { using db = new Database(f.execution); db.exec("DELETE FROM workflow_runs"); }
  expect(() => rehearse(f.domain, f.execution)).toThrow("Missing execution");
  writeFileSync(f.domain + "-wal", "");
  expect(() => rehearse(f.domain, f.execution)).toThrow("sidecars");
});

for (const admins of [0, 1, 2]) test(`book intake preserves known claims and only adopts with one admin (${admins})`, () => {
  using db = new Database(":memory:");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  db.exec("DROP TABLE book_requests; DROP TABLE tv_episode_absences; DELETE FROM schema_migrations WHERE id>=73");
  const user = (name: string, isAdmin: boolean) => db.query<{ id: number }, [string, string, number]>(`
    INSERT INTO users(provider,provider_user_id,username,is_admin,created_at,updated_at)
    VALUES('local',?, ?,?,'now','now') RETURNING id`).get(name, name, Number(isAdmin))!;
  const reader = user("reader", false);
  const owners = Array.from({ length: admins }, (_, i) => user("owner" + i, true));
  const book = db.query<{ id: number; added_at: string }, [string, number | null, string]>(`
    INSERT INTO books(title,author,added_by_user_id,added_at,updated_at)
    VALUES(?,'Fixture',?,?,'now') RETURNING id,added_at`);
  const known = book.get("Known", reader.id, "2026-01-01")!;
  const legacy = book.get("Imported", null, "2026-01-02")!;
  const orphan = book.get("Former user", 9999, "2026-01-03")!;
  runMigrations(db);
  runMigrations(db);
  convertApplication(db);
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const claims = (id: number) => repo.catalog.claims(repo.catalog.getBook(id)!);
  expect(claims(known.id)).toMatchObject([{ userId: reader.id, source: "direct", createdAt: known.added_at }]);
  expect(claims(legacy.id)).toMatchObject([{ userId: admins === 1 ? owners[0]!.id : null,
    source: admins === 1 ? "adopted" : "library", createdAt: legacy.added_at }]);
  expect(repo.catalog.getBook(legacy.id)?.addedByUserId).toBeNull();
  expect(claims(orphan.id)).toMatchObject([{ userId: admins === 1 ? owners[0]!.id : null,
    source: admins === 1 ? "adopted" : "library", createdAt: orphan.added_at }]);
  expect(repo.catalog.getBook(orphan.id)?.addedByUserId).toBe(9999);
  if (admins === 1) {
    repo.catalog.recordRequest(legacy.id, owners[0]!.id);
    expect(claims(legacy.id)).toMatchObject([{ source: "direct", userId: owners[0]!.id }]);
  }
  repo.catalog.recordRequest(legacy.id, reader.id);
  repo.catalog.recordRequest(legacy.id, reader.id);
  expect(claims(legacy.id).map(c => c.userId)).toEqual(admins === 1 ? [owners[0]!.id, reader.id] : [reader.id]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("a run must belong to the exact job, workflow and current generation", () => {
  using f = snapshots();
  for (const [workflow, jobId, generation] of [
    ["media-tv_acquire-v1", 1, 0], ["media-movie_acquire-v1", 2, 0], ["media-tv_acquire-v1", 2, 1],
  ] as const) {
    { using db = new Database(f.execution);
      db.query("UPDATE workflow_runs SET input=?,workflow=?").run(JSON.stringify({ jobId, generation }), workflow); }
    expect(() => rehearse(f.domain, f.execution)).toThrow("Mismatched execution");
  }
});

test("unlinked live work blocks migration, while old terminal history is inert", () => {
  using f = snapshots();
  { using db = new Database(f.execution);
    db.exec(`INSERT INTO workflow_runs VALUES ('orphan','sleeping','media-movie_acquire-v1','{"jobId":1}')`); }
  expect(() => rehearse(f.domain, f.execution)).toThrow("Unlinked active execution");
  { using db = new Database(f.execution);
    db.exec("UPDATE workflow_runs SET status='cancelled' WHERE id='orphan'"); }
  expect(rehearse(f.domain, f.execution).executionStates).toEqual({ waiting: 1 });
});

test("rehearsal catches an altered seeding obligation even when row counts and outcomes match", () => {
  using f = snapshots();
  {
    using db = new Database(f.domain);
    db.exec(`
      INSERT INTO app_state(key,value_json,updated_at) VALUES ('cross-seed:operation:fixture',
        '{"outcome":{"kind":"seeding"},"private":true}', '2026-01-01');
      CREATE TRIGGER corrupt_obligation AFTER INSERT ON schema_migrations WHEN NEW.id = 70
      BEGIN
        UPDATE app_state SET value_json='{"outcome":{"kind":"seeding"},"private":false}'
          WHERE key='cross-seed:operation:fixture';
      END`);
  }
  expect(() => rehearse(f.domain, f.execution)).toThrow("Ownership or work changed");
});
