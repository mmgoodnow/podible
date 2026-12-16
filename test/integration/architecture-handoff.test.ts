import { copyId, dispatch } from "../../src/media/reuse-command";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import bencode from "bencode";
import { inspectMetainfo } from "../../src/media/metainfo";
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { finalizeJobJournalMigration, initializeApplication, openDatabase } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { BooksRepo } from "../../src/repo";
import { advanceBackfill } from "../../src/worker/backfill-operation";
import { IndexerError, indexerFailure } from "../../src/media/indexer-errors";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { key, latestKey, targetKey } from "../../src/media/backfill-progress";
import { copyTerminalHistory, terminalHistoryReader, verifyTerminalHistory } from "../../scripts/terminal-history";
import { rehearseHandoff, stageHandoff } from "../../scripts/rehearse-handoff";

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "handoff-test-"));
  const domain = join(root, "app.sqlite"), journal = join(root, "history.sqlite");
  using db = new Database(domain);
  using history = new Database(journal);
  installPreCutoverSchema(db);
  finalizeJobJournalMigration(db);
  const requestId = crypto.randomUUID();
  db.run("INSERT INTO jobs(id,type,payload_json,created_at) VALUES(1,'torrent_reuse_backfill',?,'now')", [JSON.stringify({ requestId })]);
  db.exec(`INSERT INTO jobs(id,type,created_at) VALUES(2,'tv_sync','now');
    INSERT INTO job_executions(job_id,run_id) VALUES(1,'sleep'),(2,'failed')`);
  const insert = db.query("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,'now')");
  const state = (key: string, value: unknown) => insert.run(key, JSON.stringify(value));
  const summary = { jobId: 1, requestId, status: "waiting", total: 1, scanned: 0, errors: 0,
    queued: 2, skipped: 1, createdAt: "", updatedAt: "", limitPerProvider: 50 };
  const scope = { media: "audio", targetId: 5 };
  state(latestKey, requestId);
  state(key(requestId), summary);
  state(key(requestId) + ":snapshot", { targets: [{ title: "private", query: "private", scope }], throughId: 5 });
  state(targetKey(requestId, 0), { title: "private", scope, retainedDone: true,
    retainedQueued: 2, retainedSkipped: 1, providers: [{ key: "private", provider: "private",
      queued: 0, skipped: 0, status: "waiting", error: null, retryAt: 2000 }] });
  history.exec(`CREATE TABLE workflow_runs(id TEXT PRIMARY KEY, status TEXT, workflow TEXT, input TEXT, wake_at INTEGER);
    INSERT INTO workflow_runs VALUES ('sleep','sleeping','media-torrent_reuse_backfill-v1','{"jobId":1}',2000),
      ('failed','failed','media-tv_sync-v1','{"jobId":2}',NULL);
    CREATE TABLE workflow_steps(run_id TEXT, name TEXT, kind TEXT, status TEXT, output TEXT);
    INSERT INTO workflow_steps VALUES ('sleep','backfill:wait:109','sleep','sleeping',NULL)`);
  history.query("INSERT INTO workflow_steps VALUES ('sleep','backfill:round:109:finish','step','completed',?)").run(JSON.stringify(summary));
  history.exec(`ALTER TABLE workflow_runs ADD COLUMN error TEXT;
    ALTER TABLE workflow_runs ADD COLUMN updated_at INTEGER DEFAULT 1000;
    ALTER TABLE workflow_steps ADD COLUMN attempts INTEGER DEFAULT 1;
    ALTER TABLE workflow_steps ADD COLUMN error TEXT;
    CREATE TABLE workflow_events(id TEXT PRIMARY KEY,payload TEXT);
    INSERT INTO workflow_events VALUES ('podible:legacy:failed','{"legacyJob":{"attempt_count":7}}')`);
  return { domain, journal, run: () => rehearseHandoff(domain,journal),
    [Symbol.dispose]() { rmSync(root,{ recursive: true, force: true }); } };
}

test("only the sleeping backfill gets a cursor; source work and terminal failures stay untouched", async () => {
  using f = fixture();
  const report = await f.run();
  expect(report).toEqual({ inactive: 1, verified: 1, failed: 1,
    sources: { versions: 0, evidence: 0, incomplete: 0, withoutReceipts: 0 }, backfills: [{ scanned: 0, total: 1, queued: 2, skipped: 1,
    errors: 0, waiting: 1, round: 110, wake: "1970-01-01T00:00:02.000Z" }] });
  expect(await f.run()).toEqual(report);
  using db = new Database(f.domain, { readonly: true });
  expect(db.query("select * from operations").all()).toEqual([]);
});

test("handoff recovers a historical TV version's exact transfer from the owning run", async () => {
  using f = fixture();
  const metainfo = Buffer.from(bencode.encode({ info: {
    name: "episode.mkv", length: 4, "piece length": 4, pieces: Buffer.alloc(20),
  } }));
  const ref = { clientId: "transmission:" + crypto.randomUUID(), nativeId: inspectMetainfo(metainfo).infoHash };
  const location = { rootId: "tv", relativePath: "pack" };
  {
    using db = new Database(f.domain);
    using history = new Database(f.journal);
    db.exec(`
      INSERT INTO jobs(id,type,created_at) VALUES(3,'tv_acquire','now');
      INSERT INTO job_executions(job_id,run_id) VALUES(3,'publish');
      INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','now');
      INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(1,1,'default','{}','now');
      INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(1,'episode','{}','now');
      INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,1);
      INSERT INTO tv_acquisitions(id,target_id,reason,created_at,finished_at,job_id) VALUES(1,1,'initial','now','now',3);
      INSERT INTO tv_versions(id,entry_id,target_id,acquisition_id,facts_json,created_at)
        VALUES(1,1,1,1,'{"identityVerified":true,"releaseTitle":"Pack","provider":"Fixture"}','now');
      INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES('file','episode.mkv',4,'{}','now');
      INSERT INTO tv_version_files(version_id,entry_id,file_id,sequence) VALUES(1,1,'file',0);
      INSERT INTO tv_version_file_episodes(version_id,file_id,entry_id,episode_id) VALUES(1,'file',1,1);
    `);
    db.run(`INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key,ownership_tag)
      VALUES(1,?,?,?,'offer','Podible TV'),(2,?,?,?,'other','Podible TV')`,
      [ref.clientId, ref.nativeId, JSON.stringify(location), ref.clientId, "b".repeat(40), JSON.stringify(location)]);
    db.exec("INSERT INTO tv_acquisition_downloads(acquisition_id,torrent_id) VALUES(1,1),(1,2)");
    history.exec(`UPDATE workflow_runs SET status='completed',wake_at=NULL WHERE id='sleep';
      UPDATE workflow_steps SET status='completed' WHERE kind='sleep';
      INSERT INTO workflow_runs(id,status,workflow,input) VALUES('publish','completed','media-tv_acquire-v1','{"jobId":3}')`);
    for (const [step, output] of Object.entries({
      version: 1, snatch: ref, "download-intent": { location },
      "metainfo:request:1": { ok: true, value: metainfo.toString("base64") },
    })) history.run("INSERT INTO workflow_steps(run_id,name,kind,status,output) VALUES('publish',?,'step','completed',?)",
      ["tv:attempt:0:" + step, JSON.stringify(output)]);
  }
  const before = readFileSync(f.domain);
  const output = f.domain + ".stage";
  const report = await stageHandoff(f.domain, f.journal, output);
  using db = openDatabase(join(output, "podible.sqlite"));
  expect(new BooksRepo(db).tv.versionDownloads(1).map(row => row.native_id)).toEqual([ref.nativeId]);
  expect(report.sources).toMatchObject({ versions: 1, incomplete: 0 });
  expect(readFileSync(f.domain).equals(before)).toBe(true);
});

test("a converted backfill uses its original job and can be cancelled without the journal", async () => {
  using f = fixture();
  let passes = 0;
  await rehearseHandoff(f.domain, f.journal, async (db, work, now) => {
    const repo = new BooksRepo(db);

    expect(repo.getJobStatus(1)).toBe("running");
    expect(repo.getJobStatus(2)).toBe("failed");
    expect(repo.getJobExecution(1)?.run_id).toBe(work.id);
    await advanceBackfill({ repo, getSettings: () => { throw new Error("unexpected settings read"); } }, work, {
      sources: async () => {
        passes++;
        throw new IndexerError(indexerFailure("Unavailable", 429, now + 60_000));
      }
    }, () => now);
    expect(repo.getJobStatus(1)).toBe("queued");
    expect(repo.operations.get(work.id)?.stage).toBe("providers");
    // Exercise cancellation without changing the snapshot the harness verifies.
    db.exec("SAVEPOINT stop");
    expect(repo.markJobCancelled(1).status).toBe("cancelled");
    expect(repo.operations.get(work.id)?.status).toBe("cancelled");
    db.exec("ROLLBACK TO stop; RELEASE stop");
  });
  expect(passes).toBe(1);
});

test("handoff refuses missing progress, a stale generation or another in-flight effect", async () => {
  for (const [sql, reason] of [
    ["UPDATE workflow_runs SET input='{\"jobId\":1,\"generation\":1}' WHERE id='sleep'", "generation"],
    ["UPDATE workflow_runs SET input='{\"jobId\":1}' WHERE id='failed'", "Historical execution mismatch"],
    ["DELETE FROM workflow_steps WHERE kind='step'", "completion"],
    ["UPDATE workflow_runs SET status='running' WHERE id='failed'", "Unmapped"],
    ["INSERT INTO workflow_steps VALUES ('sleep','search','step','running',NULL,1,NULL)", "Ambiguous"],
  ] as const) {
    using f = fixture();
    { using db = new Database(f.journal); db.exec(sql); }
    await expect(f.run()).rejects.toThrow(reason);
  }
  using f = fixture();
  { using db = new Database(f.domain);
    db.exec("UPDATE app_state SET value_json=json_set(value_json,'$.retainedQueued',1) WHERE key LIKE '%:target:0'"); }
  await expect(f.run()).rejects.toThrow("progress mismatch");
});

test("the dispatcher reads detached history but only executes a fresh generation on explicit retry", async () => {
  using f = fixture();
  using db = new Database(f.domain);
  db.query("ATTACH DATABASE ? AS history").run(f.journal);
  db.exec(`UPDATE history.workflow_runs SET status='completed', wake_at=NULL WHERE id='sleep';
    UPDATE jobs SET type='metadata_hydration' WHERE id=2;
    UPDATE history.workflow_runs SET workflow='media-metadata_hydration-v1' WHERE id='failed'`);
  copyTerminalHistory(db, f.journal);
  db.exec("DETACH DATABASE history; CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY); INSERT INTO operation_cutover VALUES(1)");
  convertApplication(db);
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const tick = operationDispatcher({ repo, getSettings: () => repo.getSettings() });
  expect(await tick()).toBe(false);
  expect(repo.getJobStatus(1)).toBe("succeeded");
  expect(repo.getJob(2)).toMatchObject({ status: "failed", attempt_count: 7 });
  expect(repo.retryJob(2).status).toBe("queued");
  expect(repo.jobExecutionGeneration(2)).toBe(1);
  expect(await tick()).toBe(true);
  expect(repo.getJobStatus(2)).toBe("succeeded");
  expect(db.query("SELECT status,generation FROM terminal_history WHERE job_id=2").get())
    .toEqual({ status: "failed", generation: 0 });
  expect(repo.listExecutionJobs().every(job => repo.getJobExecution(job.id) !== null)).toBe(true);
  const fresh = new BooksRepo(db);
  expect(fresh.getJobStatus(2)).toBe("succeeded");
  db.exec("UPDATE terminal_history SET generation=99 WHERE job_id=1");
  expect(() => new BooksRepo(db)).toThrow("Unconverted");
});

test("detached history preserves Activity failure classification and legacy retry counts", () => {
  using f = fixture();
  using db = new Database(f.domain);
  db.exec("UPDATE jobs SET type='torrent_reuse' WHERE id=2");
  db.query("ATTACH DATABASE ? AS history").run(f.journal);
  db.exec(`UPDATE history.workflow_runs SET workflow='media-torrent_reuse-v1',
    error='{"stepName":"reuse:metainfo","message":"unavailable"}' WHERE id='failed';
    INSERT INTO history.workflow_steps VALUES ('failed','reuse:metainfo','step','failed',
      '{"code":"podible:metainfo-http:429"}',3,'unavailable')`);
  const signature = copyTerminalHistory(db,f.journal);
  db.exec("DETACH DATABASE history");
  convertApplication(db);
  initializeApplication(db);
  expect(verifyTerminalHistory(db,signature)).toBe(1);
  const reader = terminalHistoryReader(db);
  expect(reader.read(["failed"]).get("failed")).toMatchObject({ status: "failed", attempt_count: 7, error: "unavailable" });
  expect(reader.activityReuseFailure!("failed")).toEqual({ stage: "metainfo", httpStatus: 429 });
  db.exec("UPDATE terminal_history SET attempt_count=0");
  expect(() => verifyTerminalHistory(db,signature)).toThrow("changed after reopen");
});

test("offline staging refuses a sleeper and preserves detached history on a drained copy", async () => {
  using f = fixture();
  const output = f.domain + ".stage";
  await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("Drain");
  expect(existsSync(output)).toBe(false);
  {
    using db = new Database(f.domain);
    using history = new Database(f.journal);
    history.exec("UPDATE workflow_runs SET status='completed',wake_at=NULL WHERE id='sleep'; UPDATE workflow_steps SET status='completed' WHERE kind='sleep'");
    db.exec("UPDATE app_state SET value_json=json_set(value_json,'$.status','completed') WHERE json_type(value_json,'$.scanned') IS NOT NULL");
    db.exec("INSERT INTO torrent_cache(rowid,key,url,torrent_bytes,created_at,updated_at) VALUES(711,'fixture','fixture',x'00','now','now')");
    db.exec("INSERT INTO operations(id,kind,stage,status,input_json,due_ms,updated_ms) VALUES('periodic:transfer-metrics','torrent_metrics_collect','observe','waiting','{\"v\":1}',0,0)");
    db.exec("INSERT INTO operations(id,kind,stage,status,input_json,due_ms,updated_ms) VALUES('future','unknown','check','ready','{}',0,0)");
  }
  const originals = () => [f.domain, f.journal].map(file => Bun.hash(readFileSync(file)));
  const before = originals();
  await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("Unconverted");
  expect(existsSync(output)).toBe(false);
  expect(originals()).toEqual(before);
  {
    using db = new Database(f.domain);
    db.exec("DELETE FROM operations WHERE id='future'");
    const input = { scope: { media: "ebook", targetId: 1 }, acquisitionId: 2 };
    db.run("INSERT INTO operations(id,kind,stage,status,input_json,due_ms,updated_ms) VALUES(?,?,?,'ready',?,0,0)",
      [copyId(JSON.stringify(input)), dispatch.kind, dispatch.stage, JSON.stringify(input)]);
  }
  for (const status of ["ready", "waiting"]) {
    {
      using db = new Database(f.domain);
      db.query("UPDATE operations SET status=? WHERE kind=?").run(status, dispatch.kind);
    }
    await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("Drain");
    expect(existsSync(output)).toBe(false);
  }
  {
    using db = new Database(f.domain);
    db.query("UPDATE operations SET status='done' WHERE kind=?").run(dispatch.kind);
  }
  const result = await stageHandoff(f.domain, f.journal, output);
  expect(result).toMatchObject({ inactive: 2, verified: 2, failed: 1, backfills: [] });
  await expect(stageHandoff(f.domain, f.journal, output)).rejects.toThrow("exists");
  using original = new Database(f.domain, { readonly: true });
  expect(original.query("SELECT 1 FROM sqlite_schema WHERE name='operation_cutover'").get()).toBeNull();
  expect(readdirSync(output)).toEqual(["podible.sqlite"]);
  using staged = openDatabase(join(output, "podible.sqlite"));
  expect(staged.query("SELECT rowid AS n FROM torrent_cache").get()).toEqual({ n: 711 });
  const repo = new BooksRepo(staged);

  expect(repo.listActivityJobs().map(j => j.id)).toEqual([2]);
  expect(repo.getJobStatus(1)).toBe("succeeded");
  expect(repo.operations.get("periodic:transfer-metrics")?.status).toBe("waiting");
  expect(repo.retryJob(2).status).toBe("queued");
  expect(repo.listExecutionJobs().every(job => repo.getJobExecution(job.id) !== null)).toBe(true);
  expect(await Bun.file(join(output, "execution.sqlite")).exists()).toBe(false);
  using connection = openDatabase(join(output, "podible.sqlite"));
  const reopened = new BooksRepo(connection);
  expect(reopened.getJobStatus(1)).toBe("succeeded");
  expect(reopened.getJobStatus(2)).toBe("queued");
  expect(reopened.getJobExecution(2)).toEqual(repo.getJobExecution(2));
});
