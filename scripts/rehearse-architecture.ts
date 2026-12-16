import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { copyFileSync, existsSync, lstatSync, mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import { runMigrations } from "../src/db/offline-migrations";
import { revision } from "../src/db/lifecycle/installation";
import { upgradeInstallation } from "../src/db/lifecycle/upgrade";
import { videoVersionKeys } from "../src/db/lifecycle/video-versions";
import { counters } from "./architecture-window";
import { jobJournalReader } from "./offline-journal";
import { jobPolicy } from "../src/job-types";

// Accept only closed, standalone backups. Never open the originals with SQLite.
function copySnapshot(source: string, destination: string) {
  if (!lstatSync(source).isFile() || ["-wal", "-shm", "-journal"].some(s => existsSync(source + s)))
    throw new Error("Expected a closed SQLite backup with no sidecars");
  copyFileSync(source, destination);
}

function check(db: Database) {
  if (db.query<{ integrity_check: string }, []>("PRAGMA integrity_check").get()?.integrity_check !== "ok" ||
      db.query("PRAGMA foreign_key_check").get()) throw new Error("Database integrity check failed");
}

const protectedTables = [
  "app_state", "books", "chapter_analysis", "assets", "manifestation_transcripts",
  "tv_acquisition_pack_evidence", "retention_resources", "retention_evictions", "tv_retention_evictions",
  "transfer_metric_records", "transfer_tracker_mappings", "jobs", "job_commands", "job_executions",
] as const;

// Protect physical owners, not compatibility views. Include every lifecycle
// edge, even when it has no corresponding catalog row.
function ownershipTables(app: Database) {
  return app.query<{ name: string }, []>(`
    SELECT name FROM sqlite_schema WHERE type='table' AND name <> 'lifecycle_installation' AND (
      name GLOB 'lifecycle_*' OR name GLOB '*_keys' OR name IN (
        'asset_files','manifestations','releases','book_offers','book_torrent_bindings','book_torrent_owners',
        'media_torrents','managed_content_files','cross_seed_file_history',
        'movie_acquisitions','movie_version_files','movie_targets','movie_publications',
        'tv_acquisitions','tv_active_episodes','tv_version_files','tv_version_file_episodes','tv_publications',
        'movie_requests','movie_acquisition_downloads','tv_requests','tv_request_episodes',
        'tv_acquisition_downloads','tv_targets'
      )
    ) ORDER BY name`).all().map(row => row.name);
}

// Only the view removal is known to preserve the physical inventory. Never
// treat a partial shared installation as a pre-cutover database.
function snapshotRevision(app: Database, schema: number, owners: string[]) {
  if (!app.query("SELECT 1 FROM sqlite_schema WHERE name GLOB 'lifecycle_*' LIMIT 1").get() &&
      !owners.some(name => name.endsWith("_version_keys"))) return null;
  const required = ["lifecycle_requests", "lifecycle_acquisitions", "lifecycle_versions",
    "torrent_keys", "lifecycle_transfers",
    "book_request_keys", "movie_attempt_keys", "tv_attempt_keys", "movie_version_keys", "tv_version_keys",
    "movie_target_keys", "tv_target_keys", "lifecycle_tv_items", "lifecycle_publications", "lifecycle_publication_scopes"];
  if (schema !== 74 || !required.every(name => owners.includes(name)) ||
      !app.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get())
    throw new Error("Unsupported lifecycle snapshot");
  const rows = app.query<{ revision: number }, []>("SELECT revision FROM lifecycle_installation LIMIT 2").all();
  const value = rows[0]?.revision;
  if (rows.length !== 1 || value === undefined || ![20,21,22,23,24,revision].includes(value))
    throw new Error("Unsupported lifecycle snapshot");
  const lastView: Record<string, number> = { movie_versions: 20, tv_versions: 20, asset_files: 21,
    media_torrents: 24,
    managed_content_files: 22, releases: 22, movie_targets: 23, tv_targets: 23, tv_active_episodes: 23 };
  const oldRelations = app.query<{ name: string; type: string }, [string]>(
    "SELECT name,type FROM sqlite_schema WHERE name IN (SELECT value FROM json_each(?))").all(JSON.stringify(Object.keys(lastView)));
  if (oldRelations.some(row => value > lastView[row.name]! || row.type !== "view"))
    throw new Error("Unsupported lifecycle snapshot");
  return value;
}

function inventory(domain: string, execution: string) {
  using app = new Database(domain, { readonly: true });
  using journal = new Database(execution, { readonly: true });
  check(app);
  check(journal);
  const schema = app.query<{ id: number }, []>("SELECT max(id) AS id FROM schema_migrations").get()?.id;
  if (!schema || schema < 69 || schema > 74 || !app.query("SELECT 1 FROM schema_migrations WHERE id=34").get())
    throw new Error("Unsupported baseline schema; expected a finalized journal and schema 69 through 74");

  // Digest rows in deterministic primary key order. Never emit private row contents.
  const digest = createHash("sha256");
  const counts: Record<string, number> = {};
  const owners = ownershipTables(app);
  const lifecycle = snapshotRevision(app, schema, owners);
  // Legacy version tables own the whole row. Shared snapshots already hash
  // both catalog keys and lifecycle_versions, including unlinked records.
  if (lifecycle === null) owners.push(videoVersionKeys(app,"movie"), videoVersionKeys(app,"tv"));
  const tables = [...protectedTables, ...owners, ...(schema >= 70 ? ["operations"] : [])];
  for (const table of tables) {
    const byRowid = table === "lifecycle_seed_files";
    const columns = app.query<{ name: string }, [string]>(
      "SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk").all(table);
    if (!columns.length && !byRowid) throw new Error("Missing primary key in " + table);
    const order = byRowid ? "rowid" : columns.map(({ name }) => '"' + name.replaceAll('"', '""') + '"').join(",");
    if (table !== "operations") digest.update(table);
    let n = 0;
    const fields = table === "operations" && schema === 70 ? "*, NULL AS state_json" : "*";
    for (const row of app.query(`SELECT ${fields} FROM "${table.replaceAll('"', '""')}" ORDER BY ${order}`).iterate()) {
      digest.update(JSON.stringify(row) + "\n");
      n++;
    }
    if (table !== "operations" || n) counts[table] = n;
  }

  if (lifecycle !== null) {
    counts.movie_versions = counts.movie_version_keys;
    counts.tv_versions = counts.tv_version_keys;
    counts.book_requests = counts.book_request_keys;
  } else {
    // Compare the expected claims before upgrading with the actual rows afterward.
    const claims = schema >= 73
      ? `SELECT book_id,user_id,source,created_at,${schema >= 74 ? "withdrawn_at" : "NULL AS withdrawn_at"}
         FROM book_requests ORDER BY book_id,user_id`
      : `SELECT b.id AS book_id, u.id AS user_id,
          CASE WHEN original.id IS NULL THEN 'adopted' ELSE 'direct' END AS source,b.added_at AS created_at,NULL AS withdrawn_at
        FROM books b LEFT JOIN users original ON original.id=b.added_by_user_id JOIN users u ON u.id=COALESCE(original.id,
          (SELECT MIN(id) FROM users WHERE is_admin=1 HAVING COUNT(*)=1)) ORDER BY b.id,u.id`;
    counts.book_requests = 0;
    for (const row of app.query(claims).iterate()) {
      digest.update(JSON.stringify(row) + "\n");
      counts.book_requests++;
    }
  }
  counts.tv_episode_absences = 0;
  if (schema >= 73) for (const row of app.query("SELECT * FROM tv_episode_absences ORDER BY target_id,episode_id").iterate()) {
    digest.update(JSON.stringify(row) + "\n");
    counts.tv_episode_absences++;
  }

  const reader = jobJournalReader(execution);
  reader.assertLinks!(domain);
  // Presence alone cannot distinguish a valid link from a stale retry or
  // another job's run. Check the same identity the worker admits on resume.
  app.exec("PRAGMA query_only=ON");
  app.query("ATTACH DATABASE ? AS history").run(execution);
  if (app.query(`SELECT 1 FROM jobs j JOIN job_executions e ON e.job_id=j.id
    JOIN history.workflow_runs r ON r.id=e.run_id
    WHERE r.workflow IS NOT ('media-' || j.type || '-v1')
      OR json_type(r.input, '$.jobId') IS NOT 'integer'
      OR json_extract(r.input, '$.jobId') IS NOT j.id
      OR coalesce(json_type(r.input, '$.generation'), 'integer') <> 'integer'
      OR coalesce(json_extract(r.input, '$.generation'), 0) IS NOT j.execution_generation LIMIT 1`).get())
    throw new Error("Mismatched execution identity");
  if (app.query(`SELECT 1 FROM history.workflow_runs r
    WHERE (r.status IS NULL OR r.status NOT IN ('completed','failed','cancelled'))
    AND NOT EXISTS (SELECT 1 FROM job_executions e JOIN jobs j ON j.id=e.job_id WHERE e.run_id=r.id) LIMIT 1`).get())
    throw new Error("Unlinked active execution");
  const runState = z.enum(["pending", "running", "sleeping", "waiting", "completed", "cancelled", "failed"]);
  const executionStates = Object.fromEntries(app.query<{ status: string; n: number }, []>(`
    SELECT r.status, count(*) AS n FROM history.workflow_runs r JOIN job_executions e ON e.run_id=r.id
    GROUP BY r.status ORDER BY r.status`).all().map(row => [runState.parse(row.status), row.n]));
  const commands = Object.fromEntries(app.query<{ kind: string; n: number }, []>(
    "SELECT kind, count(*) AS n FROM job_commands GROUP BY kind ORDER BY kind").all()
    .map(row => [z.enum(["cancel", "retry", "enqueue"]).parse(row.kind), row.n]));
  const statuses: Record<string, Record<string, number>> = {};
  const links = app.query<{ type: string; run_id: string | null; pending: number }, []>(`
    SELECT j.type, e.run_id, EXISTS (SELECT 1 FROM job_commands c
      WHERE c.job_id=j.id AND c.generation=j.execution_generation AND c.kind='enqueue') AS pending
    FROM jobs j LEFT JOIN job_executions e ON j.id=e.job_id ORDER BY j.id`).all();
  for (let start = 0; start < links.length; start += 1000) {
    const rows = links.slice(start, start + 1000);
    const runs = reader.readStatuses!(rows.flatMap(row => row.run_id ?? []));
    for (const row of rows) {
      const status = row.run_id ? runs.get(row.run_id) : row.pending ? "outbox" : null;
      if (!status) throw new Error("Job has no readable execution or pending enqueue");
      if (!Object.hasOwn(jobPolicy, row.type)) throw new Error("Unmapped job type");
      const group = statuses[row.type] ??= {};
      group[status] = (group[status] ?? 0) + 1;
    }
  }

  const { cost, latency } = counters(app);
  const reuse = app.query(`SELECT count(*) AS candidates,
    count(json_extract(value_json,'$.outcome.kind')) AS decided,
    count(*) FILTER (WHERE json_extract(value_json,'$.outcome.kind')='seeding') AS seeded
    FROM app_state WHERE key GLOB 'cross-seed:operation:*'`).get();
  const published = app.query("SELECT media, count(*) AS n FROM acquisition_latency_receipts GROUP BY media ORDER BY media").all();
  const operations = schema >= 70 ? app.query("SELECT status, count(*) AS n FROM operations GROUP BY status ORDER BY status").all() : [];
  return {
    schema, lifecycle, bytes: { domain: statSync(domain).size, execution: statSync(execution).size },
    fingerprint: digest.digest("hex"),
    totals: { counts, statuses, executionStates, commands, operations, published, reuse, cost, latency },
  };
}

export function rehearse(domain: string, execution: string) {
  const scratch = mkdtempSync(join(tmpdir(), "podible-restore-"));
  try {
    function restore(name: string) {
      const app = join(scratch, name + ".sqlite");
      const journal = join(scratch, name + "-execution.sqlite");
      copySnapshot(domain, app);
      copySnapshot(execution, journal);
      return { app, journal };
    }
    const work = restore("work");
    const before = inventory(work.app, work.journal);
    {
      using db = new Database(work.app);
      db.exec("PRAGMA foreign_keys=ON");
      const migrate = before.lifecycle === null ? runMigrations : upgradeInstallation;
      migrate(db);
      migrate(db);
    }
    const after = inventory(work.app, work.journal);
    if (after.lifecycle !== (before.lifecycle === null ? null : revision))
      throw new Error("Unexpected lifecycle revision after migration");
    if (after.fingerprint !== before.fingerprint || JSON.stringify(after.totals) !== JSON.stringify(before.totals))
      throw new Error("Ownership or work changed during migration");
    const rollback = restore("rollback");
    const restored = inventory(rollback.app, rollback.journal);
    if (JSON.stringify(restored) !== JSON.stringify(before)) throw new Error("Restored state differs");
    return { from: before.schema, to: after.schema, restored: restored.schema,
      ...(before.lifecycle === null ? {} : {
        lifecycle: { from: before.lifecycle, to: after.lifecycle, restored: restored.lifecycle },
      }),
      bytes: before.bytes, migratedBytes: after.bytes, ...before.totals };
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  const [domain, execution] = Bun.argv.slice(2);
  if (!domain || !execution) throw new Error("Specify standalone app and execution backups");
  try {
    console.log(JSON.stringify(rehearse(domain, execution), null, 2));
  } catch (error) {
    const reason = error instanceof Error ? error.message : "";
    const safe = ["Expected a closed SQLite backup with no sidecars", "Database integrity check failed",
      "Job has no readable execution or pending enqueue", "Unmapped job type",
      "Mismatched execution identity", "Unlinked active execution",
      "Unsupported lifecycle snapshot", "Unexpected lifecycle revision after migration",
      "Ownership or work changed during migration", "Restored state differs"];
    console.error(safe.includes(reason) ? reason : "Rehearsal blocked: check schema, execution links and snapshot integrity.");
    process.exitCode = 1;
  }
}
