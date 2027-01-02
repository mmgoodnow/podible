import { installEngineWork } from "./lifecycle/work-upgrade";
import { retireEngineHistory } from "./lifecycle/history-upgrade";
import { installDecisionFacts, installPublicationFacts } from "./lifecycle/publication-upgrade";
import type { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { sql, typedAll, typedGet, typedRun } from "@podible/database";
import { manualSourceHash } from "@podible/application/local-files";
import { z } from "zod";
import { retiredComparisons } from "../job-types";
import { isServiceStage } from "../service-operations";
import { requireCurrentInstallation, revision, videoLinkSchema } from "./lifecycle/installation";
import { validateOperations } from "./service-operations";

// Revision 61 had two identities for one piece of work. A missing or mismatched
// execution is not evidence of completion. Validate the original link before
// transferring its input, and never invent a replacement for a retired writer.
function validExecutionLink(archive: boolean) {
  const historical = archive ? `o.id IS NULL AND EXISTS (
    SELECT 1 FROM terminal_history h WHERE h.job_id=j.id AND h.type=j.type AND h.generation=j.execution_generation
      AND h.run_id=e.run_id AND h.status IN ('succeeded','failed','cancelled'))` : "0";
  return `(e.owner_token IS NULL AND e.run_id IS NOT NULL AND ((${historical}) OR (
    o.kind IS j.type AND o.id IS ('job:' || j.type || ':' || j.id || ':' || j.execution_generation)
    AND json_type(o.input_json, '$.v') IS 'integer'
    AND json_type(o.input_json, '$.jobId') IS 'integer'
    AND json_type(o.input_json, '$.generation') IS 'integer'
    AND (SELECT count(*) FROM json_each(o.input_json)) = 3
    AND json_extract(o.input_json, '$.v') IS 1
    AND json_extract(o.input_json, '$.jobId') IS j.id
    AND json_extract(o.input_json, '$.generation') IS j.execution_generation)))`;
}


function validatePrevious(db: Database, archived: boolean) {
  if (!typedGet(db, sql`SELECT count(*) FROM operation_cutover HAVING count(*)=1 AND min(version)=1`) ||
      typedGet(db, sql`SELECT 1 FROM job_commands LIMIT 1`) ||
      typedGet(db, sql`SELECT 1 FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id
        LEFT JOIN operations o ON o.id=e.run_id WHERE NOT ${sql.raw(validExecutionLink(archived))} LIMIT 1`) ||
      typedGet(db, sql`SELECT 1 FROM operations o WHERE o.id LIKE 'job:%'
        AND o.status NOT IN ('done','cancelled') AND NOT EXISTS (
          SELECT 1 FROM job_executions e WHERE e.run_id=o.id) LIMIT 1`))
    throw Error("Unconverted jobs or commands prevent operation upgrade");
  const live = typedAll(db, sql<{kind:string;stage:string}>`SELECT DISTINCT kind,stage FROM operations
    WHERE id LIKE 'job:%' AND status NOT IN ('done','cancelled')`);
  for (const {kind,stage} of live) {
    if (kind==="import" && stage==="import") continue; // verified below before any schema changes
    if (!isServiceStage(kind,stage) && !retiredComparisons.some(name => name === kind))
      throw Error(`Cannot upgrade unfinished writer ${kind}/${stage}. Finish it with the previous build.`);
  }
}

// Only a never-started, independently verified local selection can move
// from the old import protocol to local_files. A torrent, review, partially
// published destination or ambiguous claim must finish on the prior build.
const localSelection = z.object({
  basePath:z.string().min(1), selectedPaths:z.array(z.string().min(1)).min(1),
  localProof:z.string().min(1), localKey:z.string().min(1), infoHash:z.string().length(40),
}).strict();

function localImports(db: Database) {
  const imports = typedAll(db,sql<{id:number;book:number;media:string|null;payload:string|null;hash:string;path:string}>`
    SELECT j.id,j.book_id AS book,b.media_type AS media,j.payload_json AS payload,b.info_hash AS hash,b.url AS path
    FROM jobs j JOIN job_executions e ON j.id=e.job_id JOIN operations o ON o.id=e.run_id
    LEFT JOIN book_offers b ON b.id=j.release_id AND b.book_id=j.book_id
      AND o.status='ready' AND o.failures=0 AND o.state_json IS NULL AND j.execution_generation=0
      AND EXISTS (SELECT 1 FROM lifecycle_release_sources s JOIN lifecycle_releases r ON r.id=s.release_id
        JOIN lifecycle_contributions c ON c.acquisition_id=s.acquisition_id AND c.release_id=s.release_id
        WHERE s.release_id='book:'||b.id AND s.acquisition_id=j.acquisition_id AND r.provider='manual'
          AND s.authority='independent' AND s.reason='manual' AND s.phase='downloaded'
          AND c.job_id=j.id AND c.purpose='allocate' AND c.version_id IS NULL AND c.transfer_id IS NULL)
      AND NOT EXISTS (SELECT 1 FROM assets WHERE source_release_id=b.id)
      AND NOT EXISTS (SELECT 1 FROM jobs other WHERE other.release_id=b.id AND other.id<>j.id)
    WHERE j.type='import' AND o.status NOT IN ('done','cancelled')`);
  return imports.map(({id,book,media,payload,hash,path}) => {
    const {data} = localSelection.safeParse(JSON.parse(payload ?? "null"));
    if (!data || (media!=="audio" && media!=="ebook") || data.basePath!==path || hash!==data.infoHash ||
        manualSourceHash(book,media,data.localKey,data)!==hash)
      throw Error(`Cannot upgrade unfinished import ${id}. Finish it with the previous build.`);
    return {id,selection:JSON.stringify({...data,mediaType:media})};
  });
}

function convert(db: Database) {
  const archived = !!typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'`);
  validatePrevious(db, archived);
  const local = localImports(db);
  const catalog = readFileSync(new URL("./catalog.sql", import.meta.url), "utf8");
  const storage = catalog.match(/-- Operation storage([\s\S]*?)-- End operation storage/)?.[1];
  const bindings = catalog.match(/CREATE TRIGGER eviction_bindings[\s\S]*?(?=CREATE TRIGGER eviction_resource_delete)/)?.[0];
  if (!storage || !bindings) throw Error("Missing operation schema");
  const highWater = typedGet(db, sql<{receipt:number}>`SELECT max(
    COALESCE((SELECT seq FROM sqlite_sequence WHERE name='jobs'),0),
    COALESCE((SELECT max(id) FROM jobs),0)) AS receipt`)!.receipt;

  // SQLite rewrites *all* referencing foreign keys on these two renames,
  // including historical tables no longer installed by a fresh build. The
  // connection is exclusively writing and checks the result before commit.
  db.exec(`DROP TRIGGER eviction_bindings;
    DROP TRIGGER eviction_job_delete;
    DROP TRIGGER eviction_job_update;
    ALTER TABLE operations RENAME TO previous_operations;
    DROP INDEX operations_due;
    DROP INDEX operations_history;
    CREATE TEMP TABLE previous_receipts (
      id INTEGER PRIMARY KEY, type TEXT, book_id INTEGER, release_id INTEGER, acquisition_id TEXT, payload_json TEXT,
      max_attempts INTEGER, created_at TEXT, dedupe_key TEXT, execution_generation INTEGER, run_id TEXT UNIQUE);`);
  typedRun(db,sql`INSERT INTO previous_receipts
    SELECT j.id,j.type,j.book_id,j.release_id,j.acquisition_id,j.payload_json,j.max_attempts,j.created_at,
      j.dedupe_key,j.execution_generation,e.run_id FROM jobs j JOIN job_executions e ON e.job_id=j.id`);
  db.exec(`DROP TABLE job_commands;
    DROP TABLE job_executions;
    ALTER TABLE jobs RENAME COLUMN id TO receipt;
    ALTER TABLE jobs RENAME TO operations;
    DROP TABLE operations;`);
  db.exec(storage);
  const fields = sql`receipt,id,kind,created_at,book_id,release_id,acquisition_id,dedupe_key,generation,max_attempts,input_json`;
  const values = sql`j.id,j.run_id,j.type,j.created_at,j.book_id,j.release_id,j.acquisition_id,j.dedupe_key,
    j.execution_generation,j.max_attempts,COALESCE(j.payload_json,'null')`;
  typedRun(db,sql`INSERT INTO operations(${fields},stage,status,due_ms,updated_ms,failures,failure,wake_seq,lease,state_json)
    SELECT ${values},o.stage,o.status,o.due_ms,o.updated_ms,o.failures,o.failure,o.wake_seq,o.lease,o.state_json
    FROM previous_receipts j JOIN previous_operations o ON o.id=j.run_id`);
  for (const {id,selection} of local) {
    if (!typedRun(db,sql`UPDATE operations SET kind='local_files',stage='verify',input_json=${selection}
      WHERE receipt=${id} AND kind='import' AND stage='import' AND status='ready'`).changes)
      throw Error("Missing local import receipt");
  }
  if (archived) typedRun(db,sql`INSERT INTO operations(${fields},stage,status,due_ms,updated_ms,failures,failure,state_json)
    SELECT ${values},'archived',CASE h.status WHEN 'succeeded' THEN 'done' ELSE h.status END,
      0,coalesce(round(unixepoch(h.updated_at,'subsec')*1000),0),
      max(h.attempt_count-(h.status='succeeded'),0),h.error,h.failure_json
    FROM previous_receipts j JOIN terminal_history h ON h.run_id=j.run_id
    WHERE NOT EXISTS (SELECT 1 FROM operations o WHERE o.receipt=j.id)`);
  if (typedGet(db, sql`SELECT 1 FROM previous_receipts j LEFT JOIN operations o ON o.receipt=j.id
    WHERE o.id IS NOT j.run_id LIMIT 1`)) throw Error("Missing operation receipt");

  // Never recycle a pruned receipt, including when the old queue is empty.
  typedRun(db,sql`INSERT INTO sqlite_sequence(name,seq) SELECT 'operations',${highWater}
    WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence WHERE name='operations')`);
  typedRun(db,sql`UPDATE sqlite_sequence SET seq=max(seq,${highWater}) WHERE name='operations'`);
  // Detached terminal generations have no public receipt. Keep their original
  // checkpoint and outcome as inactive history, never an executable link.
  typedRun(db,sql`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms,failures,failure,wake_seq,lease,state_json)
    SELECT o.id,o.kind,o.stage,CASE WHEN o.id LIKE 'job:%' THEN 'null' ELSE o.input_json END,
      o.status,o.due_ms,o.updated_ms,o.failures,o.failure,o.wake_seq,o.lease,o.state_json
    FROM previous_operations o WHERE NOT EXISTS (
      SELECT 1 FROM previous_receipts r WHERE r.run_id=o.id) ORDER BY o.id`);
  if (typedGet(db,sql`SELECT 1 FROM previous_operations p LEFT JOIN operations o ON o.id=p.id
      WHERE o.id IS NULL LIMIT 1`)) throw Error("Lost operation during upgrade");
  db.exec("DROP TABLE previous_operations; DROP TABLE previous_receipts;");
  for (const kind of retiredComparisons)
    typedRun(db,sql`UPDATE operations SET status='cancelled',lease=NULL WHERE kind=${kind} AND status IN ('ready','running','waiting')`);
  db.exec(bindings);
  if (typedGet(db, sql`SELECT 1 FROM sqlite_schema s,pragma_foreign_key_list(s.name) f
    WHERE s.type='table' AND (f."table"='jobs' OR (f."table"='operations' AND f."to"<>'receipt')) LIMIT 1`))
    throw Error("Unconverted receipt reference");
  validateOperations(db);
}

export function upgradeOperations(db: Database) {
  const previous = () => !!typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'`)
    && typedGet(db, sql<{revision:number}>`SELECT revision FROM lifecycle_installation WHERE revision IN (61,62,63,64,65,66,67,68)`);
  if (!previous()) return;
  if (db.inTransaction) throw Error("Operation upgrade requires its own transaction");
  db.exec("PRAGMA foreign_keys=OFF");
  try {
    db.transaction(() => {
      const prior = previous();
      if (!prior) return; // A concurrent starter finished first.
      requireCurrentInstallation(db,prior.revision);
      if (typedGet(db,sql`PRAGMA foreign_key_check`)) throw Error("Invalid reference before operation upgrade");
      if (prior.revision===61) convert(db);
      if (prior.revision<63) installPublicationFacts(db);
      if (prior.revision<64) db.exec(videoLinkSchema);
      if (prior.revision<65) installDecisionFacts(db);
      if (prior.revision<67) installEngineWork(db,prior.revision);
      if (prior.revision<68) retireEngineHistory(db);
      if (prior.revision>=64) db.exec("ALTER TABLE video_playback_links ADD COLUMN source_seal TEXT");
      typedRun(db,sql`UPDATE lifecycle_installation SET revision=${revision}`);
      requireCurrentInstallation(db);
      if (typedGet(db,sql`PRAGMA foreign_key_check`)) throw Error("Invalid reference after operation upgrade");
    }).immediate();
  } finally {
    db.exec("PRAGMA foreign_keys=ON");
  }
}
