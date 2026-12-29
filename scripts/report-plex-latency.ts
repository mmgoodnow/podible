import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import { observedTransfer } from "../src/db/lifecycle/playback-record";
import { snapshotVideo } from "./snapshot-video";
import { versionHistory } from "../src/db/lifecycle/video-versions";
import { Database, constants } from "bun:sqlite";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { savedCompletionTime } from "../src/media/acquisition-latency";

const { values } = parseArgs({ options: {
  db: { type: "string" }, limit: { type: "string", default: "10" }, since: { type: "string" },
  "execution-db": { type: "string" },
} });
const limit = Number(values.limit);
const since = values.since ? Date.parse(values.since) : null;
if (!values.db || !Number.isSafeInteger(limit) || limit < 1 || limit > 100 || (since !== null && !Number.isFinite(since)))
  throw new Error("Usage: bun run scripts/report-plex-latency.ts --db PATH [--execution-db PATH] [--limit 10] [--since ISO_DATE]");

type Receipt = { acquisitionId: number; versionId: number; jobId: number | null; reason: string; queuedAt: string; readyAt: string; publishingAt: string | null; observation: string | null };
using db = new Database(values.db, constants.SQLITE_OPEN_READONLY | constants.SQLITE_OPEN_URI);
if (values["execution-db"]) {
  const uri = pathToFileURL(values["execution-db"]);
  uri.searchParams.set("mode", "ro");
  typedRun(db, sql`ATTACH DATABASE ${uri.toString()} AS execution`);
}
db.exec("PRAGMA query_only=ON; PRAGMA busy_timeout=2000");

const receiptPhases = {
  seal_files: new Set(["canonical-seal:read-reservation", "canonical-seal:preflight", "canonical-seal:daemon",
    "canonical-seal:verify", "canonical-seal:persist"]),
  publication_attempt: new Set(["publication:arm", "publication:mutex-wait", "publication:stage", "publication:reconcile",
    "publication:scan", "publication:verify", "publication:promote", "publication:rollback", "publication:cleanup", "publication:complete"]),
};

function readPhaseReceipt(output: string | null, phase: keyof typeof receiptPhases, complete: number, fromMs: number, toMs: number) {
  if (!output) return [];
  let receipt: { phases?: unknown } | null;
  try { receipt = JSON.parse(output); } catch { return []; }
  if (!Array.isArray(receipt?.phases)) return [];
  return receipt.phases.slice(0, 12).flatMap(item => {
    if (!item || typeof item.name !== "string" || !receiptPhases[phase].has(item.name) ||
      !Number.isSafeInteger(item.startedAt) || !Number.isSafeInteger(item.finishedAt)) return [];
    const start = Math.max(fromMs, item.startedAt - complete), end = Math.min(toMs, item.finishedAt - complete);
    return end > start ? [{ phase: item.name as string, fromMs: start, toMs: end }] : [];
  });
}

function readTimeline(job: number, complete: number, ready: number) {
  const steps = typedAll(db, sql<{ name: string; kind: string; start: number; end: number; output: string | null }>`
    SELECT s.name,s.kind,s.started_at AS start,s.updated_at AS end,
      CASE WHEN s.kind='step' AND (s.name LIKE '%:seal-download' OR s.name GLOB '*:plex-publication:[0-9]*')
        AND length(s.output)<=8192 THEN s.output END AS output
    FROM job_executions j JOIN execution.workflow_steps s ON s.run_id=j.run_id
    WHERE j.job_id=${job} AND s.status='completed' AND s.updated_at>=${complete} AND s.started_at<=${ready}
    ORDER BY s.started_at,s.created_at LIMIT 401
  `);
  const segments = steps.slice(0, 400).flatMap(({ name, kind, start, end, output }) => {
    const phase = /:plex-publication:\d+$/.test(name) ? "publication_attempt"
      : /:plex-publication:\d+:event:\d+$/.test(name) && kind === "wait" ? "wait_for_plex_event"
      : /:completion:\d+:inspect$/.test(name) ? "read_torrent_completion"
      : /:seal-download$/.test(name) ? "seal_files"
      : /:probe(?::\d+)?$/.test(name) ? "probe_file"
      : /:inspect$/.test(name) ? "review_import"
      : /:adopt(?::\d+)?$/.test(name) ? "adopt_file"
      : /:adopt-group:\d+$/.test(name) ? "adopt_file_group"
      : /:version$/.test(name) ? "record_version"
      : /:cross-seed-copies$/.test(name) ? "queue_cross_seed_copies"
      : null;
    const fromMs = Math.max(complete, start) - complete;
    const toMs = Math.min(ready, end) - complete;
    if (!phase || toMs < fromMs) return [];
    const subphases = phase === "seal_files" || phase === "publication_attempt"
      ? readPhaseReceipt(output, phase, complete, fromMs, toMs) : [];
    return [{ phase, fromMs, toMs, ...(subphases.length ? { subphases } : {}) }];
  });
  return { segments, truncated: steps.length > 400 };
}

const report = db.transaction(() => (["movie", "tv"] as const).map(media => {
  const { attempts, transfers, shared } = snapshotVideo(db,media);
  // Immutable snapshots may predate the writable installation revision.
  const revision = shared ? typedGet(db, dbSql.selectFrom("lifecycle_installation").select("revision"))!.revision : 0;
  // Starting at revision 63, the worker records sealed observations for each contributor.
  const live = revision >= 63;
  const attachment = revision >= 9
    ? sql`JOIN lifecycle_acquisition_transfers d ON d.acquisition_id=origin.acquisition_id AND d.transfer_id=origin.transfer_id`
    : sql`JOIN ${sql.raw(transfers)} d ON d.acquisition_id=a.id AND d.torrent_id=t.id`;
  const keys = sql.table(shared ? `${media}_version_keys` : `${media}_versions`);
  const history = shared ? sql.raw(versionHistory(media))
    : sql`(SELECT id AS version_id,acquisition_id,created_at FROM ${keys})`;
  const source = shared
    ? sql`JOIN ${sql.table(revision >= 55 ? "lifecycle_version_origins" : "lifecycle_version_transfers")} origin
        ON origin.version_id=${media}||':'||v.id AND origin.acquisition_id=${media}||':'||a.id
        AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds hold WHERE hold.version_id=origin.version_id)
      ${revision >= 45
        ? sql`JOIN lifecycle_transfers t ON t.id=origin.transfer_id AND t.registration_id IS NOT NULL`
        : sql`JOIN torrent_keys t ON t.transfer_id=origin.transfer_id`}`
    : media === "movie" ? sql`JOIN app_state pin ON pin.key='release-health:movie-version-source:'||v.id
      JOIN media_torrents t ON t.id=json_extract(pin.value_json,'$.id')`
      : sql`JOIN media_torrents t ON t.client_id=json_extract(v.facts_json,'$.source.ref.clientId')
        AND t.native_id=json_extract(v.facts_json,'$.source.ref.nativeId')`;
  const prefix = media === "movie" ? "published:" : "tv-published:";
  const tvAttempt = sql`json_extract(v.facts_json,'$.attemptKey')`;
  const matchAttempt = live ? sql`AND published.event_key=${media}||':'||a.id||':publishing'`
    : media === "tv" ? sql`AND (${tvAttempt} IS NULL OR published.event_key =
    'tv-acquisition:'||a.id||':'||
    CASE WHEN ${tvAttempt} GLOB 'tv:attempt:*' THEN substr(${tvAttempt},12) ELSE ${tvAttempt} END||':publishing')` : sql``;
  const events = sql.table(`${media}_events`);
  const cutoff = since === null ? null : new Date(since).toISOString();
  const historicalJobs = revision>=9 && !!typedGet(db,sql`SELECT 1 FROM sqlite_schema WHERE name='jobs'`);
  const job = historicalJobs ? sql`(SELECT CASE WHEN count(*)=1 THEN min(j.id) END FROM jobs j
    WHERE j.acquisition_id=${media}||':'||a.id)` : sql`a.job_id`;
  const rows = typedAll(db, sql<Receipt>`
    SELECT a.id AS acquisitionId,v.id AS versionId,${job} AS jobId,a.reason,a.created_at AS queuedAt,ready.created_at AS readyAt,
      (SELECT CASE WHEN count(*)=1 THEN min(published.created_at) END FROM ${events} published
       WHERE published.target_id=a.target_id AND published.acquisition_id=a.id
         AND published.stage='publishing' AND published.id<ready.id ${matchAttempt}) AS publishingAt,
      ${live ? sql`json_group_array(DISTINCT origin.transfer_id)` : sql`t.observation_json`} AS observation
    FROM ${sql.raw(attempts)} a JOIN ${history} h ON h.acquisition_id=a.id
    JOIN ${keys} v ON v.id=h.version_id
    JOIN acquisition_latency_receipts r ON r.media=${media} AND r.acquisition_id=a.id
    JOIN ${events} ready ON ready.event_key=${prefix}||a.target_id||':'||v.id AND ready.stage='available'
      ${live ? sql`AND ready.target_id=a.target_id AND ready.acquisition_id=a.id` : sql``}
    ${source}
    ${attachment}
    WHERE (${cutoff} IS NULL OR ready.created_at>=${cutoff})
    ${live ? sql`GROUP BY a.id,v.id,ready.id
      HAVING count(*)=(SELECT count(*) FROM lifecycle_version_origins o WHERE o.version_id=origin.version_id)` : sql``}
    ORDER BY ready.created_at DESC,ready.id DESC LIMIT ${limit * 10}
  `);
  const targetMs = media === "movie" ? 12_000 : 20_000;
  const samples = rows.flatMap(({ observation, jobId, ...row }) => {
    let completeAt: string|null;
    if (live) {
      const contributors:string[]=JSON.parse(observation!);
      const times=contributors.map(id=>Date.parse(observedTransfer(db,media+":"+row.acquisitionId,id)?.completedAt ?? ""));
      completeAt=times.length && times.every(Number.isFinite) ? new Date(Math.max(...times)).toISOString() : null;
    } else completeAt=savedCompletionTime(observation);
    const complete = Date.parse(completeAt ?? ""), publish = Date.parse(row.publishingAt ?? ""), ready = Date.parse(row.readyAt);
    if (!(Date.parse(row.queuedAt) <= complete && complete <= publish && publish <= ready)) return [];
    return [{ ...row, completeAt, preparationMs: publish - complete, publicationMs: ready - publish,
      totalMs: ready - complete, underTarget: ready - complete < targetMs,
      ...(values["execution-db"] ? { timeline: jobId === null ? null : readTimeline(jobId, complete, ready) } : {}) }];
  }).slice(0, limit);
  return { media, targetMs, candidatesExamined: rows.length, samples };
}))();
console.log(JSON.stringify({ kind: "recorded-download-to-verified-plex", generatedAt: new Date().toISOString(), report }, null, 2));
