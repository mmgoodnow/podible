import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import { libraryFormats, type LibraryFormat } from "@podible/application/formats";
import { reservationManifest } from "@podible/lifecycle/store";
import { scopes } from "./engine-feed-targets";
import { consumeAssignments, type Commit } from "@podible/lifecycle/engine-journal";
import type { JobStore } from "../../db/job-store";

type Recipient = { item: string; owner: string; job: number; generation: number; delivered: number; busy: number };

export function openOwners(db: Database, items: readonly string[], sourceJobId: number) {
  return typedAll(db, sql<Recipient>`
      SELECT m.item_id AS item, a.id AS owner, j.id AS job, j.execution_generation AS generation,
        EXISTS(SELECT 1 FROM lifecycle_engine_deliveries d WHERE d.source_job_id=${sourceJobId}
          AND d.job_id=j.id) AS delivered,
        (a.status='open' AND o.status IN ('running','ready','waiting')
          AND (o.status='running' OR last.turn IS NOT NULL)
          AND last.decision->>'$.effects[0].action.kind' IS NOT 'search'
          AND coalesce(CASE WHEN o.status IN ('waiting','ready') AND o.state_json->>'$.turn'=last.turn
            THEN o.state_json->>'$.wake' END,'')
            NOT IN ('retry','transfer-poll')) AS busy
      FROM lifecycle_acquisition_items m JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
      JOIN jobs j ON j.acquisition_id=a.id
      LEFT JOIN job_executions e ON e.job_id=j.id LEFT JOIN operations o ON o.id=e.run_id
      LEFT JOIN lifecycle_engine_events last ON last.job_id=j.id AND last.generation=j.execution_generation
        AND last.turn=(SELECT MAX(turn) FROM lifecycle_engine_events
          WHERE job_id=j.id AND generation=j.execution_generation)
      WHERE m.item_id IN (SELECT value FROM json_each(${JSON.stringify(items)}))
        AND m.reserved=1 AND (a.status='open' OR delivered=1)`);
}

// Translate the engine's exact changes into existing storage keys. Never
// broaden a reservation by merging new work with an existing grant.
type Match = { item: string; request: number|null };
type Command = { request: number; reason: "initial" | "upgrade"; owner?: string; items: string[] };
export function projectAssignments(db: Database, jobs: JobStore, media: LibraryFormat, target: number,
  matches: readonly Match[], commit: Commit) {
  const changes = consumeAssignments(db, commit);
  if (commit.target !== String(target)) throw Error("Mismatched feed target");
  const matched = new Map(matches.map(row => [row.item, row.request]));
  if (matched.size !== matches.length) throw Error("Duplicate feed item");
  const commands = new Map<string, Command>();
  for (const change of changes) {
    const request = matched.get(change.item);
    if (!request || !matched.delete(change.item)) throw Error("Unmatched feed item");
    const owner = change.owner;
    const key = JSON.stringify([request, change.reason, owner]);
    const command = commands.get(key) ?? { request, reason: change.reason, owner, items: [] as string[] };
    command.items.push(change.item);
    commands.set(key, command);
  }
  if (matched.size) throw Error("Incomplete feed reservation");
  return reserveItems(db,jobs,media,target,[...commands.values()]);
}

// The published reservation is immutable. Only the uncovered items named in
// the same committed activation can continue. Recheck current demand, without
// asking a format-specific planner to decide what else should be acquired.
export function projectContinuation(db: Database, jobs: JobStore, jobId: number, generation: number) {
  if (!db.inTransaction) throw Error("Unfenced continuation");
  const rows = typedAll(db, sql<{item: string; format: string; work: string; target: number}>`
    SELECT i.id AS item, i.format, i.work_id AS work, CAST(substr(i.id,instr(i.id,':')+1) AS INTEGER) AS target
    FROM lifecycle_engine_events e JOIN jobs j ON j.id=e.job_id AND j.execution_generation=e.generation
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN json_each(e.decision,'$.changes') c
    JOIN json_each(c.value,'$.acquisition.remainingItems') part
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id AND m.item_id=part.value AND m.reserved=1
    JOIN lifecycle_items i ON i.id=m.item_id
    WHERE j.id=${jobId} AND e.generation=${generation} AND c.value->>'$.kind'='set-acquisition'
      AND c.value->>'$.acquisition.phase'='satisfied'
      AND a.status='finished' AND a.authority='request' AND a.required_request_id IS NULL
      AND a.reservation_manifest=${sql.raw(reservationManifest)}
      AND EXISTS (SELECT 1 FROM lifecycle_publications p JOIN json_each(e.decision,'$.changes') activation
        ON activation.value->>'$.kind'='activate' AND activation.value->>'$.item'=p.item_id
        WHERE p.publisher_id=a.id AND p.status='active')
    ORDER BY i.id`);
  const media = libraryFormats.find(format => format === rows[0]?.format);
  const target = rows[0]?.target;
  const work = rows[0]?.work;
  if (!media || !target || !work || rows.some(r => r.target !== target || r.format !== media || r.work !== work))
    throw Error("Missing or mixed continuation grant");
  const claims = scopes(db, media, [work]).get(target) ?? [];
  const batches = new Map<number, string[]>();
  for (const {item} of rows) {
    const request = claims.find(c => c.item === item)?.request;
    if (request == null) continue;
    const items = batches.get(request) ?? [];
    items.push(item);
    batches.set(request, items);
  }
  reserveItems(db, jobs, media, target,
    [...batches].map(([request, items]) => ({request, items, reason:"recovery"})));
}

function reserveItems(db: Database, jobs: JobStore, media: LibraryFormat, target: number,
  commands: readonly (Omit<Command,"reason">&{reason: Command["reason"]|"recovery"})[]) {
  if (!db.inTransaction) throw Error("Unfenced item reservation");
  return commands.flatMap(({request, reason, owner, items}) => {
    const rows = media === "tv"
      ? jobs.admit({kind: "tv", requestId: request, episodes: items.map(item => Number(item.split(":")[2])),
          seasons: true, reason}).all
      : media === "movie"
      ? jobs.admit({kind: "movie", targetId: target, requestId: request, reason}).all
      : jobs.admit({kind: "book", bookId: target, formats: [media],
          job: {type: "acquire", bookId: target, payload: {bookId: target, media: [media], considerUpgrade: reason === "upgrade"}}}).all;
    if (!rows.length || rows.some(row => owner === undefined
      ? row.shared : !row.shared || row.acquisition.id !== owner))
      throw Error("Changed feed owner");
    const reserved = typedAll(db, sql<{item:string}>`
      SELECT m.item_id AS item FROM lifecycle_acquisition_items m JOIN jobs j ON j.acquisition_id=m.acquisition_id
      WHERE j.id IN (SELECT value FROM json_each(${JSON.stringify(rows.map(r => r.acquisition.jobId))})) AND m.reserved=1`);
    const actual = new Set(reserved.map(r => r.item));
    if (items.some(id => !actual.has(id)) || (owner === undefined && actual.size !== items.length))
      throw Error("Changed feed coverage");
    return rows;
  });
}
