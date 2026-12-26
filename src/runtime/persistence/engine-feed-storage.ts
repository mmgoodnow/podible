import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import type { LibraryFormat } from "@podible/application/formats";
import { consumeFeedDecision, type FeedCommit } from "@podible/lifecycle/engine-journal";
import type { JobStore } from "../../db/job-store";

type Recipient = { item: string; job: number; generation: number; delivered: number; busy: number };

export function openOwners(db: Database, items: readonly string[], sourceJobId: number) {
  return typedAll(db, sql<Recipient>`
      SELECT m.item_id AS item, j.id AS job, j.execution_generation AS generation,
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
type Match = { item: string; request: number };
type Command = { request: number; reason: "initial" | "upgrade"; owner?: number; items: string[] };
export function reserveFeed(db: Database, jobs: JobStore, media: LibraryFormat, target: number,
  matches: readonly Match[], commit: FeedCommit) {
  const { changes } = consumeFeedDecision(db, commit);
  if (commit.target !== String(target)) throw Error("Mismatched feed target");
  const matched = new Map(matches.map(row => [row.item, row.request]));
  if (matched.size !== matches.length) throw Error("Duplicate feed item");
  const commands = new Map<string, Command>();
  for (const change of changes) {
    if (change.kind !== "open" && change.kind !== "deliver") continue;
    const request = matched.get(change.item);
    if (!request || !matched.delete(change.item)) throw Error("Unmatched feed item");
    const owner = change.kind === "deliver" ? change.job : undefined;
    const key = JSON.stringify([request, change.reason, owner]);
    const command = commands.get(key) ?? { request, reason: change.reason, owner, items: [] as string[] };
    command.items.push(change.item);
    commands.set(key, command);
  }
  if (matched.size) throw Error("Incomplete feed reservation");
  return [...commands.values()].flatMap(({request, reason, owner, items}) => {
    const rows = media === "tv"
      ? jobs.admit({kind: "tv", requestId: request, episodes: items.map(item => Number(item.split(":")[2])),
          seasons: true, reason}).all
      : media === "movie"
      ? jobs.admit({kind: "movie", targetId: target, requestId: request, reason}).all
      : jobs.admit({kind: "book", bookId: target, formats: [media],
          job: {type: "acquire", bookId: target, payload: {bookId: target, media: [media], considerUpgrade: reason === "upgrade"}}}).all;
    if (!rows.length || rows.some(row => owner === undefined
      ? row.shared : !row.shared || row.acquisition.jobId !== owner))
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
