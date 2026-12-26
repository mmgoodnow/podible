import { sql, typedAll, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { Decision, Event, FeedState, FeedInput, FeedDecision } from "@podible/engine/values/engine";

// One input and (once committed) one decision per turn. The next input is
// persisted before evaluation, so a lost lease cannot erase a client receipt.
// Provider material is separate from the engine's argument and evidence log.
export const journalSchema = `
  CREATE TABLE lifecycle_engine_feed_decisions (
    id INTEGER PRIMARY KEY,
    source_job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    target TEXT NOT NULL,
    state TEXT NOT NULL CHECK(json_valid(state)),
    input TEXT NOT NULL CHECK(json_valid(input)),
    decision TEXT NOT NULL CHECK(json_valid(decision))
  ) STRICT;
  CREATE INDEX lifecycle_engine_feed_history ON lifecycle_engine_feed_decisions(source_job_id, target);
  CREATE TABLE lifecycle_engine_deliveries (
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    source_job_id INTEGER NOT NULL REFERENCES jobs(id),
    PRIMARY KEY(job_id,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_dispatch ON lifecycle_engine_deliveries(source_job_id,job_id);
  CREATE TABLE lifecycle_engine_events (
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE, generation INTEGER NOT NULL,
    turn INTEGER NOT NULL, at TEXT NOT NULL, event TEXT NOT NULL CHECK(json_valid(event)),
    facts TEXT CHECK(json_valid(facts)), metainfo BLOB, decision TEXT CHECK(json_valid(decision)),
    PRIMARY KEY (job_id, generation, turn)
  ) STRICT;`;

// Journal no-ops as well. A receipt exists only during this synchronous
// callback inside the source job's transaction. A failed apply rolls back
// the journal, reservation, and subsequent delivery together.
const pending = new WeakMap<FeedCommit, {db: Database; recorded: string}>();
export type FeedCommit = Readonly<{ decision: FeedDecision; sourceJobId: number; target: string }>;
export function recordFeedDecision<T>(db: Database, sourceJobId: number, target: string,
  state: FeedState, input: FeedInput, decision: FeedDecision, apply: (commit: FeedCommit) => T): T {
  if (!db.inTransaction) throw Error("Unfenced feed evaluation");
  const recorded = JSON.stringify(decision);
  typedRun(db, sql`INSERT INTO lifecycle_engine_feed_decisions(source_job_id,target,state,input,decision)
    VALUES(${sourceJobId},${target},${JSON.stringify(state)},${JSON.stringify(input)},${recorded})`);
  const commit = Object.freeze({ sourceJobId, target, decision });
  pending.set(commit, {db, recorded});
  try {
    const result = apply(commit);
    if (result instanceof Promise) throw Error("Asynchronous feed reservation");
    return result;
  } finally {
    pending.delete(commit);
  }
}

export function consumeFeedDecision(db: Database, commit: FeedCommit) {
  const context = pending.get(commit);
  pending.delete(commit);
  if (!db.inTransaction || context?.db !== db || context.recorded !== JSON.stringify(commit.decision))
    throw Error("Stale feed evaluation");
  return JSON.parse(context.recorded) as FeedDecision;
}

// An inbox row may interest more than one acquisition. Retain the association
// in the same commit that reserves or wakes the individual writer.
export function assignFeed(db: Database, jobId: number, sourceJobId: number, ids: number[]) {
  if (!db.inTransaction) throw Error("Unfenced feed assignment");
  typedRun(db, sql`INSERT INTO lifecycle_engine_deliveries(job_id,release_id,source_job_id)
    SELECT ${jobId},value,${sourceJobId} FROM json_each(${JSON.stringify(ids)}) WHERE true
    ON CONFLICT(job_id,release_id) DO NOTHING`);
}

export function journal(db: Database, jobId: number, generation: number) {
  type Row = {turn:number; at:string; event:string; facts:string|null; metainfo:Uint8Array|null; decision:string|null};
  function append(turn:number, event:Event, facts?:object, metainfo?:Uint8Array) {
    if (!db.inTransaction) throw Error("Unfenced engine observation");
    typedRun(db, sql`INSERT INTO lifecycle_engine_events(job_id,generation,turn,at,event,facts,metainfo)
      VALUES(${jobId},${generation},${turn},${new Date().toISOString()},${JSON.stringify(event)},
        ${facts ? JSON.stringify(facts) : null},${metainfo ?? null})`);
  }
  function commit(turn:number, decision:Decision) {
    if (!db.inTransaction) throw Error("Unfenced engine decision");
    const result = typedRun(db, sql`UPDATE lifecycle_engine_events SET decision=${JSON.stringify(decision)}
      WHERE job_id=${jobId} AND generation=${generation} AND turn=${turn} AND decision IS NULL`);
    if (result.changes !== 1) throw Error("Stale lifecycle decision");
  }
  function read() {
    return typedAll(db, sql<Row>`SELECT turn,at,event,facts,metainfo,decision
      FROM lifecycle_engine_events WHERE job_id=${jobId} AND generation=${generation} ORDER BY turn`);
  }
  return { append, commit, read };
}
