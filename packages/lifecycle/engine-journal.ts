import { sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { Decision, Event, Facts, Input } from "@podible/engine/values/engine";

// Every decision has an event identity. The optional job and generation
// columns locate a running transport; deleting one cannot erase evidence.
export const journalSchema = `
  CREATE TABLE lifecycle_engine_events (
    id INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
    at TEXT NOT NULL, event TEXT NOT NULL CHECK(json_valid(event)),
    state TEXT CHECK(json_valid(state)), decision TEXT CHECK(json_valid(decision)),
    facts TEXT CHECK(json_valid(facts)), metainfo BLOB,
    job_id INTEGER, generation INTEGER, turn INTEGER,
    source_job_id INTEGER, target TEXT,
    UNIQUE(job_id,generation,turn),
    CHECK((job_id IS NULL AND generation IS NULL AND turn IS NULL)
      OR (job_id IS NOT NULL AND generation IS NOT NULL AND turn IS NOT NULL))
  ) STRICT;
  CREATE INDEX lifecycle_engine_history ON lifecycle_engine_events(source_job_id,target);
  CREATE TABLE lifecycle_engine_deliveries (
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    source_job_id INTEGER NOT NULL REFERENCES jobs(id),
    event_id TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id),
    PRIMARY KEY(job_id,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_dispatch ON lifecycle_engine_deliveries(source_job_id,job_id);
  CREATE TABLE lifecycle_engine_terms (
    term TEXT NOT NULL, media TEXT NOT NULL, release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    page TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id),
    PRIMARY KEY(media,term,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_neighbors ON lifecycle_engine_terms(page,media,release_id);
  CREATE TABLE lifecycle_engine_readings (
    evidence TEXT PRIMARY KEY, event_id TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id)
  ) STRICT;`;

export type Origin = { sourceJobId?: number; target?: string };
type Turn = { jobId:number; generation:number; turn:number; facts?:object; metainfo?:Uint8Array };
export function appendEvent(db: Database, input: Input, origin: Origin = {}, turn?: Turn) {
  if (!db.inTransaction) throw Error("Unfenced engine observation");
  typedRun(db, sql`INSERT INTO lifecycle_engine_events
    (event_id,at,event,source_job_id,target,job_id,generation,turn,facts,metainfo)
    VALUES(${input.id},${input.at},${JSON.stringify(input.event)},${origin.sourceJobId ?? null},${origin.target ?? null},
      ${turn?.jobId ?? null},${turn?.generation ?? null},${turn?.turn ?? null},
      ${turn?.facts ? JSON.stringify(turn.facts) : null},${turn?.metainfo ?? null})`);
}

export function recorded(db: Database, input: Input) {
  const row = typedGet(db, sql<{at:string; event:string; decision:string|null}>`
    SELECT at,event,decision FROM lifecycle_engine_events WHERE event_id=${input.id}`);
  if (row && (row.at !== input.at || row.event !== JSON.stringify(input.event)))
    throw Error("Changed event identity");
  return row && { decision: row.decision ? JSON.parse(row.decision) as Decision : null };
}

// A projection can consume an exact assignment only once in the transaction
// that recorded it. Runtime identity and the serialized bytes both matter.
export type Commit = Readonly<{ id: string; decision: Decision; sourceJobId?: number; target?: string }>;
const active = new WeakMap<Commit,{db:Database; bytes:string; consumed:boolean}>();
export function consumeAssignments(db: Database, commit: Commit) {
  const saved = active.get(commit);
  if (!db.inTransaction || saved?.db !== db || saved.consumed || saved.bytes !== JSON.stringify(commit.decision))
    throw Error("Stale engine authorization");
  const changes=(JSON.parse(saved.bytes) as Decision).changes.filter(c => c.kind === "assign");
  if (!changes.length) throw Error("Empty assignment");
  saved.consumed=true;
  return changes;
}

export function commitEvent(db: Database, input: Input, facts: Facts, decision: Decision, project: (commit:Commit)=>void) {
  if (!db.inTransaction) throw Error("Unfenced engine decision");
  const bytes = JSON.stringify(decision);
  // Only standalone inputs need a replay projection. A stream of related
  // observations already carries its initial facts and ordered deltas.
  const row = typedGet(db, sql<{sourceJobId:number|null;target:string|null}>`
    UPDATE lifecycle_engine_events SET decision=${bytes}, state=CASE WHEN job_id IS NULL THEN ${JSON.stringify(facts)} END
    WHERE event_id=${input.id} AND at=${input.at} AND event=${JSON.stringify(input.event)} AND decision IS NULL
    RETURNING source_job_id AS sourceJobId,target`);
  if (!row) throw Error("Stale engine decision");
  const commit = Object.freeze({id:input.id, decision, sourceJobId:row.sourceJobId ?? undefined, target:row.target ?? undefined});
  active.set(commit,{db,bytes,consumed:false});
  try {
    const result: unknown = project(commit);
    if (result instanceof Promise) throw Error("Asynchronous engine projection");
    if (bytes!==JSON.stringify(decision)) throw Error("Altered engine projection");
    if (decision.changes.some(c=>c.kind==="assign") && !active.get(commit)?.consumed) throw Error("Unapplied assignment");
  } finally {
    active.delete(commit);
  }
}

export function assignFeed(db: Database, jobId: number, commit: Commit, ids: number[]) {
  const authorization=active.get(commit);
  if (!db.inTransaction || !commit.sourceJobId || authorization?.db!==db || !authorization.consumed ||
      authorization.bytes!==JSON.stringify(commit.decision)) throw Error("Unfenced feed assignment");
  typedRun(db, sql`INSERT INTO lifecycle_engine_deliveries(job_id,release_id,source_job_id,event_id)
    SELECT ${jobId},value,${commit.sourceJobId},${commit.id} FROM json_each(${JSON.stringify(ids)}) WHERE true
    ON CONFLICT(job_id,release_id) DO NOTHING`);
}

// Both the source row and its arrival stay authoritative. Only keys to
// those facts are indexed for requests which arrive after the release.
export function indexTerms(db:Database, page:string, media:string, id:number, terms:string[]) {
  if (!db.inTransaction) throw Error("Unfenced release index");
  typedRun(db,sql`INSERT INTO lifecycle_engine_terms(term,media,release_id,page)
    SELECT value,${media},${id},${page} FROM json_each(${JSON.stringify(terms)}) WHERE true
    ON CONFLICT(media,term,release_id) DO NOTHING`);
}

// Cache only a foreign key. The original reading and its provenance remain
// in the same append-only observations used to verify replay.
export function indexReading(db: Database, evidence: string, eventId: string) {
  typedRun(db, sql`INSERT INTO lifecycle_engine_readings(evidence,event_id) VALUES(${evidence},${eventId})
    ON CONFLICT(evidence) DO NOTHING`);
}

// Running acquisition leases still need an ordered cursor and provider data.
// Their event IDs are independent of the lease and its retry counter.
export function journal(db: Database, jobId: number, generation: number) {
  type Row = {event_id:string;turn:number; at:string; event:string; facts:string|null; metainfo:Uint8Array|null; decision:string|null};
  function append(turn:number,event:Event,facts?:object,metainfo?:Uint8Array) {
    appendEvent(db,{id:crypto.randomUUID(),at:new Date().toISOString(),event},{},{jobId,generation,turn,facts,metainfo});
  }
  function read(after=-1) {
    return typedAll(db, sql<Row>`SELECT event_id,turn,at,event,facts,metainfo,decision
      FROM lifecycle_engine_events WHERE job_id=${jobId} AND generation=${generation} AND turn>${after} ORDER BY turn`);
  }
  return {append,read};
}
