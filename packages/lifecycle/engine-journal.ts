import { projectObservations, projectPlayback } from "./publication-facts";
import type { PublishGrant } from "@podible/engine/values/publication";
import { sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { Decision, Event, Facts, Input } from "@podible/engine/values/engine";

// Execution history belongs to the acquisition. RSS input jobs identify the
// delivering source only and never own an acquisition or its history.
export const journalSchema = `
  CREATE TABLE lifecycle_engine_events (
    id INTEGER PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
    at TEXT NOT NULL, event TEXT NOT NULL CHECK(json_valid(event)),
    state TEXT CHECK(json_valid(state)), decision TEXT CHECK(json_valid(decision)),
    facts TEXT CHECK(json_valid(facts)), metainfo BLOB,
    acquisition_id TEXT REFERENCES lifecycle_acquisitions(id), turn INTEGER,
    source_job_id INTEGER, target TEXT,
    UNIQUE(acquisition_id,turn),
    CHECK((acquisition_id IS NULL AND turn IS NULL)
      OR (acquisition_id IS NOT NULL AND turn IS NOT NULL AND turn>=0))
  ) STRICT;
  CREATE INDEX lifecycle_engine_history ON lifecycle_engine_events(source_job_id,target);
  CREATE TABLE lifecycle_engine_deliveries (
    acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions(id),
    release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    source_job_id INTEGER NOT NULL REFERENCES operations(receipt),
    event_id TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id),
    PRIMARY KEY(acquisition_id,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_dispatch ON lifecycle_engine_deliveries(source_job_id,acquisition_id);
  CREATE TABLE lifecycle_engine_terms (
    term TEXT NOT NULL, media TEXT NOT NULL, release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    page TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id),
    PRIMARY KEY(media,term,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_neighbors ON lifecycle_engine_terms(page,media,release_id);
  CREATE TABLE lifecycle_engine_readings (
    evidence TEXT PRIMARY KEY, event_id TEXT NOT NULL REFERENCES lifecycle_engine_events(event_id)
  ) STRICT;`;

// Only the engine's first committed publish command can authorize a subset.
// Check the sealed reservation against the disjoint union. UNION ALL keeps a
// duplicate, overlap, or substituted item from passing as complete coverage.
export const publicationHandoff = `(
  SELECT grant_json FROM (
    SELECT handoff AS grant_json FROM lifecycle_publish_grants WHERE acquisition_id=a.id
  ) WHERE json_type(grant_json,'$.items')='array' AND json_array_length(grant_json,'$.items')>0
    AND json_type(grant_json,'$.remainingItems')='array'
    AND (json_type(grant_json,'$.releasedItems') IS NULL OR json_type(grant_json,'$.releasedItems')='array')
    AND (json_type(grant_json,'$.sharedItems') IS NULL OR json_type(grant_json,'$.sharedItems')='array')
    AND (json_array_length(grant_json,'$.remainingItems')>0 OR json_array_length(grant_json,'$.releasedItems')>0
      OR json_array_length(grant_json,'$.sharedItems')>0)
    AND a.reservation_manifest=(SELECT json_group_array(value ORDER BY value) FROM (
      SELECT value FROM json_each(grant_json,'$.items')
      UNION ALL SELECT value FROM json_each(grant_json,'$.sharedItems')
      UNION ALL SELECT value FROM json_each(grant_json,'$.remainingItems')
      UNION ALL SELECT value FROM json_each(grant_json,'$.releasedItems')
    ))
)`;

// A shared version is owned by its original acquisition. Its new writer
// is the open reservation that staged this exact handoff. A policy scope
// can contain several such versions before their atomic activation.
export function stagedShares(acquisition?:string, retired=false) {
  return sql`SELECT a.id AS publisher,c.value->>'$.version.item' AS item,
      c.value->>'$.version.reusedFrom.publication' AS storage
    FROM lifecycle_acquisitions a JOIN lifecycle_engine_events e ON e.acquisition_id=a.id
    JOIN json_each(e.decision,'$.changes') c
    WHERE a.status=${retired ? 'finished' : 'open'} ${acquisition ? sql`AND a.id=${acquisition}` : sql``}
      AND c.value->>'$.kind'='stage-version' AND c.value->>'$.version.reusedFrom.publication' IS NOT NULL
      AND EXISTS (SELECT 1 FROM lifecycle_acquisition_items m WHERE m.acquisition_id=a.id AND m.reserved=1
        AND m.item_id=c.value->>'$.version.item')
      AND ${retired ? sql`` : sql`NOT`} EXISTS (SELECT 1 FROM lifecycle_engine_events r JOIN json_each(r.decision,'$.changes') d
        WHERE r.acquisition_id=a.id AND r.turn>=e.turn AND d.value->>'$.kind'='retire'
          AND d.value->>'$.version'=c.value->>'$.version.id')`;
}

export type Origin = { sourceJobId?: number; target?: string; metainfo?: Uint8Array; state?: Facts };
type Turn = { acquisitionId:string; turn:number; facts?:object; metainfo?:Uint8Array };
export function appendEvent(db: Database, input: Input, origin: Origin = {}, turn?: Turn) {
  if (!db.inTransaction) throw Error("Unfenced engine observation");
  typedRun(db, sql`INSERT INTO lifecycle_engine_events
    (event_id,at,event,source_job_id,target,acquisition_id,turn,facts,metainfo,state)
    VALUES(${input.id},${input.at},${JSON.stringify(input.event)},${origin.sourceJobId ?? null},${origin.target ?? null},
      ${turn?.acquisitionId ?? null},${turn?.turn ?? null},
      ${turn?.facts ? JSON.stringify(turn.facts) : null},${turn?.metainfo ?? origin.metainfo ?? null},${origin.state ? JSON.stringify(origin.state) : null})`);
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

export function commitEvent(db: Database, input: Input, facts: Facts, decision: Decision, next: Facts, grant: PublishGrant, project: (commit:Commit)=>void) {
  if (!db.inTransaction) throw Error("Unfenced engine decision");
  const bytes = JSON.stringify(decision);
  // A saved receipt can outlive a viewer or a source. Capture the changes
  // observed at activation so replay never consults the live library.
  const observation:{audience?:Facts["demands"]; lostLocal?:string[]}={};
  if (input.event.kind==="receipt" && input.event.receipt.result.kind==="publication") {
    if (facts.importGrant) observation.audience=facts.demands;
    const present=new Set(facts.local?.map(l=>l.revision));
    const lost=facts.versions.flatMap(v=>v.status==="private" && v.reusedFrom &&
      !present.has(v.reusedFrom.revision) ? [v.reusedFrom.revision] : []);
    if (lost.length) observation.lostLocal=lost;
  }
  const observed=Object.keys(observation).length
    ? sql`, facts=json_patch(coalesce(facts,'{}'),${JSON.stringify(observation)})` : sql``;
  // Only standalone inputs need a replay projection. A stream of related
  // observations already carries its initial facts and ordered deltas.
  const row = typedGet(db, sql<{id:number;owner:string|null;sourceJobId:number|null;target:string|null}>`
    UPDATE lifecycle_engine_events SET decision=${bytes}, state=CASE WHEN acquisition_id IS NULL THEN ${JSON.stringify(facts)} END${observed}
    WHERE event_id=${input.id} AND at=${input.at} AND event=${JSON.stringify(input.event)} AND decision IS NULL
    RETURNING id,acquisition_id AS owner,source_job_id AS sourceJobId,target`);
  if (!row) throw Error("Stale engine decision");
  const commit = Object.freeze({id:input.id, decision, sourceJobId:row.sourceJobId ?? undefined, target:row.target ?? undefined});
  active.set(commit,{db,bytes,consumed:false});
  try {
    if (row.owner) projectObservations(db,row.owner,row.id,decision.changes,grant);
    const result: unknown = project(commit);
    if (result instanceof Promise) throw Error("Asynchronous engine projection");
    if (row.owner) for (const change of decision.changes) {
      if (change.kind==="activate") projectPlayback(db,row.owner,next,change);
    }
    if (bytes!==JSON.stringify(decision)) throw Error("Altered engine projection");
    if (decision.changes.some(c=>c.kind==="assign") && !active.get(commit)?.consumed) throw Error("Unapplied assignment");
  } finally {
    active.delete(commit);
  }
}

export function assignFeed(db: Database, acquisitionId: string, commit: Commit, ids: number[]) {
  const authorization=active.get(commit);
  if (!db.inTransaction || !commit.sourceJobId || authorization?.db!==db || !authorization.consumed ||
      authorization.bytes!==JSON.stringify(commit.decision)) throw Error("Unfenced feed assignment");
  typedRun(db, sql`INSERT INTO lifecycle_engine_deliveries(acquisition_id,release_id,source_job_id,event_id)
    SELECT ${acquisitionId},value,${commit.sourceJobId},${commit.id} FROM json_each(${JSON.stringify(ids)}) WHERE true
    ON CONFLICT(acquisition_id,release_id) DO NOTHING`);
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
export function journal(db: Database, acquisitionId: string) {
  type Row = {event_id:string;turn:number; at:string; event:string; facts:string|null; metainfo:Uint8Array|null; decision:string|null};
  function append(turn:number,event:Event,facts?:object,metainfo?:Uint8Array) {
    appendEvent(db,{id:crypto.randomUUID(),at:new Date().toISOString(),event},{},{acquisitionId,turn,facts,metainfo});
  }
  function read(after=-1) {
    return typedAll(db, sql<Row>`SELECT event_id,turn,at,event,facts,metainfo,decision
      FROM lifecycle_engine_events WHERE acquisition_id=${acquisitionId} AND turn>${after} ORDER BY turn`);
  }
  // Only the projection of an interrupted publication may supply a fresh
  // audience. Commit it alongside that exact decision for deterministic replay.
  function publicationAudience(commit:Commit,demands:Facts["demands"]) {
    const projection=active.get(commit);
    if (!db.inTransaction || projection?.db!==db || projection.bytes!==JSON.stringify(commit.decision) ||
        !typedRun(db,sql`UPDATE lifecycle_engine_events
      SET facts=json_patch(coalesce(facts,'{}'),${JSON.stringify({demands})})
      WHERE acquisition_id=${acquisitionId} AND event_id=${commit.id}
        AND decision IS NOT NULL AND event->>'$.receipt.result.kind'='publication'
        AND event->>'$.receipt.result.value.result.kind'='ready'`).changes)
      throw Error("Stale publication audience");
  }
  return {append,read,publicationAudience};
}

export function forgetJournals(db:Database,attempts:readonly string[]) {
  if (!db.inTransaction) throw Error("Unfenced acquisition removal");
  const owners = JSON.stringify(attempts);
  // The lease can expire after an irreversible write and before the
  // receipt. Forgetting that journal would lose the reconciliation key.
  if (typedGet(db,sql`SELECT 1 FROM lifecycle_engine_events e
    WHERE e.acquisition_id IN (SELECT value FROM json_each(${owners}))
    AND e.turn=(SELECT max(turn) FROM lifecycle_engine_events WHERE acquisition_id=e.acquisition_id)
    AND (e.decision IS NULL OR e.decision->>'$.effects[0].action.kind' IN ('add','reconcile','publish','check-publication')) LIMIT 1`))
    throw Error("Unresolved acquisition effects prevent removal");
  typedRun(db,sql`DELETE FROM lifecycle_engine_deliveries
    WHERE acquisition_id IN (SELECT value FROM json_each(${owners}))`);
  typedRun(db,sql`DELETE FROM lifecycle_engine_readings WHERE event_id IN (
    SELECT event_id FROM lifecycle_engine_events WHERE acquisition_id IN (SELECT value FROM json_each(${owners})))`);
  typedRun(db,sql`DELETE FROM lifecycle_engine_events
    WHERE acquisition_id IN (SELECT value FROM json_each(${owners}))`);
}
