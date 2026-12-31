import { appendWork, commitWork, forgetWork, rememberEvidence, writeCheckpoint, type Checkpoint, type Work } from "./engine-work";
import { projectDefects } from "./defect-facts";
import { completeSharedPublication, projectSharedPublications } from "./shared-publications";
import { projectObservations, projectPlayback } from "./publication-facts";
import type { PublishGrant } from "@podible/engine/values/publication";
import { sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import type { Decision, Event, Facts, Input } from "@podible/engine/values/engine";
import { feedSchema } from "./engine-readings";
import { fingerprint } from "./rankings";
import { traceDecision, traceForget, traceInput } from "./engine-trace";

// Pending inputs are consumed by the same transaction that saves the next
// action. A target without an acquisition owns a single replaceable frame.
export const engineCommitSchema = `
  CREATE TABLE lifecycle_engine_clock (
    id INTEGER PRIMARY KEY CHECK(id=1), sequence INTEGER NOT NULL CHECK(sequence>=0)
  ) STRICT;
  CREATE TABLE lifecycle_engine_pending (
    acquisition_id TEXT PRIMARY KEY REFERENCES lifecycle_engine_work ON DELETE CASCADE,
    turn INTEGER NOT NULL CHECK(turn>=0), seq INTEGER NOT NULL,
    event_id TEXT NOT NULL UNIQUE, at TEXT NOT NULL, event TEXT NOT NULL CHECK(json_valid(event)),
    facts TEXT CHECK(json_valid(facts)), metainfo BLOB
  ) STRICT;
  CREATE TRIGGER lifecycle_engine_unresolved BEFORE DELETE ON lifecycle_engine_work
    WHEN OLD.pending_write OR NOT OLD.decided
    BEGIN SELECT RAISE(ABORT,'Unresolved acquisition effects prevent removal'); END;
  CREATE TABLE lifecycle_engine_targets (
    target TEXT PRIMARY KEY, turn INTEGER NOT NULL, event_id TEXT NOT NULL UNIQUE,
    at TEXT NOT NULL, event TEXT NOT NULL CHECK(json_valid(event)),
    state TEXT NOT NULL CHECK(json_valid(state)), decision TEXT CHECK(json_valid(decision)), metainfo BLOB
  ) STRICT;
  CREATE TABLE lifecycle_engine_receipts (
    event_id TEXT PRIMARY KEY, digest TEXT NOT NULL,
    source_job_id INTEGER NOT NULL REFERENCES operations(receipt) ON DELETE CASCADE
  ) STRICT;
  ${feedSchema}`;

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

export type Origin = { sourceJobId?: number; target?: string; metainfo?: Uint8Array; state?: Facts; pending?:true; ephemeral?:true };
type Turn = { acquisitionId:string; turn:number; facts?:object; metainfo?:Uint8Array };

function sequence(db:Database) {
  const row=typedGet(db,sql<{sequence:number}>`INSERT INTO lifecycle_engine_clock(id,sequence)
    VALUES(1,1) ON CONFLICT(id) DO UPDATE SET sequence=sequence+1 RETURNING sequence`);
  if (!row) throw Error("Missing engine sequence");
  return row.sequence;
}

export function resumableTarget(target:string) {
  return target.startsWith("reuse:") || target.startsWith("transfer-layout:") || target.startsWith("view-repair:");
}

export function appendEvent(db:Database,input:Input,origin:Origin={},turn?:Turn) {
  if (!db.inTransaction) throw Error("Unfenced engine observation");
  if (turn) {
    appendWork(db,turn.acquisitionId,turn.turn,input.event);
    rememberEvidence(db,turn.acquisitionId,input.event,turn.facts,turn.metainfo);
    typedRun(db,sql`INSERT INTO lifecycle_engine_pending(acquisition_id,turn,seq,event_id,at,event,facts,metainfo)
      VALUES(${turn.acquisitionId},${turn.turn},${sequence(db)},${input.id},${input.at},${JSON.stringify(input.event)},
        ${turn.facts ? JSON.stringify(turn.facts) : null},${turn.metainfo ?? null})`);
  } else {
    if (!origin.target || !origin.state || !resumableTarget(origin.target)) throw Error("Missing engine target");
    typedRun(db,sql`INSERT INTO lifecycle_engine_targets(target,turn,event_id,at,event,state,metainfo)
      VALUES(${origin.target},${sequence(db)},${input.id},${input.at},${JSON.stringify(input.event)},
        ${JSON.stringify(origin.state)},${origin.metainfo ?? null})
      ON CONFLICT(target) DO UPDATE SET turn=excluded.turn,event_id=excluded.event_id,at=excluded.at,
        event=excluded.event,state=excluded.state,decision=NULL,metainfo=coalesce(excluded.metainfo,metainfo)`);
  }
  traceInput(db,input,origin,turn);
}

export function descriptor(db:Database,target:string) {
  return typedGet(db,sql<{metainfo:Uint8Array|null}>`SELECT metainfo FROM lifecycle_engine_targets
    WHERE target=${target}`)?.metainfo ?? undefined;
}

export function clearTarget(db:Database,target:string,turn:number) {
  if (!db.inTransaction || !typedRun(db,sql`DELETE FROM lifecycle_engine_targets WHERE target=${target}
      AND turn=${turn} AND decision IS NOT NULL`).changes) throw Error("Stale engine target");
}

export function receiptDigest(input:Input) {
  return fingerprint([input.at,input.event]);
}

// RSS can redeliver an already committed page. Its inbox rows remain the
// source of truth. Keep only the input identity, never its provider payload.
export function acceptInput(db:Database,input:Input,origin:Origin) {
  if (origin.pending) return true;
  if (origin.sourceJobId!==undefined && !origin.ephemeral) {
    const row=typedGet(db,sql<{digest:string}>`SELECT digest FROM lifecycle_engine_receipts WHERE event_id=${input.id}`);
    if (row) {
      if (row.digest!==receiptDigest(input)) throw Error("Changed event identity");
      return false;
    }
  }
  traceInput(db,input,origin);
  return true;
}

// A projection can consume an exact assignment only once in the transaction
// that recorded it. Runtime identity and the serialized bytes both matter.
export type Commit = Readonly<{ id: string; decision: Decision; sourceJobId?: number; target?: string }>;
const active = new WeakMap<Commit,{db:Database; bytes:string; consumed:boolean;
  owner:string|null; turn:number|null; next:Facts; input:Input; saved:boolean}>();
export function consumeAssignments(db: Database, commit: Commit) {
  const saved = active.get(commit);
  if (!db.inTransaction || saved?.db !== db || saved.consumed || saved.bytes !== JSON.stringify(commit.decision))
    throw Error("Stale engine authorization");
  const changes=(JSON.parse(saved.bytes) as Decision).changes.filter(c => c.kind === "assign");
  if (!changes.length) throw Error("Empty assignment");
  saved.consumed=true;
  return changes;
}

export function commitEvent(db: Database, input: Input, facts: Facts, decision: Decision, next: Facts, grant: PublishGrant,
  work: Work, project: (commit:Commit)=>void, origin:Origin={pending:true}) {
  if (!db.inTransaction) throw Error("Unfenced engine decision");
  const bytes=JSON.stringify(decision);
  const row=origin.pending ? typedGet(db,sql<{owner:string;turn:number;seq:number}>`
    DELETE FROM lifecycle_engine_pending WHERE event_id=${input.id} AND at=${input.at} AND event=${JSON.stringify(input.event)}
    RETURNING acquisition_id AS owner,turn,seq`) : undefined;
  const {sourceJobId}=origin;
  let {target}=origin;
  if (sourceJobId!==undefined && !origin.ephemeral) {
    typedRun(db,sql`INSERT INTO lifecycle_engine_receipts(event_id,digest,source_job_id)
      VALUES(${input.id},${receiptDigest(input)},${sourceJobId})`);
  }
  if (origin.pending && !row) {
    const current=typedGet(db,sql<{target:string}>`UPDATE lifecycle_engine_targets SET state=${JSON.stringify(next)},decision=${bytes}
      WHERE event_id=${input.id} AND at=${input.at} AND event=${JSON.stringify(input.event)}
        AND state=${JSON.stringify(facts)} AND decision IS NULL RETURNING target`);
    if (!current) throw Error("Stale engine decision");
    target=current.target;
  } else if (!sourceJobId && target && resumableTarget(target)) {
    typedRun(db,sql`INSERT INTO lifecycle_engine_targets(target,turn,event_id,at,event,state,decision)
      VALUES(${target},${sequence(db)},${input.id},${input.at},${JSON.stringify(input.event)},${JSON.stringify(next)},${bytes})
      ON CONFLICT(target) DO UPDATE SET turn=excluded.turn,event_id=excluded.event_id,at=excluded.at,
        event=excluded.event,state=excluded.state,decision=excluded.decision`);
  }
  traceDecision(db,input,facts,decision);
  const commit=Object.freeze({id:input.id,decision,sourceJobId,target});
  const projection={db,bytes,consumed:false,owner:row?.owner ?? null,turn:row?.turn ?? null,next,input,saved:false};
  active.set(commit,projection);
  try {
    if (row) {
      commitWork(db,row.owner,row.turn,work,next.wakes);
      projectObservations(db,row.owner,row.seq,decision.changes,grant);
      projectSharedPublications(db,row.owner,decision.changes);
    } else if (!sourceJobId && target?.startsWith("defect:")) {
      projectDefects(db,target,sequence(db),decision.changes);
    }
    const result: unknown = project(commit);
    if (row && next.catalog && next.policy && !projection.saved) throw Error("Missing acquisition checkpoint");
    if (result instanceof Promise) throw Error("Asynchronous engine projection");
    if (row) for (const change of decision.changes) {
      if (change.kind==="activate") {
        projectPlayback(db,row.owner,next,change);
        completeSharedPublication(db,row.owner,change.version);
      }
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
  typedRun(db, sql`INSERT INTO lifecycle_engine_deliveries(acquisition_id,release_id,source_job_id)
    SELECT ${acquisitionId},value,${commit.sourceJobId} FROM json_each(${JSON.stringify(ids)}) WHERE true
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

export type EngineRow = {event_id:string;turn:number;at:string;event:string;facts:string|null;metainfo:Uint8Array|null;decision:string|null};

export function acquisitionInputs(db: Database, acquisitionId: string) {
  function append(turn:number,event:Event,facts?:object,metainfo?:Uint8Array) {
    appendEvent(db,{id:crypto.randomUUID(),at:new Date().toISOString(),event},{},{acquisitionId,turn,facts,metainfo});
  }
  function descriptors() {
    const rows=typedAll(db,sql<{release:string;metainfo:Uint8Array}>`SELECT release,metainfo
      FROM lifecycle_engine_descriptors WHERE acquisition_id=${acquisitionId}`);
    return new Map(rows.map(r=>[r.release,r.metainfo]));
  }
  // The only event needed to resume is an input saved before its decision.
  function pending() {
    const row=typedGet(db,sql<EngineRow>`SELECT e.event_id,e.turn,e.at,e.event,e.facts,e.metainfo,NULL AS decision
      FROM lifecycle_engine_work w LEFT JOIN lifecycle_engine_pending e USING(acquisition_id,turn)
      WHERE w.acquisition_id=${acquisitionId} AND w.decided=0`);
    if (row && !row.event_id) throw Error("Missing pending acquisition input");
    return row;
  }
  function checkpoint(commit:Commit,setup:object,discovery:object,previous?:Checkpoint) {
    const projection=active.get(commit);
    if (!projection || projection.db!==db || projection.owner!==acquisitionId || projection.turn===null ||
        projection.saved || projection.bytes!==JSON.stringify(commit.decision)) throw Error("Stale acquisition checkpoint");
    const {turn,input,next}=projection;
    if ((!previous && turn!==0) || !next.catalog || !next.policy) throw Error("Missing acquisition scope");
    writeCheckpoint(db,acquisitionId,{turn,input,last:commit.decision,
      state:{...next,catalog:next.catalog,policy:next.policy},setup,discovery},previous);
    projection.saved=true;
  }
  return {append,pending,descriptors,checkpoint};
}

export function forgetExecution(db:Database,attempts:readonly string[]) {
  if (!db.inTransaction) throw Error("Unfenced acquisition removal");
  const owners=JSON.stringify(attempts);
  // An unresolved write or an input without a decision still needs its
  // reconciliation key. Check the current cursor before removing evidence.
  if (typedGet(db,sql`SELECT 1 FROM json_each(${owners}) o
    JOIN lifecycle_engine_work w ON w.acquisition_id=o.value
    LEFT JOIN lifecycle_engine_checkpoints c USING(acquisition_id)
    LEFT JOIN lifecycle_engine_pending p USING(acquisition_id)
    WHERE w.decided=0 OR w.pending_write=1 OR p.turn IS NOT NULL
      OR (c.turn IS NOT NULL AND c.turn<>w.turn) LIMIT 1`))
    throw Error("Unresolved acquisition effects prevent removal");
  forgetWork(db,owners);
  typedRun(db,sql`DELETE FROM lifecycle_engine_deliveries
    WHERE acquisition_id IN (SELECT value FROM json_each(${owners}))`);
  traceForget(db,attempts);
}

// One-time import from the previous installation. The converter reads old
// rows. Only this module writes execution state, including during upgrade.
export function restoreExecution(db:Database, prior:{
  sequence:number;
  pending:Iterable<EngineRow & {acquisition_id:string; id:number}>;
  targets:Iterable<{id:number; target:string; event_id:string; at:string; event:string;
    state:Facts; decision:string|null; descriptor:Uint8Array|null}>;
  receipts:Iterable<{event_id:string; at:string; event:string; source_job_id:number}>;
}) {
  if (!db.inTransaction) throw Error("Unfenced execution upgrade");
  typedRun(db,sql`INSERT INTO lifecycle_engine_clock(id,sequence) VALUES(1,${prior.sequence})`);
  for (const r of prior.pending)
    typedRun(db,sql`INSERT INTO lifecycle_engine_pending(acquisition_id,turn,seq,event_id,at,event,facts,metainfo)
      VALUES(${r.acquisition_id},${r.turn},${r.id},${r.event_id},${r.at},${r.event},${r.facts},${r.metainfo})`);
  for (const r of prior.targets)
    typedRun(db,sql`INSERT INTO lifecycle_engine_targets(target,turn,event_id,at,event,state,decision,metainfo)
      VALUES(${r.target},${r.id},${r.event_id},${r.at},${r.event},${JSON.stringify(r.state)},${r.decision},${r.descriptor})`);
  for (const r of prior.receipts) {
    const digest=receiptDigest({id:r.event_id,at:r.at,event:JSON.parse(r.event)});
    typedRun(db,sql`INSERT INTO lifecycle_engine_receipts(event_id,digest,source_job_id)
      VALUES(${r.event_id},${digest},${r.source_job_id})`);
  }
  typedRun(db,sql`INSERT INTO lifecycle_engine_deliveries(acquisition_id,release_id,source_job_id)
    SELECT acquisition_id,release_id,source_job_id FROM prior_deliveries`);
  typedRun(db,sql`INSERT INTO lifecycle_engine_terms(term,media,release_id,page)
    SELECT term,media,release_id,page FROM prior_terms`);
}
