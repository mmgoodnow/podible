import type { Database } from "bun:sqlite";
import { sql, typedRun, typedAll, typedGet } from "@podible/database";
import type { Action, Decision, Event, Input, Slice, Wake } from "@podible/engine/values/engine";

// One cursor per acquisition. These columns answer ownership, progress and
// scheduling queries. The original instruction stays private to the gateway.
export type Work = {
  kind: Action["kind"] | null; intent: string | null; pendingWrite: boolean;
  client?: string; revision?: string; transfer?: string; version?: string; destination?: string;
};

export const engineWorkSchema = `
  CREATE TABLE lifecycle_engine_work (
    acquisition_id TEXT PRIMARY KEY REFERENCES lifecycle_acquisitions(id) ON DELETE CASCADE,
    turn INTEGER NOT NULL CHECK(turn>=0), decided INTEGER NOT NULL CHECK(decided IN (0,1)),
    pending_write INTEGER NOT NULL CHECK(pending_write IN (0,1)),
    action_kind TEXT, intent_id TEXT, client_id TEXT, revision TEXT,
    transfer_id TEXT, version_id TEXT, destination TEXT,
    CHECK((action_kind IS NULL)=(intent_id IS NULL) AND (decided OR action_kind IS NULL))
  ) STRICT;
  CREATE TABLE lifecycle_engine_wakes (
    acquisition_id TEXT NOT NULL REFERENCES lifecycle_engine_work ON DELETE CASCADE,
    id TEXT NOT NULL, at TEXT NOT NULL, why TEXT NOT NULL, subject TEXT NOT NULL,
    PRIMARY KEY(acquisition_id,id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_wake_subject ON lifecycle_engine_wakes(acquisition_id,why,subject);
`;

function initial(db:Database, owner:string, turn:number) {
  typedRun(db,sql`INSERT INTO lifecycle_engine_work(acquisition_id,turn,decided,pending_write)
    VALUES(${owner},${turn},0,0)`);
}

// An observation supersedes the prior action and wake set. An unprocessed
// receipt cannot release a write fence unless the exact publication is ready.
export function appendWork(db:Database, owner:string, turn:number, event:Event) {
  if (!db.inTransaction) throw Error("Unfenced engine observation");
  if (turn===0) return initial(db,owner,turn);
  const receipt=event.kind==="receipt" ? event.receipt : undefined;
  const publication=receipt?.result.kind==="publication" ? receipt.result.value : undefined;
  const ready=publication?.result.kind==="ready" ? publication : undefined;
  if (!typedRun(db,sql`UPDATE lifecycle_engine_work SET turn=${turn},decided=0,
    pending_write=CASE WHEN action_kind IN ('publish','check-publication')
      AND intent_id=${receipt?.intent ?? null} AND version_id=${ready?.version ?? null}
      AND destination=${ready?.destination ?? null} THEN 0 ELSE pending_write END,
    action_kind=NULL,intent_id=NULL,client_id=NULL,revision=NULL,transfer_id=NULL,version_id=NULL,destination=NULL
    WHERE acquisition_id=${owner} AND turn=${turn-1} AND decided=1`).changes)
    throw Error("Out of order engine observation");
  typedRun(db,sql`DELETE FROM lifecycle_engine_wakes WHERE acquisition_id=${owner}`);
}

export function commitWork(db:Database, owner:string, turn:number, work:Work, wakes:readonly Wake[]) {
  if (!db.inTransaction || !typedRun(db,sql`UPDATE lifecycle_engine_work SET decided=1,
    action_kind=${work.kind},intent_id=${work.intent},pending_write=${Number(work.pendingWrite)},
    client_id=${work.client ?? null},revision=${work.revision ?? null},transfer_id=${work.transfer ?? null},
    version_id=${work.version ?? null},destination=${work.destination ?? null}
    WHERE acquisition_id=${owner} AND turn=${turn} AND decided=0`).changes)
    throw Error("Stale engine work");
  // The reducer retains wakes across decisions. Persist the entire applied
  // set, including siblings still watching a different transfer.
  if (wakes.length) typedRun(db,sql`INSERT INTO lifecycle_engine_wakes(acquisition_id,id,at,why,subject)
    SELECT ${owner},value->>'$.id',value->>'$.at',value->>'$.why',value->>'$.subject'
    FROM json_each(${JSON.stringify(wakes)})`);
}

// During installation only the last decision can still be outstanding.
// Reuse the live acknowledgement check for a crash after receipt arrival.
export function restoreWork(db:Database, owner:string, turn:number, event:Event,
  work:Work|null, prior:Work|null, wakes:readonly Wake[]) {
  if (!db.inTransaction) throw Error("Unfenced engine work upgrade");
  if (!work && turn===0) return initial(db,owner,turn);
  const latest=work ?? prior;
  if (!latest) throw Error("Incomplete engine journal");
  const index=work ? turn : turn-1;
  initial(db,owner,index);
  commitWork(db,owner,index,latest,work ? wakes : []);
  if (!work) appendWork(db,owner,turn,event);
}

export function forgetWork(db:Database, owners:string) {
  if (!db.inTransaction) throw Error("Unfenced engine work removal");
  typedRun(db,sql`DELETE FROM lifecycle_engine_work WHERE acquisition_id IN (SELECT value FROM json_each(${owners}))`);
}

export const checkpointSchema = `
  CREATE TABLE lifecycle_engine_checkpoints (
    acquisition_id TEXT PRIMARY KEY REFERENCES lifecycle_engine_work ON DELETE CASCADE,
    turn INTEGER NOT NULL CHECK(turn>=0), input TEXT NOT NULL CHECK(json_valid(input)),
    decision TEXT NOT NULL CHECK(json_valid(decision)), setup TEXT NOT NULL CHECK(json_valid(setup)),
    discovery TEXT NOT NULL CHECK(json_valid(discovery)), fields INTEGER NOT NULL CHECK(fields>0)
  ) STRICT;
  CREATE TABLE lifecycle_engine_facts (
    acquisition_id TEXT NOT NULL REFERENCES lifecycle_engine_checkpoints ON DELETE CASCADE,
    field TEXT NOT NULL, value TEXT NOT NULL CHECK(json_valid(value)),
    PRIMARY KEY(acquisition_id,field)
  ) STRICT;
  CREATE TABLE lifecycle_engine_descriptors (
    acquisition_id TEXT NOT NULL REFERENCES lifecycle_engine_work ON DELETE CASCADE,
    release TEXT NOT NULL, metainfo BLOB NOT NULL, PRIMARY KEY(acquisition_id,release)
  ) STRICT;
  CREATE TABLE lifecycle_engine_seen (
    acquisition_id TEXT NOT NULL REFERENCES lifecycle_engine_work ON DELETE CASCADE,
    release_id INTEGER NOT NULL, PRIMARY KEY(acquisition_id,release_id)
  ) STRICT;
`;

// Both are observations, durable even while the input awaits a decision.
export function rememberEvidence(db: Database, owner:string, event:Event, facts?:object, bytes?:Uint8Array) {
  const result=event.kind==="receipt" ? event.receipt.result : undefined;
  if (result?.kind==="file-list" && bytes) typedRun(db,sql`INSERT INTO lifecycle_engine_descriptors
    VALUES(${owner},${result.input.key.release},${bytes})
    ON CONFLICT(acquisition_id,release) DO UPDATE SET metainfo=excluded.metainfo`);
  const page=facts && "feed" in facts ? facts.feed : facts;
  if (page && typeof page==="object" && "inboxIds" in page && Array.isArray(page.inboxIds))
    typedRun(db,sql`INSERT OR IGNORE INTO lifecycle_engine_seen
      SELECT ${owner},value FROM json_each(${JSON.stringify(page.inboxIds)}) WHERE type='integer'`);
}

export type Checkpoint = { turn:number; input:Input; last:Decision; state:Slice; setup:object; discovery:object };

// Each fact collection has its own lifetime. An ordinary progress sample
// changes the transfer and scheduling facts, leaving readings and files alone.
export function writeCheckpoint(db:Database, owner:string, frame:Checkpoint, previous?:Checkpoint) {
  if (!db.inTransaction) throw Error("Unfenced acquisition checkpoint");
  const {turn,input,last,state,setup,discovery}=frame;
  const fields=Object.entries(state).filter(([,value])=>value!==undefined);
  if (previous) {
    if (turn!==previous.turn+1 || !typedRun(db,sql`UPDATE lifecycle_engine_checkpoints
        SET turn=${turn},input=${JSON.stringify(input)},decision=${JSON.stringify(last)},fields=${fields.length},
        discovery=coalesce(${discovery===previous.discovery ? null : JSON.stringify(discovery)},discovery)
        WHERE acquisition_id=${owner} AND turn=${previous.turn}`).changes)
      throw Error("Stale acquisition checkpoint");
    for (const key of Object.keys(previous.state)) if (state[key as keyof Slice]===undefined)
      typedRun(db,sql`DELETE FROM lifecycle_engine_facts WHERE acquisition_id=${owner} AND field=${key}`);
  } else typedRun(db,sql`INSERT INTO lifecycle_engine_checkpoints
    VALUES(${owner},${turn},${JSON.stringify(input)},${JSON.stringify(last)},${JSON.stringify(setup)},${JSON.stringify(discovery)},${fields.length})`);
  const changed=fields.filter(([key,value])=>value!==previous?.state[key as keyof Slice]);
  if (changed.length) typedRun(db,sql`INSERT INTO lifecycle_engine_facts
    SELECT ${owner}, key, value FROM json_each(${JSON.stringify(Object.fromEntries(changed))}) WHERE true
    ON CONFLICT(acquisition_id,field) DO UPDATE SET value=excluded.value`);
}

export function readCheckpoint(db:Database, owner:string) {
  const row=typedGet(db,sql<{turn:number;decided:number;saved:number|null;input:string;decision:string;
    setup:string;discovery:string;fields:number;intent:string|null}>`SELECT w.turn,w.decided,w.intent_id AS intent,
    c.turn AS saved,c.input,c.decision,c.setup,c.discovery,c.fields FROM lifecycle_engine_work w
    LEFT JOIN lifecycle_engine_checkpoints c USING(acquisition_id) WHERE w.acquisition_id=${owner}`);
  if (!row || (!row.turn && !row.decided && row.saved===null)) return;
  if (row.saved!==row.turn+row.decided-1) throw Error("Missing current acquisition checkpoint");
  const facts=typedAll(db,sql<{field:string;value:string}>`SELECT field,value FROM lifecycle_engine_facts
    WHERE acquisition_id=${owner}`);
  if (facts.length!==row.fields) throw Error("Incomplete acquisition facts");
  const state=Object.fromEntries(facts.map(f=>[f.field,JSON.parse(f.value)])) as Slice;
  const last:Decision=JSON.parse(row.decision);
  if (!state.guards.some(g=>g.scope==="lease" && g.id===owner && g.revision===String(row.saved)))
    throw Error("Mismatched acquisition checkpoint");
  return {turn:row.saved,input:JSON.parse(row.input) as Input,last,state,decided:row.decided,intent:row.intent,
    setup:JSON.parse(row.setup),discovery:JSON.parse(row.discovery)};
}
