import { sql, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { apply, emptySlice, step } from "@podible/engine/step";
import { rememberReading } from "./engine-readings";
import type { Facts, Input, Decision, Action, Receipt, Event, OwnershipGraph, ResourceRef } from "@podible/engine/values/engine";
import { appendEvent, commitEvent, recorded, type Commit, type Origin } from "./engine-journal";

export { emptySlice };

// Previews and committed observations reduce exactly the same facts. Only
// the caller holding the write transaction may project the resulting state.
function evaluate(state: Facts, input: Input) {
  const decision=step(state,input);
  return { decision, next: apply(state, decision) };
}

// One append, decision and projection boundary for every observation.
// A duplicate input may inspect its original decision but cannot project
// the same effects, acquire a second lease or open another claim.
export function decide(db: Database, state: Facts, input: Input,
  project?: (decision: Decision, next: Facts, commit: Commit)=>void, origin: Origin = {}): Decision {
  if (!db.inTransaction) throw Error("Unfenced engine decision");
  const existing = recorded(db,input);
  if (existing?.decision) return existing.decision;
  if (!existing) appendEvent(db,input,origin);
  const { decision, next } = evaluate(state, input);
  const action = decision.effects[0]?.action;
  const grant = action?.kind==="publish" ? action.handoff ?? null : undefined;
  commitEvent(db,input,state,decision,next,grant,commit=>project?.(decision,next,commit));
  rememberReading(db,input);
  return decision;
}

// Read-only eligibility checks and pressure previews must not grow the
// journal. Reserve the exact removal through decide in the writer transaction.
function collection(graph: OwnershipGraph, candidates: readonly ResourceRef[], at: string,
  mode: { db: Database } | { release?: readonly ResourceRef[] }) {
  const state = emptySlice([{ scope: "owners", id: "collection", revision: graph.revision }]);
  const release = "release" in mode ? mode.release : undefined;
  const input: Input = { id: "db" in mode ? "sweep:" + crypto.randomUUID() : "collection", at,
    event: { kind: "collect", graph, candidates, ...(release && { release }) } };
  const decision = "db" in mode ? decide(mode.db, state, input) : evaluate(state, input).decision;
  const change = decision.changes[0];
  if (change?.kind !== (release ? "preview-sweep" : "sweep") || change.revision !== graph.revision) return [];
  return change.resources;
}

export function previewSweep(graph: OwnershipGraph, candidates: readonly ResourceRef[], release: readonly ResourceRef[], at: string) {
  return collection(graph, candidates, at, { release });
}

export function sweep(graph: OwnershipGraph, candidates: readonly ResourceRef[], at: string) {
  return collection(graph, candidates, at, {});
}

export function authorizeSweep(db: Database, graph: OwnershipGraph, candidates: readonly ResourceRef[], at: string) {
  return collection(graph, candidates, at, { db });
}

// Standalone work stores its pre-decision facts so the next receipt can
// resume exactly where the preceding committed authorization left off.
export function lastDecision(db:Database,target:string) {
  const row=typedGet(db,sql<{id:number;event_id:string;at:string;event:string;state:string;decision:string|null}>`
    SELECT id,event_id,at,event,state,decision FROM lifecycle_engine_events
    WHERE source_job_id IS NULL AND target=${target} AND acquisition_id IS NULL ORDER BY id DESC LIMIT 1`);
  if (!row) return;
  const last=row.decision ? JSON.parse(row.decision) as Decision : undefined;
  const before=JSON.parse(row.state) as Facts;
  const input:Input={id:row.event_id,at:row.at,event:JSON.parse(row.event)};
  return {turn:row.id,input,state:last ? apply(before,last) : before,last};
}

// A resumed acquisition can refresh its requesters only between actions.
// Keep the committed instruction private to this gateway.
export function awaitingEffect(decision: Decision) {
  return decision.effects.length > 0;
}

export function awaitingPublication(decision: Decision) {
  const action = decision.effects[0]?.action;
  return decision.effects.length===1 && (action?.kind==="publish" || action?.kind==="check-publication");
}

export function awaitingStart(decision: Decision) {
  return decision.effects.length===1 && decision.effects[0]?.action.kind==="resume-transfer";
}

// Withdrawal can only narrow authority to settling a previously committed
// add. It cannot grant another submission or any form of publication.
export function awaitingRegistration(decision: Decision) {
  const action = decision.effects[0]?.action;
  return decision.effects.length === 1 && (action?.kind === "add" || action?.kind === "reconcile");
}

type Observation = {result:Receipt["result"]};
type BoundReceipt = Extract<Event,{kind:"receipt"}>;
type CommitResult<O,R> = (event:BoundReceipt,observation:O)=>R;

// Callers keep their transaction boundaries. Synchronous lookups and repairs
// complete in the caller's stack. Network work commits only after resolution.
export function runEffect<O extends Observation,R>(decision:Decision,observe:(action:Action)=>Promise<O>,
  commit:CommitResult<O,R>,at?:string):Promise<R>|undefined;
export function runEffect<O extends Observation,R>(decision:Decision,observe:(action:Action)=>O,
  commit:CommitResult<O,R>,at?:string):R|undefined;
export function runEffect<O extends Observation,R>(decision:Decision,observe:(action:Action)=>O|Promise<O>,
  commit:CommitResult<O,R>,at?:string) {
  if (decision.effects.length>1) throw Error("Concurrent lifecycle actions");
  const intent=decision.effects[0];
  if (!intent) return;
  const deliver=(observation:O)=>commit({kind:"receipt",receipt:{
    intent:intent.id,at:at ?? new Date().toISOString(),result:observation.result,
  }},observation);
  const observation=observe(intent.action);
  return observation instanceof Promise ? observation.then(deliver) : deliver(observation);
}
