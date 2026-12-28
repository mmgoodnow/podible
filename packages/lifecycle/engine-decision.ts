import { sql, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { apply, step } from "@podible/engine/step";
import { rememberReading } from "./engine-readings";
import type { Facts, Input, Decision, Action, Receipt, Event } from "@podible/engine/values/engine";
import { appendEvent, commitEvent, recorded, type Commit, type Origin } from "./engine-journal";

export { emptySlice } from "@podible/engine/step";

// One append, decision and projection boundary for every observation.
// A duplicate input may inspect its original decision but cannot project
// the same effects, acquire a second lease or open another claim.
export function decide(db: Database, state: Facts, input: Input,
  project?: (decision: Decision, next: Facts, commit: Commit)=>void, origin: Origin = {}): Decision {
  if (!db.inTransaction) throw Error("Unfenced engine decision");
  const existing = recorded(db,input);
  if (existing?.decision) return existing.decision;
  if (!existing) appendEvent(db,input,origin);
  const decision=step(state,input);
  const next=apply(state,decision);
  commitEvent(db,input,state,decision,commit=>project?.(decision,next,commit));
  rememberReading(db,input);
  return decision;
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
