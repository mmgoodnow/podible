import { sql, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { apply, emptySlice, step } from "@podible/engine/step";
import { readCheckpoint, type Work } from "./engine-work";
import { rememberReading } from "./engine-readings";
import type { Facts, Input, Decision, Action, Receipt, Event, OwnershipGraph, ResourceRef } from "@podible/engine/values/engine";
import { acceptInput, commitEvent, acquisitionInputs, type Commit, type Origin } from "./engine-commit";

export { emptySlice };

// Previews and committed observations reduce exactly the same facts. Only
// the caller holding the write transaction may project the resulting state.
function evaluate(state: Facts, input: Input) {
  const decision=step(state,input);
  return { decision, next: apply(state, decision) };
}

// Repeated healthy samples need no new work. Only the reducer
// determines whether a new observation requires action or another poll.
export function transferObservation(event:Extract<Event,{kind:"layout-observed"}>) {
  const state=emptySlice([{scope:"transfer",id:event.target,revision:event.revision}]);
  const {decision}=evaluate(state,{id:"preview",at:new Date().toISOString(),event});
  if (decision.effects.length || decision.wakes.length) return state;
}

function singleIntent(decision:Decision) {
  if (decision.effects.length>1) throw Error("Concurrent lifecycle actions");
  return decision.effects[0];
}

// The scheduling cursor names the only dispatchable instruction. An
// undecided input still needs the preceding grant to validate its reply.
export function acquisitionStore(db:Database, owner:string) {
  function current() {
    const frame=readCheckpoint(db,owner);
    if (!frame) return;
    const {decided,intent,...saved}=frame;
    const instruction=singleIntent(saved.last);
    if ((decided && (instruction?.id ?? null)!==intent) || (instruction &&
        !saved.state.intents.some(i=>i.id===instruction.id && JSON.stringify(i)===JSON.stringify(instruction))))
      throw Error("Mismatched acquisition instruction");
    return saved;
  }
  return {...acquisitionInputs(db,owner),current};
}

// Scheduling and progress readers need only the current action's identity
// and bindings. The dispatchable instruction stays inside this gateway.
export function currentWork(decision:Decision):Work {
  const intent=singleIntent(decision);
  const action=intent?.action;
  return {
    kind:action?.kind ?? null, intent:intent?.id ?? null,
    pendingWrite:awaitingRegistration(decision) || awaitingPublication(decision),
    ...(action?.kind==="add" && {client:action.placement.client,revision:action.expected.revision}),
    ...(action?.kind==="observe-transfer" && {transfer:action.transfer}),
    ...((action?.kind==="publish" || action?.kind==="check-publication") &&
      {version:action.version,destination:action.destination}),
  };
}

// One transaction applies each decision and all its projections. On RSS
// retries only a read-only lookup may run again against the same page.
export function decide(db: Database, state: Facts, input: Input,
  project?: (decision: Decision, next: Facts, commit: Commit)=>void, origin: Origin = {}): Decision {
  if (!db.inTransaction) throw Error("Unfenced engine decision");
  if (!acceptInput(db,input,origin)) {
    if (input.event.kind==="arrived") {
      const lookup=evaluate(state,input).decision;
      if (lookup.effects.some(e=>e.action.kind!=="lookup")) throw Error("Unexpected arrival action");
      return lookup;
    }
    return {guards:state.guards,changes:[],effects:[],wakes:[],
      reasons:[{subject:input.id,reason:"duplicate",evidence:[]}]};
  }
  const { decision, next } = evaluate(state, input);
  const action = decision.effects[0]?.action;
  const grant = action?.kind==="publish" ? action.handoff ?? null : undefined;
  commitEvent(db,input,state,decision,next,grant,currentWork(decision),commit=>project?.(decision,next,commit),origin);
  rememberReading(db,input);
  return decision;
}

// The preview, an operator replay and a background observation use the
// same reducer. Database changes are projected inside the caller's writer.
// A local view repair is an external effect, with a receipt like any other.
export function publicationDecision(event: Extract<Event,{kind:"view-observed"}>,
  commit?: {db: Database; id: string; repair(): void}) {
  const state = emptySlice([{scope:"publication",id:event.target,revision:event.revision}]);
  const input = {event,id:commit?.id ?? "preview",at:new Date().toISOString()};
  const origin = {target:"recovery:"+event.target};
  const decision = commit ? decide(commit.db,state,input,undefined,origin) : evaluate(state,input).decision;
  const recovery = decision.changes.find(c=>c.kind==="recover-items");
  if (recovery) return {action:"queue-acquisition" as const,recovery};
  if (decision.effects.length) {
    if (commit) runEffect(decision, action => {
      if (action.kind!=="repair-view" || action.target!==event.target || action.revision!==event.revision)
        throw Error("Invalid repair authority");
      commit.repair();
      return {result:{kind:"view-repaired",target:event.target,revision:event.revision} as const};
    }, receipt => decide(commit.db,apply(state,decision),{
      id:receipt.receipt.intent+":receipt",at:receipt.receipt.at,event:receipt,
    },undefined,origin));
    return {action:"repair-view" as const};
  }
  return {action:decision.reasons.some(r=>r.reason==="duplicate") ? "none" as const : "blocked" as const};
}

// Read-only eligibility and pressure previews can never reserve a removal.
// Only the writer transaction can apply that decision.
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

// A resumable target already holds its current state after the latest
// decision, or the preceding state while its new input awaits processing.
export function lastDecision(db:Database,target:string) {
  const row=typedGet(db,sql<{turn:number;event_id:string;at:string;event:string;state:string;decision:string|null}>`
    SELECT turn,event_id,at,event,state,decision FROM lifecycle_engine_targets WHERE target=${target}`);
  if (!row) return;
  const input:Input={id:row.event_id,at:row.at,event:JSON.parse(row.event)};
  const last=row.decision ? JSON.parse(row.decision) as Decision : undefined;
  return {turn:row.turn,input,state:JSON.parse(row.state) as Facts,last};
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
  const intent=singleIntent(decision);
  if (!intent) return;
  const deliver=(observation:O)=>commit({kind:"receipt",receipt:{
    intent:intent.id,at:at ?? new Date().toISOString(),result:observation.result,
  }},observation);
  const observation=observe(intent.action);
  return observation instanceof Promise ? observation.then(deliver) : deliver(observation);
}
