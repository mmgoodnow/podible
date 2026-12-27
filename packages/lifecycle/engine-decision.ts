import type { Database } from "bun:sqlite";
import { apply, step } from "@podible/engine/step";
import { rememberReading } from "./engine-readings";
import type { Facts, Input, Decision } from "@podible/engine/values/engine";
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
