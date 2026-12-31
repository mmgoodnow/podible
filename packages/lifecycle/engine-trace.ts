import type { Database } from "bun:sqlite";
import type { Decision, Facts, Input } from "@podible/engine/values/engine";
import type { Origin } from "./engine-commit";

type Turn = { acquisitionId:string; turn:number; facts?:object; metainfo?:Uint8Array };
export type TraceEntry =
  | {kind:"input"; input:Input; origin:Origin; turn?:Turn}
  | {kind:"decision"; input:Input; facts:Facts; decision:Decision}
  | {kind:"forget"; owners:readonly string[]};

type Observer = (entry:TraceEntry)=>void;
const observers = new WeakMap<Database, Observer>();

// Local debugging only. A trace may contain private offer URLs and torrent
// metadata. No default observer, automatic logging or application tables.
// These observations include attempted work, even if its transaction rolls back.
export function observeEngine(db:Database, observer:Observer) {
  observers.set(db,observer);
  return () => {
    if (observers.get(db)===observer) observers.delete(db);
  };
}

export function captureEngineTrace(db:Database, limit=128) {
  if (!Number.isSafeInteger(limit) || limit<1) throw Error("Invalid engine trace limit");
  const entries:TraceEntry[]=[];
  const stop=observeEngine(db,entry=>{
    if (entries.length===limit) entries.shift();
    entries.push(entry);
  });
  function clear() { entries.length=0; }
  return {entries:entries as readonly TraceEntry[], clear, stop, [Symbol.dispose](){ stop(); clear(); }};
}

function emit(db:Database, entry:()=>TraceEntry) {
  const observer=observers.get(db);
  if (!observer) return;
  // A broken recorder cannot alter a decision, break a commit or trigger retries.
  try { observer(structuredClone(entry())); }
  catch { if (observers.get(db)===observer) observers.delete(db); }
}

export function traceInput(db:Database,input:Input|(()=>Input),origin:Origin={},turn?:Turn) {
  emit(db,()=>({kind:"input",input:typeof input==="function" ? input() : input,origin,turn}));
}
export function traceDecision(db:Database,input:Input,facts:Facts,decision:Decision) {
  emit(db,()=>({kind:"decision",input,facts,decision}));
}
export function traceForget(db:Database,owners:readonly string[]) {
  emit(db,()=>({kind:"forget",owners}));
}
