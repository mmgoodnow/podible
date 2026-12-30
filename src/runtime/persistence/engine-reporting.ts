import type { Database } from "bun:sqlite";
import { sql, typedGet } from "@podible/database";
import type { Attempt, Decision, Reason } from "@podible/engine/values/engine";
import type { Listing } from "@podible/engine/values/evidence";
import type { RejectionReason } from "@podible/engine/rejections";
import type { LibraryFormat } from "@podible/application/formats";
import { AttemptStore } from "@podible/lifecycle/store";
import { movies, tv } from "./video";
import { releaseInbox } from "./transfers";

const reasons: Partial<Record<Reason,RejectionReason>> = {
  oversize:"oversize", unapproved:"blocked", excluded:"blocked", capacity:"capacity", "no-progress":"stalled",
  unavailable:"missing-transfer", unverified:"invalid-files", conflict:"coverage", "not-better":"not-improved",
  "reuse-mismatch":"reuse", defect:"wrong-file",
};

// Project only transitions from the committed turn. The same release can
// cover several items, and an observation can change several releases.
export function reportAttempts(db:Database, owner:string, media:LibraryFormat, target:number,
  decision:Decision, prior:readonly Attempt[], listings:readonly Listing[], at:string) {
  const groups = new Map<string,{release:string;reason?:RejectionReason;items:Set<string>}>();
  for (const change of decision.changes) {
    if (change.kind!=="set-attempt") continue;
    const {id,release,item,phase,reason} = change.attempt;
    const rejected = phase==="rejected" && reason && reasons[reason];
    if (!rejected && phase!=="receiving") continue;
    if (prior.some(a=>a.id===id && a.phase===phase)) continue;
    const key = JSON.stringify([release,rejected]);
    const group = groups.get(key) ?? {release,reason:rejected || undefined,items:new Set<string>()};
    group.items.add(item);
    groups.set(key,group);
  }
  const stopped = decision.changes.some(c=>c.kind==="set-acquisition" && c.acquisition.phase==="exhausted");
  if (!groups.size && !stopped) return;
  const operation = typedGet(db, sql<{receipt:number;reason:string}>`
    SELECT o.receipt,a.reason FROM operations o JOIN lifecycle_acquisitions a ON a.id=${owner}
    WHERE o.id='acquisition:'||a.id AND o.kind='acquisition' AND o.input_json->>'$.acquisitionId'=a.id`);
  if (!operation || !db.inTransaction) throw Error("Unfenced decision history");
  const action = stopped ? "stop" : "next";
  // Books expose the same stop through Activity. Video also has an
  // existing per-title event stream for the requesting viewer.
  if (stopped && (media==="movie" || media==="tv")) {
    const fixed = decision.reasons.some(r=>r.reason==="pin");
    const issue = [...groups.values()].find(g=>g.reason)?.reason;
    const reason = issue==="oversize" ? "Release exceeds the size limit. " : "";
    const events = media==="movie" ? movies(db) : tv(db);
    events.event(target, Number(owner.split(":")[1]), owner+":exhausted", "blocked",
      reason + (fixed ? "Choose another release." : "Automatic acquisition attempts exhausted."));
  }
  const inbox = releaseInbox(db);
  const kind = media==="audio" || media==="ebook" ? "book:"+media : media;
  const purpose = operation.reason==="upgrade" || operation.reason==="recovery" ? operation.reason : "initial";
  for (const {release,items,reason} of groups.values()) {
    if (!reason && (media==="movie" || media==="tv")) {
      const events = media==="movie" ? movies(db) : tv(db);
      events.event(target, Number(owner.split(":")[1]), owner+":receiving:"+release, "downloading", "Downloading selected release");
    }
    const entries = [...new Set(listings.find(l=>l.id===release)?.foundBy.flatMap(origin=>
      origin.via==="feed" ? [Number(origin.entry)] : []))];
    new AttemptStore(db).decision(owner, {jobId:operation.receipt,releaseId:"offer:"+release,
      ...(entries.length && {feed:{entries,kind,target}}),...(reason && {reason,action})},at,[...items]);
    if (!reason) for (const entry of entries) inbox.recordPick(entry,media,target,purpose);
  }
}
