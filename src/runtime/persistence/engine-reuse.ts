import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import { formatJobs } from "@podible/application/formats";
import { reuseId } from "@podible/application/reuse-command";
import { appendEvent, clearTarget, descriptor } from "@podible/lifecycle/engine-commit";
import { emptySlice, lastDecision } from "@podible/lifecycle/engine-decision";
import type { Decision, Event } from "@podible/engine/values/engine";
import { immediateTransaction } from "../../db-transaction";
import { seedCommandHash, type SeedReceipt, type OptimisticRegistration } from "../../media/cross-seed-state";
import { reserveReuseTorrent } from "../../media/reuse-registration";
import { crossSeed, releaseHealth, transfers } from "./transfers";
import { operations } from "./operations";
import { readActive } from "./engine-request";
import type { ReleaseOffer } from "../../media/release-offer";
import type { CrossSeedCommand } from "../../media/cross-seed-state";
import { currentFeedOffer } from "./engine-intake";
import { scopeItems } from "./engine-seed-scope";

// Persist the command and schedule exactly one attempt. The operation owns
// the lease only. All authorization and subsequent observations use decide().
export function enqueueReuse<C extends SeedReceipt>(db:Database, receipt:C):C {
  const {operationId}=receipt.command;
  if (receipt.jobId!==undefined || receipt.commandHash!==seedCommandHash(receipt.command))
    throw Error("Invalid reuse command");
  return db.transaction(()=>{
    const repo=crossSeed(db);
    const previous=repo.seedReceipt(operationId);
    if (previous && (previous.commandHash!==receipt.commandHash || previous.jobId!==undefined))
      throw Error("Conflicting reuse identity");
    if (!previous) repo.saveReceipt(receipt);
    operations(db).enqueue(reuseId(operationId),"reuse","run",{operationId});
    return (previous ?? receipt) as C;
  }).immediate();
}

type Pending = Pick<OptimisticRegistration,"ref"|"location"|"planId"|"plan">;
type Source = {id:string;item:string;version:string;path:string;size:number};

// Keep the descriptor through every retry, including a crash after recording
// the outcome. Release it in the transaction that completes the operation.
export function finishReuse(db:Database, operationId:string) {
  const target=reuseId(operationId);
  const current=lastDecision(db,target);
  if (!current?.last || !crossSeed(db).seedReceipt(operationId)?.outcome)
    throw Error("Incomplete seed decision");
  clearTarget(db,target,current.turn);
}

export function reuseStore(db:Database, operationId:string, check:()=>void, lookup:(db:Database, command:CrossSeedCommand)=>ReleaseOffer) {
  const target=reuseId(operationId);
  const repo=crossSeed(db,check);
  const receipt=repo.seedReceipt(operationId);
  if (!receipt || receipt.jobId!==undefined || !receipt.offerKey) throw Error("Unknown seed command");
  const command=receipt.command;
  const health=releaseHealth(db);
  const records=transfers(db,check);
  const transaction = <T>(fn: Parameters<typeof immediateTransaction<T>>[2]) => immediateTransaction(db,check,fn);
  function publication() {
    check();
    const allowed=scopeItems(db,command);
    const ids=receipt!.items ?? allowed;
    if (!ids.length || ids.some(item=>!allowed.includes(item))) return [];
    if ("scope" in command && ids.some(item=>{
      const current=readActive(db,item);
      return !current || current==="unverified" || (receipt!.versions && !receipt!.versions.includes(current.id));
    })) return [];
    const rows=typedAll(db,sql<Source>`SELECT DISTINCT f.id, p.item_id AS item, p.version_id AS version,
      f.path, f.size_bytes AS size FROM lifecycle_publications p
      JOIN lifecycle_version_files v USING(version_id,item_id) JOIN lifecycle_files f ON f.id=v.file_id
      WHERE p.status='active' AND p.item_id IN (SELECT value FROM json_each(${JSON.stringify(ids)}))
      ORDER BY p.item_id, f.id`);
    return ids.every(item=>rows.some(row=>row.item===item)) ? rows : [];
  }
  const latest=()=>lastDecision(db,target);
  function append(previous:ReturnType<typeof latest>,event:Event,metainfo?:Uint8Array) {
    if (latest()?.turn!==previous?.turn) throw Error("Stale seed observation");
    const state=previous?.state ?? emptySlice([{scope:"owners",id:target,revision:receipt!.commandHash}]);
    appendEvent(db,{id:crypto.randomUUID(),at:new Date().toISOString(),event},{target,state,metainfo});
  }
  function project(decision:Decision) {
    const transfer=decision.changes.find(c=>c.kind==="record-transfer");
    if (transfer?.kind==="record-transfer") {
      const registration=repo.optimisticRegistration(operationId);
      if (!registration || !registration.registrationDigest ||
          transfer.transfer.id!==records.byId(registration.torrentId)?.transfer_id ||
          transfer.transfer.identity!==registration.ref.nativeId) throw Error("Unaccepted seed receipt");
      const {plan,ref,torrentId}=registration;
      repo.recordOutcome(receipt!,{kind:"seeding",reason:"Protected optimistic seed",at:new Date().toISOString(),
        infoHash:ref.nativeId,torrentId,planId:plan.id,verification:"assumed",accountingVersion:1,
        reusedBytes:plan.summary.totalBytes,downloadedBytes:0,totalBytes:plan.summary.totalBytes,
        contentFileCount:plan.files.length,sidecarDownloadBytes:0,contentRepairBytes:0},
        plan.files.filter(f=>f.role==="content").map(f=>f.source!.id));
    }
  }
  function finish() {
    const decision=latest()?.last;
    if (!decision) throw Error("Incomplete seed decision");
    if (!repo.seedReceipt(operationId)?.outcome) {
      repo.recordOutcome(receipt!,{kind:"skipped",reason:decision.reasons[0]?.reason ?? "ineligible",at:new Date().toISOString()},[]);
    }
  }
  return {
    receipt, repo, records, publication, latest, append, project, finish,
    offer() {
      if ("scope" in command) return lookup(db,command);
      if ("listing" in command) {
        const {listing,sourceFormat}=command;
        return listing.inboxId ? currentFeedOffer(db,sourceFormat,listing.inboxId,listing) : listing;
      }
    },
    descriptor:()=>descriptor(db,target),
    blocked:(identity?:string)=>health.isOfferBlocked({key:receipt.offerKey!,infoHash:identity ?? null}),
    blockedFile:(file:string)=>health.isLibraryFileBlocked(file),
    reserve(input:Pending) {
      return transaction(()=>{
        const {ref,location}=input;
        if (records.get(ref.clientId,ref.nativeId)) throw Error("Transfer already owned");
        const scope="scope" in command ? command.scope : "listing" in command ?
          {rootId:formatJobs[command.sourceFormat].rootId} : {transfer:command.offer.transfer};
        const row=reserveReuseTorrent(db,{transaction,crossSeed:repo,transfers:records},ref,location,receipt.offerKey!,scope,operationId);
        repo.prepareAdd(operationId,input);
        repo.recordOptimistic(operationId,input);
        return row;
      });
    },
  };
}
