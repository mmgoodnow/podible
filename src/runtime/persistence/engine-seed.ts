import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import { libraryFormats, type LibraryFormat } from "@podible/application/formats";
import type { Change, Facts } from "@podible/engine/values/engine";
import { decide, emptySlice } from "@podible/lifecycle/engine-decision";
import { fingerprint } from "@podible/lifecycle/rankings";
import { SelectionStore, selectedCopyId } from "@podible/lifecycle/selections";
import { crossSeedCommandSchema, crossSeedPolicySchema, seedCommandHash, type CrossSeedCommand, type CrossSeedOrigin,
  type CrossSeedScope, type SeedCommand, type SeedReceipt } from "../../media/cross-seed-state";
import { selectedCopyOffer } from "../../media/selected-copies";
import { releaseOfferSchema, type ReleaseOffer } from "../../media/release-offer";
import { retainedRelease } from "../../media/release-retrieval";
import { crossSeed, releaseHealth } from "./transfers";
import { registeredGrant, scopeItems } from "./engine-seed-scope";
export { scopeItems, activeItems } from "./engine-seed-scope";
import { offers } from "./engine-intake";
import { enqueueReuse } from "./engine-reuse";
import { journal } from "@podible/lifecycle/engine-journal";

type Source = Extract<Change,{kind:"queue-reuse"}>;
type Session = { state:Facts; discovery:{offers:ReleaseOffer[]}; setup:{source?:string} };
type Grant = Extract<SeedCommand,{listing:unknown}>["grant"];
const exact={version:2,minimumReuseRatio:1,maximumExtraBytes:0} as const;

// The ID is server-owned. A refreshed inbox URL can rotate independently
// of the immutable title, hash, tracker, and release revision.
export function crossSeedOffer(db: Database, command: CrossSeedCommand): ReleaseOffer {
  const {scope,selectionCopyId,releaseId}=command;
  const copy=selectionCopyId && selectedCopyOffer({selections:new SelectionStore(db)},scope,selectionCopyId);
  if (copy && !copy.inboxId) return copy;
  const id=copy ? copy.inboxId : releaseId;
  if (!id) throw Error("Missing reuse candidate");
  const [row]=offers(db,[id]);
  if (!row || row.media!==scope.media) throw Error("Reuse release is not a retained result for this media type");
  return copy ? retainedRelease(copy,row) : row;
}

function identity(hash?:string|null) {
  return hash && /^[0-9a-f]{40}$/i.test(hash) ? hash.toLowerCase() : undefined;
}

function submitSeed<C extends SeedCommand>(db: Database, command:C,
  facts: Pick<SeedReceipt,"offerKey"|"advertisedHash"|"origin"|"feedReleaseId"|"items"|"versions"|"inventoryRevision">): SeedReceipt<C> {
  if (!db.inTransaction) throw Error("Unfenced reuse request");
  const receipt={command,commandHash:seedCommandHash(command),createdAt:new Date().toISOString(),...facts};
  enqueueReuse(db,receipt);
  return receipt;
}

export function manualSeed(db: Database, command: CrossSeedCommand, evidence:(row:ReleaseOffer)=>Facts) {
  const previous=crossSeed(db).seedReceipt(command.operationId);
  if (previous) {
    const prior=previous.command.policy;
    const same=prior.version===1 && command.policy.version===2 &&
      prior.minimumReuseRatio===command.policy.minimumReuseRatio &&
      prior.maximumExtraBytes===command.policy.maximumExtraBytes &&
      seedCommandHash({...command,policy:prior})===previous.commandHash;
    if (!("scope" in previous.command) || (!same && previous.commandHash!==seedCommandHash(command)))
      throw Error("Reuse operation UUID belongs to another command");
    return {...previous,command:previous.command};
  }
  if (!scopeItems(db,command).length) throw Error("No active requested files for this target");
  const row=crossSeedOffer(db,command);
  const facts=evidence(row);
  forwardCandidates(db,facts,{scope:command.scope,rows:[row],origin:"manual",manual:command});
  const result=crossSeed(db).receipt(command.operationId);
  if (!result) throw Error("Release is not compatible with the requested active files");
  return result;
}

type Batch = {
  rows:ReleaseOffer[]; origin?:CrossSeedOrigin; acquisition?:string; backfillId?:string;
  manual?:CrossSeedCommand; results?:string[];
} & ({scope:CrossSeedScope} | {grant:Grant;sourceFormat:LibraryFormat});

function provenance(batch:Batch, offer:ReleaseOffer) {
  if (batch.origin && !(batch.acquisition && offer.inboxId)) return batch.origin;
  return "via" in offer && offer.via==="push" ? "autobrr" : "rss";
}

function priorReceipt(db:Database, batch:Batch, offer:ReleaseOffer) {
  const repo=crossSeed(db);
  const hash=identity(offer.infoHash);
  const attempts="scope" in batch ? repo.attemptsForOffer(batch.scope,offer.key,hash)
    : repo.attemptsForOffer(batch.grant,offer.key,hash);
  const prior=attempts.find(row=>!row.outcome || repo.hasRegistration(row));
  if (!prior) return;
  const origins=prior.origins ?? (prior.origin ? [prior.origin] : []);
  const origin=provenance(batch,offer);
  if (!origins.includes(origin) || (offer.inboxId && !prior.feedReleaseId))
    repo.saveReceipt({...prior,origins:[...new Set([...origins,origin])],feedReleaseId:prior.feedReleaseId ?? offer.inboxId});
  return prior.command.operationId;
}

function record(db:Database, batch:Batch, offer:ReleaseOffer, source:Source, selected:ReleaseOffer|undefined) {
  const {acquisition,backfillId}=batch;
  const origin=provenance(batch,offer);
  const revision=fingerprint([...source.versions].sort());
  const target="scope" in batch ? batch.scope : batch.grant.workId;
  const operationId=batch.manual?.operationId ?? selectedCopyId(JSON.stringify([target,offer.key,revision,backfillId]));
  if (crossSeed(db).seedReceipt(operationId)) return false;
  let command:SeedCommand;
  if ("grant" in batch) {
    command={operationId,grant:batch.grant,listing:offer,sourceFormat:batch.sourceFormat,policy:exact};
  } else if (batch.manual) {
    command=batch.manual;
  } else {
    let selectionCopyId:string|undefined;
    if (acquisition && !offer.inboxId) {
      if (!selected) throw Error("Missing selected release");
      const saved=new SelectionStore(db).remember(batch.scope,acquisition,selected,[offer]);
      selectionCopyId=saved.copies.find(copy=>copy.offer.key===offer.key)?.id;
    }
    command=crossSeedCommandSchema.parse({operationId,scope:batch.scope,selectionCopyId,releaseId:offer.inboxId});
  }
  submitSeed(db,command,{origin,offerKey:offer.key,advertisedHash:identity(offer.infoHash),feedReleaseId:offer.inboxId,
    inventoryRevision:revision,items:[...source.items],versions:[...source.versions]});
  batch.results?.push(operationId);
  return true;
}

// All sources project the same reading. Never fetch a descriptor here.
// A standalone decision stores references and claims, never tracker URLs.
export function forwardCandidates(db:Database, state:Facts, batch:Batch) {
  if (!state.versions.some(v=>v.status==="active") || !state.batches.length) return 0;
  const health=releaseHealth(db);
  const byId=new Map(batch.rows.map(o=>[o.key,o]));
  const selected=new Set(state.transfers.map(t=>t.release));
  if (batch.rows.every(row=>selected.has(row.key))) return 0;
  const hashes=batch.rows.flatMap(row=>identity(row.infoHash) ?? []);
  const registered=new Set(typedAll(db,sql<{hash:string}>`
    SELECT native_id AS hash FROM lifecycle_transfers WHERE registration_id IS NOT NULL
      AND native_id IN (SELECT value FROM json_each(${JSON.stringify(hashes)}))`).map(r=>r.hash));
  const known=batch.rows.map(row=>{
    const hash=identity(row.infoHash);
    const previous=priorReceipt(db,batch,row);
    if (previous) batch.results?.push(previous);
    return {release:row.key,provider:row.provider,...(hash && {identity:hash}),registered:!!previous || (!!hash && registered.has(hash)),
      blocked:health.isOfferBlocked(row),selected:selected.has(row.key)};
  });
  const {catalog,policy,demands,batches,readings,versions}=state;
  // The winner may be absent from a later RSS/backfill page. Recover its
  // actual provider from the saved discovery instead of guessing from a hash.
  const historical=typedAll(db,sql<{release:string;provider:string;hash:string;offer:string}>`
    SELECT DISTINCT t.offer_key AS release,l.value->>'$.provider' AS provider,t.native_id AS hash,l.value AS offer
    FROM lifecycle_publications p JOIN lifecycle_version_origins o ON o.version_id=p.version_id
    JOIN lifecycle_transfers t ON t.id=o.transfer_id
    JOIN lifecycle_engine_events e ON e.acquisition_id=o.acquisition_id
    JOIN json_each(coalesce(e.facts->'$.feed.offers',e.facts->'$.offers')) l
    WHERE p.item_id IN (SELECT value FROM json_each(${JSON.stringify(versions.map(v=>v.item))}))
      AND p.status='active' AND l.value->>'$.key'=t.offer_key`);
  for (const row of historical) if (!selected.has(row.release))
    known.push({release:row.release,provider:row.provider,identity:row.hash,registered:true,selected:true,blocked:false});
  const facts:Facts={...emptySlice(state.guards),catalog,policy,demands,batches,readings,versions,
    ...(!batch.origin && state.assignments && {assignments:state.assignments}),
    defects:state.defects,
    files:state.files.map(f=>({...f,pathRef:f.id}))};
  const budgets="grant" in batch ? exact : batch.manual?.policy ?? crossSeedPolicySchema.parse({});
  const reusePolicy={minReuseRatio:budgets.minimumReuseRatio,maxExtraDownloadBytes:budgets.maximumExtraBytes};
  let count=0;
  decide(db,facts,{id:crypto.randomUUID(),at:new Date().toISOString(),
    event:{kind:"reuse-candidates",keys:batches.map(b=>b.key),known,policy:reusePolicy}},decision=>{
    for (const change of decision.changes) {
      if (change.kind!=="queue-reuse") continue;
      const offer=byId.get(change.release);
      if (!offer) throw Error("Unbound reuse evidence");
      const original=change.origins[0];
      const picked=byId.get(original) ?? (batch.acquisition && !offer.inboxId && "scope" in batch
        ? releaseOfferSchema.parse(JSON.parse(historical.find(row=>row.release===original)?.offer ?? "null")) : undefined);
      if (record(db,batch,offer,change,picked)) count++;
    }
  },{target:catalog?.work});
  return count;
}

export function forwardSaved(db:Database, {state,discovery,setup}:Session, guard:()=>void) {
  guard();
  const item=state.catalog?.items[0]?.id;
  const acquisition=state.guards.find(g=>g.scope==="lease")?.id;
  if (!item || !acquisition || !state.catalog) return;
  const media=libraryFormats.find(type=>item.startsWith(type+":"));
  const saved={acquisition,rows:discovery.offers,origin:"acquisition-search" as const};
  if (media) return forwardCandidates(db,state,{...saved,scope:{media,targetId:Number(item.split(":")[1])}});
  const sourceFormat=libraryFormats.find(type=>type===setup.source);
  const owner=crossSeed(db).reuseOwner(state.catalog.work);
  if (owner && sourceFormat) return forwardCandidates(db,state,{...saved,sourceFormat,
    grant:registeredGrant(db,owner.requestId,owner.userId)});
}

// Registered catalogs may replay the saved batch on demand. Ownership is
// resolved from the caller, never inferred from another listener's request.
export function reuseSavedItems(db:Database, requestId:string, userId:number,
  restore:(id:string,rows:ReturnType<ReturnType<typeof journal>["read"]>)=>Session) {
  const grant=registeredGrant(db,requestId,userId);
  const rows=typedAll(db,sql<{id:string}>`SELECT DISTINCT publisher_id AS id FROM lifecycle_publications
    WHERE version_id=${grant.version} AND status='active'`);
  if (rows.length!==1) throw Error("Missing publication evidence");
  const id=rows[0]!.id;
  const {state,setup,discovery}=restore(id,journal(db,id).read());
  const sourceFormat=libraryFormats.find(type=>type===setup.source);
  if (!sourceFormat || state.catalog?.work!==grant.workId) throw Error("Unregistered work source");
  const results:string[]=[];
  forwardCandidates(db,state,{grant,sourceFormat,rows:discovery.offers,origin:"manual",results});
  return {requestId,jobId:null,operationId:results[0] ?? null};
}
