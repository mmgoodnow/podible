import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import type { LibraryFormat } from "@podible/application/formats";
import type { BatchIndex, Decision, Event, Facts, File, Inspection, Slice } from "@podible/engine/values/engine";
import type { Catalog } from "@podible/engine/values/evidence";
import type { Registration } from "@podible/engine/values/family";
import { assignFeed, indexTerms, type Commit } from "@podible/lifecycle/engine-journal";
import { fingerprint } from "@podible/lifecycle/rankings";
import { listing, type FeedOffer } from "../../media/lifecycle-listings";
import type { ReleaseOffer } from "../../media/release-offer";
import { defaultPolicy } from "../../media/lifecycle-policy";
import { indexTitles, titleTerms } from "../../media/lifecycle-matching";
import { arrival, describe, offers, type Offer } from "./engine-intake";
import { previousExtents, projectCatalog, readActive, selectionPin } from "./engine-request";
import { aliases, scopes, type Claim } from "./engine-feed-targets";
import { openOwners, projectAssignments, type Registry } from "./engine-feed-storage";
import { signalFeed } from "./engine-feed-signal";
import { decide, emptySlice, runEffect } from "@podible/lifecycle/engine-decision";
import { cachedReading } from "@podible/lifecycle/engine-readings";
import { operations } from "./jobs";
import { forwardCandidates } from "./engine-seed";
import { seedClaims } from "./engine-seed-scope";
import type { CrossSeedScope } from "../../media/cross-seed-state";

export { wantedFormats } from "./engine-feed-targets";
export type { FeedOffer } from "../../media/lifecycle-listings";

// An assignment remains pending until the owning worker has durably saved
// the exact input. A crash before committing cannot lose the observation.
function pendingIds(db: Database, acquisitionId: string) {
  const pending = typedAll(db, sql<{ id: number }>`
    SELECT d.release_id AS id FROM lifecycle_engine_deliveries d
    WHERE d.acquisition_id=${acquisitionId} AND d.release_id NOT IN (
      SELECT seen.value FROM lifecycle_engine_events e
      JOIN json_each(coalesce(e.facts->'$.feed.inboxIds',e.facts->'$.inboxIds')) seen
      WHERE e.acquisition_id=${acquisitionId} AND seen.type='integer'
    ) ORDER BY d.release_id LIMIT 100`);
  return pending.map(row => row.id);
}

export function pendingFeed(db: Database, acquisitionId: string) {
  return offers(db,pendingIds(db,acquisitionId));
}

// A new request can identify an earlier page without re-polling the indexer.
// Intersect all alias terms before reading payloads. Check token boundaries
// again on the complete title, then give the reader the original neighbors.
export function retainedFeed(db: Database, catalog: Catalog, source: string, limit:number): FeedOffer[] {
  const names=catalog.groups.flatMap(g=>g.names);
  const aliases=names.map(name=>[...new Set(titleTerms(name))]).filter(terms=>terms.length);
  if (!aliases.length) return [];
  const rows=typedAll(db,sql<{id:number;page:string}>`
    WITH candidates AS (
      SELECT t.release_id AS id,t.page FROM json_each(${JSON.stringify(aliases)}) a
      JOIN json_each(a.value) term JOIN lifecycle_engine_terms t ON t.term=term.value AND t.media=${source}
      GROUP BY t.release_id,t.page,a.key HAVING count(*)=json_array_length(a.value)
    )
    SELECT DISTINCT id,page FROM candidates ORDER BY id DESC LIMIT ${limit}`);
  if (!rows.length) return [];
  const candidates=offers(db,rows.map(r=>r.id));
  const linked=new Set(indexTitles(candidates.map(o=>({id:o.key,title:o.title})))(names));
  const matches=candidates.filter(o=>linked.has(o.key));
  if (!matches.length || matches.length===limit) return matches;
  // Fill only spare capacity, and only with neighbors that shared an
  // original source page and format. Never displace a direct reference.
  const selected=new Set(matches.map(o=>o.inboxId));
  const pages=rows.filter(r=>selected.has(r.id)).map(r=>r.page);
  const adjacent=typedAll(db,sql<{id:number}>`
    SELECT DISTINCT release_id AS id FROM lifecycle_engine_terms
    WHERE media=${source} AND page IN (SELECT value FROM json_each(${JSON.stringify(pages)}))
    AND release_id NOT IN (SELECT value FROM json_each(${JSON.stringify([...selected])}))
    ORDER BY release_id DESC LIMIT ${limit-selected.size}`);
  return [...matches,...offers(db,adjacent.map(r=>r.id))].sort((a,b)=>a.inboxId-b.inboxId);
}

type Group = ReturnType<typeof describe> & {media:LibraryFormat; ids:number[]; works:Map<string,string[]>};
function lookup(db:Database, rows:Offer[]) {
  const groups:Group[]=[];
  for (const media of new Set(rows.map(o=>o.media))) {
    const members=rows.filter(o=>o.media===media);
    const description=describe(members);
    const find=indexTitles(description.listings);
    const works=new Map<string,string[]>();
    for (const {work,names} of aliases(db,media)) {
      const ids=find(names);
      if (ids.length) works.set(work,ids);
    }
    groups.push({...description,media,ids:members.map(o=>o.inboxId),works});
  }
  return groups;
}

// Each accepted page reaches the reducer before any catalog, request or
// quality lookup. A missing association is still a first-class observation.
export function routeFeed(db: Database, registry: Registry, registrationFor: (format:string)=>Registration,
  sourceJobId: number, ids: number[]) {
  if (!db.inTransaction) throw Error("Unfenced discovery");
  const {rows,input}=arrival(db,ids);
  const {at,event:{page}}=input;
  const origin={sourceJobId};
  const state=emptySlice([{scope:"batch",id:page.id,revision:page.revision}]);
  let observed:Facts|undefined;
  const attempted=decide(db,state,input,(_,next)=>{
    observed=next;
    for (const row of rows) indexTerms(db,page.id,row.media,row.inboxId,titleTerms(row.title));
  },origin);
  let groups:Group[]=[];
  runEffect(attempted,action=>{
    if (action.kind!=="lookup" || action.page!==page.id) throw Error("Unexpected page lookup");
    groups=lookup(db,rows);
    const matches=groups.flatMap(g=>[...g.works].map(([work,listings])=>({work,listings})));
    return {result:{kind:"references",page:page.id,matches} as const};
  },event=>{
    if (observed) decide(db,observed,{id:page.id+":lookup",at,event},undefined,origin);
  },at);
  let retry=false;
  for (const group of groups) {
    if (!group.works.size) continue;
    const registration=registrationFor(group.media==="audio"?"audiobook":group.media);
    for (const [target,claims] of scopes(db,group.media,[...group.works.keys()])) {
      const decision=readGroup(db,registry,registration,group,sourceJobId,target,claims);
      if (decision.reasons.some(r=>r.reason==="busy" || r.reason==="capacity")) retry=true;
    }
  }
  return retry;
}

function evidenceFor(db:Database, registration:Registration,
  group: Pick<Group,"media"|"ids"|"revision">, claims:Claim[], sourceJobId?:number) {
  const {media,ids,revision}=group;
  const itemIds=claims.map(c=>c.item);
  const {catalog,format,profile}=projectCatalog(db,claims[0]!.work,media,itemIds);
  if (registration.format!==format) throw Error("Mismatched feed reader");
  const owners=sourceJobId===undefined ? [] : openOwners(db,itemIds,sourceJobId);
  const evidence:{files:File[];inspections:Inspection[]}={files:[],inspections:[]};
  const current=claims.map(c=>readActive(db,c.item,evidence));
  const at=new Date().toISOString();
  const state:Slice={
    ...emptySlice([{scope:"catalog",id:catalog.work,revision:catalog.revision},
      {scope:"owners",id:catalog.work,revision:fingerprint(owners)}]),
    catalog:{work:catalog.work,revision:catalog.revision,fields:registration.fields,items:catalog.items,...(catalog.itemSets && {itemSets:catalog.itemSets}),queries:[]},
    policy:defaultPolicy(catalog,registration,profile),
    demands:claims.flatMap(c=>c.demand && c.created && c.source ? [{
      id:JSON.stringify([c.demand,c.item]),actor:c.actor===null?c.demand:String(c.actor),item:c.item,
      generation:Date.parse(c.created),source:c.source,purpose:"library" as const,state:"wanted" as const,
      ...selectionPin(db,c.item),
    }] : []),
    // Discovery needs only the verified identity. The owning worker resolves
    // the managed path again before any use of the file.
    files:evidence.files.map(({id,revision,device,bytes})=>({id,revision,device,bytes,pathRef:id})),
    inspections:evidence.inspections,
    extents:media==="audio"?previousExtents(db,null,itemIds):[],
    versions:current.flatMap(v=>v && v!=="unverified"?[v]:[]),
    claims:claims.map(({item},i)=>({
      item,...(current[i]==="unverified" && {active:"unverified" as const}),
      owners:owners.filter(o=>o.item===item).map(o=>({
        owner:o.owner,busy:!!o.busy,delivered:!!o.delivered,
        pendingAfterDelivery:new Set([...pendingIds(db,o.owner),...ids]).size,
      })),
    })),
  };
  const key:BatchIndex["key"]={work:catalog.work,catalog:catalog.revision,format,reader:registration.readerVersion,
    schema:registration.schema,kind:"listings",batch:"feed:"+revision,revision};
  return {catalog,key,state,at};
}

export function manualEvidence(db: Database, registration: Registration, scope:CrossSeedScope, offer:ReleaseOffer) {
  const claims=seedClaims(db,scope);
  if (!claims.some(c=>c.demand)) throw Error("No active request for this target");
  const row=listing(offer,[{via:"manual",source:offer.provider}]);
  const revision=fingerprint([row]);
  const {catalog,state,key}=evidenceFor(db,registration,{media:scope.media,ids:[],revision},claims);
  const reading=registration.reader.readListings({catalog,listings:[row],key});
  const source={source:offer.provider,externalId:row.id,revision:row.revision};
  const input:BatchIndex={key,listings:[{id:row.id,source,...(row.bytes!==undefined && {bytes:row.bytes})}]};
  return {...state,batches:[input],readings:[reading]};
}

// A backfill supplies retained observations for a known work. Use the same
// reader and claim projection as live RSS, without admitting acquisitions.
export function backfillCandidates(db:Database, registration:Registration, scope:CrossSeedScope,
  ids:number[], origin:"backfill-history"|"backfill-search", backfillId:string) {
  if (!ids.length) return 0;
  const claims=seedClaims(db,scope);
  if (!claims.some(c=>c.demand)) return 0;
  const rows=offers(db,ids);
  if (rows.some(row=>row.media!==scope.media)) throw Error("Mixed backfill formats");
  const {listings,index,revision}=describe(rows);
  const {catalog,state,key}=evidenceFor(db,registration,{media:scope.media,ids,revision},claims);
  const reading=cachedReading(db,key) ?? registration.reader.readListings({catalog,listings,key});
  return forwardCandidates(db,{...state,batches:[{key,listings:index}],readings:[reading]},
    {scope,rows,origin,backfillId});
}

function readGroup(db: Database, registry: Registry, registration: Registration, group: Group,
  sourceJobId:number, target:number, claims:Claim[]) {
  const {media,ids,listings,index}=group;
  const {catalog,key,state,at}=evidenceFor(db,registration,group,claims,sourceJobId);
  const origin={sourceJobId,target:String(target)};
  function project(decision: Decision,next: Facts,commit:Commit) {
    if (next.versions.length && next.readings.length)
      forwardCandidates(db,next,{scope:{media,targetId:target},rows:offers(db,ids)});
    const assigned=new Set(decision.changes.flatMap(c=>c.kind==="assign"?[c.item]:[]));
    if (!assigned.size) return;
    const recipients=projectAssignments(db,registry,media,target,claims.filter(c=>assigned.has(c.item)),commit);
    for (const {acquisition} of recipients) {
      assignFeed(db,acquisition.id,commit,ids);
      operations(db).wake("acquisition:"+acquisition.id);
      signalFeed(db,acquisition.id);
    }
  }
  const reading=cachedReading(db,key);
  const event:Event={kind:"batch",input:{key,listings:index},...(reading && {reading})};
  let next:Facts=state;
  const decision=decide(db,state,{id:crypto.randomUUID(),at,event},(d,s,c)=>{next=s;project(d,s,c);},origin);
  return runEffect(decision,action=>{
    if (action.kind!=="read-listings" || fingerprint(action.key)!==fingerprint(key)) throw Error("Unexpected discovery action");
    const value=registration.reader.readListings({catalog,listings,key});
    return {result:{kind:"listings-read",value} as const};
  },event=>decide(db,next,{id:crypto.randomUUID(),at,event},project,origin),at) ?? decision;
}
