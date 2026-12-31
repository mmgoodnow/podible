import { canRefreshDemand, sameGrant } from "@podible/engine/demand";
import type { Admission, Decision, Defect, Demand, Event, ImportGrant, Input, Policy, Resource, Slice, Version } from "@podible/engine/values/engine";
import type { Catalog, Field, Listing, Some } from "@podible/engine/values/evidence";
import { awaitingEffect, awaitingPublication, awaitingStart } from "@podible/lifecycle/engine-decision";
import type { EngineRow } from "@podible/lifecycle/engine-journal";
import type { ReleaseOffer } from "@podible/application/release-offer";
import type { File, Inspection, SequenceExtent } from "@podible/engine/values/engine";
import type { Registration } from "@podible/engine/values/family";

export function some<T>(xs: readonly T[]):Some<T> {
  if (!xs.length) throw Error("Expected nonempty evidence");
  return xs as Some<T>;
}
export type Setup = {
  catalog:Catalog; demands:Demand[]; importGrant?:ImportGrant; active:Version[]; policy:Policy; fields:readonly Field[]; reader:string; schema:string
  local?: Slice["local"]; defects?: Defect[]; files?: File[]; inspections?: Inspection[]; extents?: SequenceExtent[]; source?: Registration["source"]; feed?: Discovery;
};
export type { FeedOffer } from "@podible/application/release-offer";
export type Discovery = {
  offers:ReleaseOffer[]; listings:Listing[]; admissions:Admission[]; devices:Resource[];
  inboxIds?:number[];
};
// Parked work and transfer starts retain a claimant per grant. A pending publication can
// follow an equivalent new audience with exactly the same scope and pins.
export function requestChange(session: Pick<Session,"state"|"last">, demands: Demand[], returning=false) {
  const previous = session.state.demands.filter(d=>d.state==="wanted");
  const wanted = demands.filter(d=>d.state==="wanted");
  if (!returning && previous.length===wanted.length && sameGrant(previous,wanted) &&
      previous.every(d=>wanted.some(current=>current.id===d.id))) return;
  const {last,state}=session;
  const boundary = !last ? undefined : awaitingPublication(last) ? "publication" :
    awaitingStart(last) ? "start" : !awaitingEffect(last) ? "parked" : undefined;
  if (!boundary || (returning && boundary!=="parked") || !canRefreshDemand(state,demands,returning ? "returning" : boundary)) throw Error("Request changed before effect");
  return { demands };
}

function initial(id:string, setup:Setup):Slice {
  const {catalog,demands,policy,fields} = setup;
  const query = catalog.searches[0];
  if (!query) throw Error("Missing search terms");
  const items = some(catalog.items.map(i=>i.id));
  return {
    guards:[{scope:"catalog",id:catalog.work,revision:catalog.revision},{scope:"lease",id,revision:"0"}],
    catalog:{work:catalog.work,revision:catalog.revision,fields,items:catalog.items,...(catalog.itemSets && {itemSets:catalog.itemSets}),
      queries:[{id:query.id,items}]}, policy, demands, ...(setup.importGrant && {importGrant:setup.importGrant}),
    searches:[{endpoint:"indexers",query:query.id,items,status:"due"}],
    admissions:[],devices:[],acquisitions:[],attempts:[],batches:[],fileLists:[],readings:[],
    extents:setup.extents ?? [],transfers:[],...(setup.local?.length && {local:setup.local}),
    files:[...setup.files ?? [],...setup.local?.flatMap(l=>l.files) ?? []],
    inspections:[...setup.inspections ?? [],...setup.local?.flatMap(l=>l.inspections) ?? []],versions:setup.active,publications:[],defects:setup.defects ?? [],
    notices:[],ownership:[],intents:[],receipts:[],wakes:[],
  };
}

export type Session = {
  setup:Setup; discovery:Discovery; descriptors:Map<string,Uint8Array>;
  state:Slice; last:Decision|undefined; turn:number; input:Input;
};
// Apply one incoming observation to the last committed facts. The worker
// never interprets an earlier decision to discover the current state.
export function receive(id:string,row:EngineRow,prior?:Session):Session {
  const turn=prior ? prior.turn+1 : 0;
  if (row.turn!==turn || (prior && !prior.last)) throw Error("Out of order acquisition input");
  const setup:Setup = prior?.setup ?? JSON.parse(row.facts!);
  let state = prior?.state ?? initial(id,setup);
  let discovery:Discovery = prior?.discovery ?? {offers:[],listings:[],admissions:[],devices:[]};
  const descriptors = prior?.descriptors ?? new Map<string,Uint8Array>();
  const last = prior?.last;
  const event:Event = JSON.parse(row.event);
  const result = event.kind === "receipt" ? event.receipt.result : undefined;
  const facts = turn > 0 && row.facts ? JSON.parse(row.facts) : undefined;
  if (facts?.lostLocal!==undefined) {
    if (result?.kind!=="publication" || !Array.isArray(facts.lostLocal) || !facts.lostLocal.length ||
        !facts.lostLocal.every((revision:unknown)=>state.local?.some(l=>l.revision===revision) &&
          state.versions.some(v=>v.status==="private" && v.reusedFrom?.revision===revision)))
      throw Error("Invalid local publication observation");
    state={...state,local:state.local?.filter(l=>!facts.lostLocal.includes(l.revision))};
  }
  if (facts?.audience) {
    if (!state.importGrant || result?.kind!=="publication" ||
        !Array.isArray(facts.audience) || facts.audience.some((d:Demand)=>d.state!=="wanted" || d.item!==state.importGrant!.item))
      throw Error("Invalid publication audience");
    state={...state,demands:facts.audience};
  }
  if (facts?.demands) {
    if (last && awaitingPublication(last) ? result?.kind!=="publication" :
        last && awaitingStart(last) ? result?.kind!=="transfer" : event.kind !== "batch" && event.kind !== "due")
      throw Error("Invalid request observation");
    const change = requestChange({ state, last }, facts.demands, event.kind==="due" && event.returning);
    if (change) state = { ...state, ...change };
  }
  if (event.kind==="batch" || result?.kind==="discovery" || (result?.kind==="transfer" && facts?.offers)) {
    const incoming:Discovery | undefined = turn === 0 ? setup.feed : facts;
    if (!incoming) throw Error("Missing discovery observation");
    // A retry or feed might supply only the missing pieces. Retain the
    // original descriptors and references for every earlier contribution.
    const merge = <T>(old:readonly T[], added:T[], key:(value:T)=>string) =>
      [...new Map([...old,...added].map(v=>[key(v),v])).values()];
    discovery = {
      offers:merge(discovery.offers,incoming.offers,o=>o.key),
      listings:merge(discovery.listings,incoming.listings,l=>l.id),
      admissions:merge(discovery.admissions,incoming.admissions,a=>a.release),
      devices:merge(state.devices,incoming.devices,d=>d.device),
    };
    state = {...state, admissions:discovery.admissions, devices:discovery.devices};
  }
  if (result?.kind==="file-list" && row.metainfo) descriptors.set(result.input.key.release,row.metainfo);
  state = {...state,guards:[state.guards[0],{scope:"lease",id,revision:String(turn)}]};
  return {setup,discovery,descriptors,state,last:undefined,turn,input:{id:row.event_id,at:row.at,event}};
}
