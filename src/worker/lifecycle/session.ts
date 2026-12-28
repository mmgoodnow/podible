import { apply } from "@podible/engine/step";
import type { Admission, Decision, Defect, Demand, Event, Input, Policy, Resource, Slice, Version } from "@podible/engine/values/engine";
import type { Catalog, Field, Listing, Some } from "@podible/engine/values/evidence";
import { awaitingEffect } from "@podible/lifecycle/engine-decision";
import type { journal } from "@podible/lifecycle/engine-journal";
import type { ReleaseOffer } from "../../media/release-offer";
import type { File, Inspection, SequenceExtent } from "@podible/engine/values/engine";
import type { Registration } from "@podible/engine/values/family";

export function some<T>(xs: readonly T[]):Some<T> {
  if (!xs.length) throw Error("Expected nonempty evidence");
  return xs as Some<T>;
}
export type Setup = {
  catalog:Catalog; demands:Demand[]; active:Version[]; policy:Policy; fields:readonly Field[]; reader:string; schema:string
  defects?: Defect[]; files?: File[]; inspections?: Inspection[]; extents?: SequenceExtent[]; source?: Registration["source"]; feed?: Discovery;
};
export type { FeedOffer } from "../../media/lifecycle-listings";
export type Discovery = {
  offers:ReleaseOffer[]; listings:Listing[]; admissions:Admission[]; devices:Resource[];
  inboxIds?:number[];
};
// Only a parked writer can accept a new audience. Each item must retain a
// live, unchanged claimant. New claimants cannot change the chosen release.
export function requestChange(session: Pick<Session,"state"|"last">, demands: Demand[]) {
  const previous = session.state.demands;
  if (JSON.stringify(previous) === JSON.stringify(demands)) return;
  const byId = new Map(previous.map(d => [d.id, d]));
  const grant = (d: Demand) => JSON.stringify([d.item, d.purpose, d.pin]);
  const retained = new Set<string>();
  for (const demand of demands) {
    const before = byId.get(demand.id);
    if (before && JSON.stringify(before) !== JSON.stringify(demand)) throw Error("Request changed before effect");
    if (before && demand.state === "wanted") retained.add(grant(demand));
  }
  if (!session.last || awaitingEffect(session.last) || !session.state.wakes.length ||
      [...previous, ...demands].some(d => d.state !== "wanted" || !retained.has(grant(d))))
    throw Error("Request changed before effect");
  return { demands };
}

type Row = ReturnType<ReturnType<typeof journal>["read"]>[number];
function initial(id:string, setup:Setup):Slice {
  const {catalog,demands,policy,fields} = setup;
  const query = catalog.searches[0];
  if (!query) throw Error("Missing search terms");
  const items = some(catalog.items.map(i=>i.id));
  return {
    guards:[{scope:"catalog",id:catalog.work,revision:catalog.revision},{scope:"lease",id,revision:"0"}],
    catalog:{work:catalog.work,revision:catalog.revision,fields,items:catalog.items,...(catalog.itemSets && {itemSets:catalog.itemSets}),
      queries:[{id:query.id,items}]}, policy, demands,
    searches:[{endpoint:"indexers",query:query.id,items,status:"due"}],
    admissions:[],devices:[],acquisitions:[],attempts:[],batches:[],fileLists:[],readings:[],
    extents:setup.extents ?? [],transfers:[],files:setup.files ?? [],inspections:setup.inspections ?? [],versions:setup.active,publications:[],defects:setup.defects ?? [],
    notices:[],ownership:[],intents:[],receipts:[],wakes:[],
  };
}

// Reconstruct the bounded working set. No reader, provider or historical
// policy decision is re-executed when a worker takes over the operation.
export type Session = {
  setup:Setup; discovery:Discovery; descriptors:Map<string,Uint8Array>;
  state:Slice; last:Decision|undefined; turn:number; input:Input;
};
export function restore(id:string, rows:Row[], prior?:Session): Session {
  if (prior && !rows.length) return prior;
  const start = prior ? prior.turn+1 : 0;
  const setup:Setup = prior?.setup ?? JSON.parse(rows[0].facts!);
  let state = prior?.state ?? initial(id,setup);
  let discovery:Discovery = prior?.discovery ?? {offers:[],listings:[],admissions:[],devices:[]};
  const descriptors = prior?.descriptors ?? new Map<string,Uint8Array>();
  let last = prior?.last;
  for (const [index,row] of rows.entries()) {
    const turn=start+index;
    if (row.turn!==turn || (!row.decision && index!==rows.length-1)) throw Error("Incomplete engine journal");
    const event:Event = JSON.parse(row.event);
    const result = event.kind === "receipt" ? event.receipt.result : undefined;
    const facts = turn > 0 && row.facts ? JSON.parse(row.facts) : undefined;
    if (facts?.demands) {
      if (event.kind !== "batch" && event.kind !== "due") throw Error("Invalid request observation");
      const change = requestChange({ state, last }, facts.demands);
      if (change) state = { ...state, ...change };
    }
    if (event.kind==="batch" || result?.kind==="discovery" || (result?.kind==="transfer" && row.facts)) {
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
    last = row.decision ? JSON.parse(row.decision) : undefined;
    if (last) state=apply(state,last);
  }
  const {turn,at,event,event_id}=rows.at(-1)!;
  return {setup,discovery,descriptors,state,last,turn,input:{id:event_id,at,event:JSON.parse(event) as Event}};
}
