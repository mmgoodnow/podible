import type { AppSettings } from "@podible/application/settings-schema";
import type { Decision, Event, Facts, Input, Receipt } from "@podible/engine/values/engine";
import type { Transition } from "@podible/operations/store";
import type { journal } from "@podible/lifecycle/engine-journal";
import { defaultPolicy } from "../../media/lifecycle-policy";
import { inspectMetainfo } from "../../media/metainfo";
import type { SyncTransactionCallback } from "../../db-transaction";
import { execute, feedObservation, requireValue } from "./effects";
import type { BatchKey, Catalog, Listing, ListingReading, Profile, Terms } from "@podible/engine/values/evidence";
import type { Demand, File, Inspection, Notice, Publication, Transfer, Version } from "@podible/engine/values/engine";
import { providers } from "./providers";
import type { Registration } from "@podible/engine/values/family";
import type { SequenceExtent } from "@podible/engine/values/engine";

import { restore, some, type FeedOffer, type Session, type Setup } from "./session";

export type AcquisitionTurn = {
  acquisitionId: string;
  active(): void;
  check(): void;
  transaction<T>(action: SyncTransactionCallback<T>): T;
};

export type Media = {
  format: string;
  catalog: Catalog;
  profile?: Profile;
  readProperties?(file: File): Promise<Terms>;
  demands: Demand[];
  active: Version[];
  files?: File[];
  inspections?: Inspection[];
  extents?: SequenceExtent[];
  register(transfer: Transfer, listing: Listing, nativeId: string): void;
  publish(version: Version, files: readonly File[], destination: string, versions: readonly Version[]): Promise<Publication>;
  activate(batch: {version:Version; publication:Publication; previous:string|null}[], files: readonly File[]): void;
  notify(notice: Notice): void;
};
type Incoming = {
  cached(key:BatchKey): ListingReading|undefined;
  pending(): readonly FeedOffer[];
  watch(): {arrival: Promise<void>; close(): void};
};

// The gateway coalesces identical HTTP requests. Detach this consumer alone
// when a committed delivery can answer the request before the title search.
async function observe(action: Parameters<typeof execute>[0], session: Session,
  boundary: Parameters<typeof execute>[2], incoming: Incoming): ReturnType<typeof execute> {
  if (action.kind !== "search") return execute(action, session, boundary);
  const listener = incoming.watch();
  let attached = true;
  try {
    let offers = incoming.pending();
    if (!offers.length) {
      const read = execute(action, session, { ...boundary, check() {
        // A late result must not touch the database after this lease ends.
        if (!attached) throw Error("Superseded indexer response");
        boundary.check();
      } });
      const completed = await Promise.race([read, listener.arrival]);
      boundary.check();
      offers = incoming.pending();
      if (!offers.length) {
        if (!completed) throw Error("Missing committed feed delivery");
        return completed;
      }
    }
    // Never count the superseded search as successful or empty. The saved
    // batch records the actual provider, delivery, transport and first receipt.
    const {setup, discovery} = session;
    const batch = await feedObservation(offers.slice(0,setup.policy.maxBatch),setup,discovery,boundary);
    const {endpoint,query,items} = action;
    const reading=incoming.cached(batch.event.input.key);
    return {result:{kind:"discovery",...(reading && {reading}),search:{endpoint,query,items,status:"waiting"},batches:[batch.event.input]},
      facts:batch.facts};
  } finally {
    attached = false;
    listener.close();
  }
}

export async function driveLifecycle(turn:AcquisitionTurn, settings:AppSettings,
  { store, media, current, blocked, readers, pending, watch, cached, retained, decide }:Incoming & {
    retained(setup:Setup): readonly FeedOffer[];
    decide(facts:Facts,input:Input,project:(decision:Decision,next:Facts)=>void): Decision;
    readers?: readonly Registration[];
    store:ReturnType<typeof journal>;
    media:Media;
    current():Pick<Media,"catalog"|"demands"|"active"|"files"|"inspections"|"extents">;
    blocked(key:string, infoHash:string|null):boolean;
  }):Promise<Transition | {to:"handoff"}> {
  const id=turn.acquisitionId;
  const saved=store.read();
  const minimumFree=settings.retention.minimumFreeBytes;
  let prior=saved.length ? restore(id,saved) : undefined;
  let initial:Setup;
  if (prior) initial=prior.setup;
  else {
    const {registrationFor}=await import("./readers");
    const registration=registrationFor(media.format,readers);
    const { readerVersion, schema, fields, source }=registration;
    const {catalog,demands,active,files,inspections,extents}=media;
    initial={catalog,demands,active,files,inspections,extents,source,fields,reader:readerVersion,schema,
      policy:defaultPolicy(catalog,registration,media.profile)};
  }
  const io=providers(settings,initial.source ?? media.format);
  if (!saved.length) {
    // An unsolicited listing already supplies the evidence an acquisition would
    // otherwise search for. Save it with the original grant, before reading it.
    const delivery=pending();
    const incoming=(delivery.length ? delivery : retained(initial)).slice(0,initial.policy.maxBatch);
    const batch=incoming.length ? await feedObservation(incoming,initial,undefined,{
      io,blocked,minimumFree,check:turn.check,
    }) : undefined;
    turn.transaction(()=>{
      turn.check();
      if (batch) {
        const reading=cached(batch.event.input.key);
        store.append(0,{...batch.event,...(reading && {reading})},{...initial,feed:batch.facts});
      }
      else store.append(0,{kind:"requested",demand:some(initial.demands)[0]},initial);
    });
  }
  let resuming=true;
  // At most one effect per commit. Restart with a reserved add must reconcile
  // even when the daemon accepted it just before the process disappeared.
  for (let budget=0; budget<128; budget++) {
    turn.active();
    const session=restore(id,store.read(prior?.turn),prior);
    prior=session;
    const {state,input,setup}=session;
    function check() {
      turn.check();
      const latest=current();
      const alreadyActivated=state.acquisitions.some(a=>a.phase==="satisfied");
      if (latest.catalog.revision!==setup.catalog.revision ||
          (!alreadyActivated && (JSON.stringify(latest.active)!==JSON.stringify(setup.active) ||
            JSON.stringify(latest.inspections ?? [])!==JSON.stringify(setup.inspections ?? []) ||
            JSON.stringify(latest.files ?? [])!==JSON.stringify(setup.files ?? []) ||
            JSON.stringify(latest.extents ?? [])!==JSON.stringify(setup.extents ?? []))) ||
          JSON.stringify(latest.demands)!==JSON.stringify(setup.demands))
        throw Error("Request changed before effect");
    }
    if (!session.last) {
      turn.transaction(()=>{
        check();
        decide(state,input,(decision,next)=>{
          if (decision.effects.length>1) throw Error("Expected one reserved effect per turn");
          const batch:Parameters<Media["activate"]>[0]=[];
          for (const change of decision.changes) {
            if (change.kind==="record-transfer" && !state.transfers.some(t=>t.id===change.transfer.id)) {
              const key=change.transfer.release;
              const listing=requireValue(session.discovery.listings.find(l=>l.id===key));
              const {infoHash}=inspectMetainfo(requireValue(session.descriptors.get(key)));
              media.register(change.transfer,listing,infoHash);
            }
            if (change.kind==="activate") {
              const version=requireValue(next.versions.find(v=>v.id===change.version));
              const publication=requireValue(next.publications.find(p=>p.version===version.id && p.result.kind==="ready" && change.proofs.includes(p.result.proof)));
              batch.push({version,publication,previous:change.previous});
            }
          }
          if (batch.length) media.activate(batch,next.files);
          if (!next.catalog || !next.policy) throw Error("Lost acquisition scope");
          prior={...session,last:decision,state:{...next,catalog:next.catalog,policy:next.policy}};
        });
      });
      resuming=false;
      continue;
    }
    const intent=session.last.effects[0];
    if (!intent) {
      const wake=state.wakes.reduce<(typeof state.wakes)[number] | undefined>(
        (first,w)=>!first || w.at<first.at ? w : first,undefined);
      if (wake) {
        // A fresh listing can cover an independent item even when the
        // original transfer is not complete. Its poll stays on the clock.
        if (wake.why==="retry" || wake.why==="transfer-poll") {
          const incoming=pending().slice(0,setup.policy.maxBatch);
          if (incoming.length) {
            const batch=await feedObservation(incoming,setup,session.discovery,{io,blocked,minimumFree,check});
            turn.transaction(()=>{
              check();
              const reading=cached(batch.event.input.key);
              store.append(session.turn+1,{...batch.event,...(reading && {reading})},batch.facts);
            });
            continue;
          }
        }
        const deadline=Date.parse(wake.at);
        if (deadline>Date.now()) return {to:"waiting",stage:"run",deadline,
          state:{turn:session.turn,wake:wake.why}};
        turn.transaction(()=>store.append(session.turn+1,{kind:"due",wake}));
        continue;
      }
      const completed=state.acquisitions.find(a=>a.phase==="satisfied");
      if (!completed)
        throw Error("Acquisition unresolved: "+session.last.reasons.map(r=>r.reason).join(","));
      return completed.remainingItems?.length ? {to:"handoff"} : {to:"done"};
    }
    const {action}=intent;
    const receipt=(result:Receipt["result"]):Event=>({kind:"receipt",receipt:{
      intent:intent.id,at:new Date().toISOString(),result,
    }});
    if (action.kind==="notify") {
      turn.transaction(()=>{
        check();
        media.notify(action.notice);
        store.append(session.turn+1,receipt({kind:"delivered",notice:action.notice}));
      });
    } else if (resuming && action.kind==="add") {
      turn.transaction(()=>store.append(session.turn+1,receipt({kind:"unknown",reason:"uncertain-effect"})));
    } else {
      check();
      const boundary={io,check,blocked,readers,minimumFree,publish:media.publish,readProperties:media.readProperties};
      const observation=await observe(action,session,boundary,{pending,watch,cached});
      turn.transaction(()=>store.append(session.turn+1,receipt(observation.result),observation.facts,observation.metainfo));
    }
    resuming=false;
  }
  throw Error("Lifecycle turn budget exhausted");
}
