import { aliasModel } from "./assistance";
import { preservesCatalogScope, sameGrant, sameImport } from "@podible/engine/demand";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Execution, LifecycleTurn } from "./driver";
import { awaitingEffect, awaitingRegistration, type acquisitionStore } from "@podible/lifecycle/engine-decision";
import type { ReleaseOffer } from "../../media/release-offer";
import { defaultPolicy } from "../../media/lifecycle-policy";
import { inspectMetainfo } from "../../media/metainfo";
import { execute, feedObservation, requireValue, selectedObservation } from "./effects";
import type { BatchKey, Catalog, Listing, ListingReading, Profile, Terms } from "@podible/engine/values/evidence";
import type { Action, Attempt, Decision, Defect, Demand, Event, File, ImportGrant, Inspection, Notice, Publication, Transfer, Version } from "@podible/engine/values/engine";
import { providers, type SearchHold } from "./providers";
import type { Registration } from "@podible/engine/values/family";
import type { Restoration, SequenceExtent } from "@podible/engine/values/engine";

import { requestChange, receive, some, type FeedOffer, type Session, type Setup } from "../../runtime/lifecycle-session";

export type Media = {
  publicationSource?:string;
  reconcilePublicationChanges?(changes:readonly Extract<Decision["changes"][number],{kind:"activate"}>[],
    retired:readonly Version[]):Promise<void>;
  selected?: readonly ReleaseOffer[];
  importGrant?: ImportGrant;
  format: string;
  catalog: Catalog;
  profile?: Profile;
  searchOptions?: Parameters<typeof execute>[2]["searchOptions"];
  maximumBytes?():number|undefined;
  readProperties?(file: File): Promise<Terms>;
  demands: Demand[];
  defects?: Defect[];
  active: Version[];
  local?():Setup["local"];
  currentLocal?(version:Version):boolean;
  restored?: readonly Restoration[];
  withdrawn?: Demand[];
  released?: Demand[];
  files?: File[];
  inspections?: Inspection[];
  extents?: SequenceExtent[];
  lostSources?(transfer:Transfer):readonly {id:string;path:string;size:number}[];
  report?(decision:Decision, prior:readonly Attempt[], listings:readonly Listing[], at:string):void;
  register(transfer: Transfer, listing: Listing, nativeId: string): void;
  publish(version: Version, files: readonly File[], destination: string, versions: readonly Version[], recovering?: boolean): Promise<Publication>;
  restorePublication?(version:Version, publication:Publication, files:readonly File[]):Promise<void>;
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
  // A committed feed delivery takes precedence over optional assistance.
  // A recovered call may already have incurred a charge. Never submit twice.
  if (action.kind === "assist") {
    const listener = incoming.watch();
    const controller = new AbortController();
    try {
      if (boundary.restored || incoming.pending().length) controller.abort();
      else void listener.arrival.then(()=>controller.abort());
      return await execute(action,session,{...boundary,assistSignal:controller.signal});
    } finally {
      listener.close();
    }
  }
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

export async function acquisitionSession(id:string,turn:LifecycleTurn, settings:AppSettings,
  { store, media, current, returning, online, access, blocked: globallyBlocked, readers, pending, watch, cached, retained, forwardSaved, searchHold, currentFeed }:Incoming & {
    returning?:number;
    online?():Promise<boolean>;
    access:Parameters<typeof execute>[2]["access"];
    searchHold: SearchHold;
    currentFeed: NonNullable<Parameters<typeof execute>[2]["currentFeed"]>;
    forwardSaved(session:Session):void;
    retained(setup:Setup): readonly FeedOffer[];
    readers?: readonly Registration[];
    store:ReturnType<typeof acquisitionStore>;
    media:Media;
    current():Pick<Media,"catalog"|"profile"|"demands"|"active"|"files"|"inspections"|"extents"|"defects"|"restored"|"withdrawn"|"released"|"importGrant">;
    blocked(key:string, infoHash:string|null):boolean;
  }):Promise<Execution> {
  const defects=media.defects ?? [];
  const blocked=(key:string, identity:string|null) => globallyBlocked(key,identity) ||
    defects.some(d => d.source?.release === key || d.source?.identity === identity);
  let saved=store.current();
  function advance(frame?:Session) {
    if (frame && !frame.last) return frame;
    const pending=store.pending();
    return pending ? receive(id,pending,frame) : frame;
  }
  const minimumFree=settings.retention.minimumFreeBytes;
  const prior=advance(saved && {...saved,descriptors:store.descriptors()});
  const { withdrawn, importGrant } = media;
  if (prior && (prior.setup.importGrant || importGrant) && !sameImport(prior.setup.importGrant,importGrant))
    throw Error("Request changed before effect: selection changed");
  if (withdrawn && (!prior?.last || media.demands.length ||
      (!awaitingRegistration(prior.last) && !prior.state.acquisitions.some(a => a.phase==="withdrawn")) ||
      !prior.state.demands.length || prior.state.demands.some(d => !withdrawn.some(w =>
        w.id===d.id && w.generation===d.generation && w.actor===d.actor && w.source===d.source && w.item===d.item))))
    throw Error("Unverified registration withdrawal");
  // The unresolved instruction, not today's audience, identifies the
  // external write. Notification delivery is separately fenced by its recipient.
  const settling=prior?.last && awaitingRegistration(prior.last);
  const completed=prior?.state.acquisitions.some(a=>a.phase==="satisfied");
  const observed = [...media.demands,...(media.released ?? [])];
  const restart = returning!==undefined && prior?.turn===returning;
  // A crash can leave the ready receipt durable before its activation
  // decision. Keep the original grant and require a surviving claimant
  // for every item. The usual file, catalog and ownership checks still run.
  const receipt=prior && !prior.last && prior.input.event.kind==="receipt" ? prior.input.event.receipt : undefined;
  const refresh=prior && !importGrant && !withdrawn && !media.released?.length && !restart &&
    receipt?.result.kind==="publication" && receipt.result.value.result.kind==="ready" &&
    sameGrant(prior.state.demands,media.demands) && JSON.stringify(prior.state.demands)!==JSON.stringify(media.demands);
  if (refresh) prior.state={...prior.state,demands:media.demands};
  const audience=!importGrant && !withdrawn && !settling && !completed && prior && requestChange(prior,observed,restart);
  const {registrationFor}=await import("../../runtime/lifecycle-readers");
  const registration=registrationFor(media.format,readers);
  let initial:Setup;
  if (prior) initial=prior.setup;
  else {
    const { readerVersion, schema, fields, source }=registration;
    const {catalog,active,files,inspections,extents}=media;
    const local=media.local?.(), maximumBytes=media.maximumBytes?.();
    initial={catalog,demands:observed,importGrant,active,files,inspections,extents,defects,source,fields,reader:readerVersion,schema,
      ...(local?.length && {local}),
      policy:{...defaultPolicy(catalog,registration,media.profile,
        settings.agents.apiKey.trim() ? aliasModel : undefined),...(maximumBytes!==undefined && {maximumBytes})}};
  }
  const io=providers(settings,initial.source ?? media.format);
  if (!prior) {
    // An unsolicited listing already supplies the evidence an acquisition would
    // otherwise search for. Save it with the original grant, before reading it.
    const boundary={io,blocked,minimumFree,check:turn.check};
    const delivery=media.restored || media.selected ? [] : pending();
    const incoming=media.restored || media.selected ? [] :
      (delivery.length ? delivery : retained(initial)).slice(0,initial.policy.maxBatch);
    const batch=media.selected ? await selectedObservation(media.selected,initial,boundary) :
      incoming.length ? await feedObservation(incoming,initial,undefined,boundary) : undefined;
    turn.transaction(()=>{
      turn.check();
      if (batch) {
        const reading=cached(batch.event.input.key);
        store.append(0,{...batch.event,...(reading && {reading})},{...initial,feed:batch.facts});
      }
      else store.append(0,{kind:"requested",demand:some(initial.demands)[0],restored:media.restored},initial);
    });
  } else if (restart) {
    const wake=prior.state.wakes.find(w=>w.why==="transfer-poll");
    if (!wake || !audience) throw Error("Returning reservation changed");
    turn.transaction(()=>{
      turn.check();
      store.append(prior.turn+1,{kind:"due",wake,signal:"transfer",returning:true},audience);
    });
  } else if (prior?.last && !awaitingEffect(prior.last) && !withdrawn && !audience) {
    // New evidence has its own durable turn even if the last decision
    // would otherwise close the reservation immediately on restart.
    const defect=defects.find(d=>!prior.state.defects.some(old=>old.id===d.id) &&
      prior.state.versions.some(v=>v.item===d.item && v.id===d.version && v.status==="active"));
    if (defect) turn.transaction(()=>{
      turn.check();
      store.append(prior.turn+1,{kind:"defect",defect});
    });
  }
  let session=requireValue(advance(prior));
  // Stamp only new observations with today's compatible reader. Existing
  // readings and pending actions retain the exact keys that produced them.
  if (registration.schema===session.setup.schema && registration.readerVersion!==session.setup.reader)
    session={...session,setup:{...session.setup,reader:registration.readerVersion}};
  // A repair can join a live acquisition after its initial observation.
  // Accepted reports are already current facts.
  session.state={...session.state,defects};
  // The reading keys must keep their actual revision, even after an unrelated
  // addition to the catalog. Apply the same fence to a recovered add receipt.
  let compatibleRevision: string | undefined;
  function authorizedCatalog({catalog, profile}: Pick<Media, "catalog" | "profile">) {
    if (catalog.revision === initial.catalog.revision || catalog.revision === compatibleRevision)
      return initial.catalog.revision;
    const sameProfile = profile
      ? initial.policy.profiles.every(p => JSON.stringify(p.profile) === JSON.stringify(profile))
      : initial.policy.revision === "default:" + initial.schema;
    if (!sameProfile || !preservesCatalogScope(initial.catalog, catalog)) return catalog.revision;
    compatibleRevision = catalog.revision;
    return initial.catalog.revision;
  }
  function check(pending?:Action) {
    turn.check();
    const {state,setup}=session;
    const event=session.input.event;
    // Atomic receipts are facts about an existing action. Their projection
    // needs the lease, even if the new audience cannot authorize another write.
    if (pending?.kind==="reconcile" || (!session.last && event.kind==="receipt" &&
        (event.registration || event.withdrawn || event.receipt.result.kind==="unknown"))) return;
    if (pending?.kind==="notify" || (!session.last && event.kind==="receipt" &&
        (event.receipt.result.kind==="delivered" || event.receipt.result.kind==="notice-cancelled"))) return;
    const latest=current();
    const expected=(audience && session.turn===prior?.turn ? audience : state).demands.filter(d=>d.state==="wanted");
    const authorized=state.importGrant || latest.importGrant
      ? sameImport(state.importGrant,latest.importGrant) : sameGrant(expected,latest.demands);
    if (!withdrawn && !authorized) {
      const changed=latest.demands.some(d=>expected.some(old=>old.id===d.id &&
        JSON.stringify(old.pin)!==JSON.stringify(d.pin)));
      throw Error(changed ? "Request changed before effect: selection changed" : "Request changed before effect");
    }
    if (authorizedCatalog(latest)!==setup.catalog.revision ||
        JSON.stringify(latest.withdrawn)!==JSON.stringify(withdrawn) ||
        (event.kind==="requested" && JSON.stringify(latest.restored)!==JSON.stringify(event.restored)) ||
        JSON.stringify(latest.defects ?? [])!==JSON.stringify(defects))
      throw Error("Request changed before effect");
    // Reading a listing or inspecting an existing registration does not
    // depend on playback. A write based on the incumbent still does.
    if ((pending?.kind==="add" || pending?.kind==="recheck-transfer" || pending?.kind==="resume-transfer" || pending?.kind==="publish" ||
        pending?.kind==="check-publication" || (!pending && event.kind==="receipt" && event.receipt.result.kind==="publication")) &&
        (JSON.stringify(latest.active)!==JSON.stringify(setup.active) ||
          JSON.stringify(latest.inspections ?? [])!==JSON.stringify(setup.inspections ?? []) ||
          JSON.stringify(latest.files ?? [])!==JSON.stringify(setup.files ?? []) ||
          JSON.stringify(latest.extents ?? [])!==JSON.stringify(setup.extents ?? [])))
      throw Error("Request changed before effect");
  }
  // A crash can leave an undecided, verified publication receipt. Restore
  // the exact staged output before reducing it. Never send the publish again.
  if (prior && !prior.last && media.restorePublication && prior.input.event.kind==="receipt") {
    const {receipt}=prior.input.event;
    if (receipt.result.kind==="publication" && receipt.result.value.result.kind==="ready") {
      check();
      const action=prior.state.intents.find(i=>i.id===receipt.intent)?.action;
      const value=receipt.result.value;
      if ((action?.kind!=="publish" && action?.kind!=="check-publication") ||
          action.version!==value.version || action.destination!==value.destination ||
          JSON.stringify(action.bindings)!==JSON.stringify(value.bindings)) throw Error("Unexpected publication receipt");
      for (const publication of [...prior.state.publications.filter(p=>p.version!==value.version),value]) {
        const version=prior.state.versions.find(v=>v.id===publication.version && v.status==="private");
        if (version && publication.result.kind==="ready" && (!version.reusedFrom || media.currentLocal?.(version)))
          await media.restorePublication(version,publication,prior.state.files);
      }
    }
  }
  // Record the changed audience with the observation that wakes the
  // acquisition. Replaying that turn needs neither a live query nor a search.
  function append(event: Event, facts?: object, metainfo?: Uint8Array) {
    if (audience && session.turn===prior?.turn) {
      if (event.kind!=="batch" && event.kind!=="due" && !(event.kind==="receipt" &&
          (event.receipt.result.kind==="publication" || event.receipt.result.kind==="transfer")))
        throw Error("Request changed before effect");
      check();
      facts={...facts,...audience};
    }
    store.append(session.turn+1,event,facts,metainfo);
  }
  return {
    check,
    ...(media.publicationSource && {publicationSource:media.publicationSource}),
    ...(media.reconcilePublicationChanges && {
      async reconcilePublicationChanges() {
        turn.check();
        // The caller sees a working frame. Only this lease's persisted
        // decision and its resulting versions can authorize link removal.
        if (store.pending()) return;
        const committed=store.current();
        if (!committed || committed.turn!==session.turn) throw Error("Stale publication cleanup");
        const {last,state}=committed;
        const replaced=last.changes.filter(c=>c.kind==="activate").filter(c=>c.previous!==null);
        const retired=last.changes.flatMap(c=>c.kind==="retire"
          ? state.versions.filter(v=>v.id===c.version && v.status==="retired" && v.reusedFrom) : []);
        if (replaced.length || retired.length) await media.reconcilePublicationChanges!(replaced,retired);
      },
    }),
    read() {
      session=requireValue(advance(session));
      // An independent grant survives withdrawal. Only current viewers may
      // receive a notice, even for a receipt saved before a restart.
      const event=session.input.event;
      if (!session.last && session.state.importGrant && event.kind==="receipt" && event.receipt.result.kind==="publication")
        session={...session,state:{...session.state,demands:current().demands}};
      // A saved verified receipt proves the destination, not that the
      // source is still available to authorize this particular handoff.
      if (!session.last && event.kind==="receipt" && event.receipt.result.kind==="publication") {
        const {versions,local}=session.state;
        if (local?.length) {
          const stale=new Set(versions.flatMap(v=>v.status==="private" && v.reusedFrom &&
            !media.currentLocal?.(v) ? [v.reusedFrom.revision] : []));
          if (stale.size) session={...session,state:{...session.state,local:local.filter(l=>!stale.has(l.revision))}};
        }
      }
      return session;
    },
    project(decision,next,commit) {
      const {state}=session;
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
      media.report?.(decision,state.attempts,session.discovery.listings,session.input.at);
      if (batch.length) media.activate(batch,next.files);
      if (!next.catalog || !next.policy) throw Error("Lost acquisition scope");
      store.checkpoint(commit,session.setup,session.discovery,saved);
      const committed={...session,last:decision,state:{...next,catalog:next.catalog,policy:next.policy}};
      saved=session=committed;
      if (batch.length) forwardSaved(session);
    },
    append(event,observation) {
      if (event.kind==="receipt" && event.receipt.result.kind==="delivered") {
        // The notice store checks the recipient, request generation and active publication together.
        turn.check();
        const {notice}=event.receipt.result;
        const latest=session.state.importGrant && current();
        if (latest && !sameImport(session.state.importGrant,latest.importGrant)) throw Error("Changed notification authority");
        if (latest && !latest.demands.some(d=>d.item===notice.item && d.actor===notice.actor && d.generation===notice.generation))
          event={...event,receipt:{...event.receipt,result:{kind:"notice-cancelled",notice}}};
        else media.notify(notice);
      }
      if (event.kind==="receipt" && session.last && awaitingRegistration(session.last)) {
        const latest=current();
        if (latest.withdrawn) event={...event,withdrawn:latest.withdrawn};
        else if (event.receipt.result.kind==="transfer") {
          const maximumBytes=media.maximumBytes?.();
          event={...event,registration:{demands:[...latest.demands,...(latest.released ?? [])],catalog:authorizedCatalog(latest),
            ...(latest.importGrant && {importGrant:latest.importGrant}),
            ...(maximumBytes!=null && {maximumBytes})}};
        }
      }
      append(event,observation?.facts,observation?.metainfo);
    },
    async observe(action) {
      if (withdrawn && action.kind!=="reconcile") throw Error("Only registration reconciliation is allowed");
      if (action.kind==="notify") return {result:{kind:"delivered",notice:action.notice}};
      const boundary={io,online,access,agents:settings.agents,searchOptions:media.searchOptions,check:()=>check(action),blocked,readers,minimumFree,searchHold,currentFeed,selected:media.selected,withdrawn:!!withdrawn,restored:prior?.turn===session.turn,
        lostSources:media.lostSources,publish:media.publish,currentLocal:media.currentLocal,maximumBytes:media.maximumBytes,readProperties:media.readProperties};
      return observe(action,session,boundary,{pending,watch,cached});
    },
    async interrupt(wake) {
      // A fresh listing can cover an independent item without moving a poll.
      if (wake.why!=="retry" && wake.why!=="capacity" && wake.why!=="transfer-poll") return false;
      const {setup}=session;
      const incoming=pending().slice(0,setup.policy.maxBatch);
      if (!incoming.length) return false;
      const batch=await feedObservation(incoming,setup,session.discovery,{io,blocked,minimumFree,check});
      turn.transaction(()=>{
        check();
        const reading=cached(batch.event.input.key);
        append({...batch.event,...(reading && {reading})},batch.facts);
      });
      return true;
    },
    finish() {
      if (withdrawn && session.state.acquisitions.some(a=>a.phase==="withdrawn")) return {to:"cancelled"};
      const completed=session.state.acquisitions.find(a=>a.phase==="satisfied");
      if (!completed && session.state.acquisitions.some(a=>a.phase==="exhausted")) return {to:"done"};
      if (!completed)
        throw Error("Acquisition unresolved: "+session.last?.reasons.map(r=>r.reason).join(","));
      return completed.remainingItems?.length ? {to:"handoff"} : {to:"done"};
    },
  };
}
