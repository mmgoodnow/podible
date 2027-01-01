import type { AppSettings } from "@podible/application/settings-schema";
import { confirmAliases } from "./assistance";
import { destinationBusy } from "@podible/engine/activation";
import { needsConnectivity } from "@podible/engine/observation";
import { controlTransfer } from "../../media/transfer-controls";
import { withRegistrationLock } from "../../media/torrent-use";
import { createHash } from "node:crypto";
import { lstat, mkdir, realpath, statfs } from "node:fs/promises";
import path from "node:path";
import { OperationDeferred } from "@podible/operations/store";
import type { Action, Admission, BatchIndex, Event, File, Publication, Receipt, Transfer, Version } from "@podible/engine/values/engine";
import type { Discovery as Origin, FileEntry, Listing, Terms } from "@podible/engine/values/evidence";
import { providerRead, type SearchHold } from "./providers";
import { lstatSync, realpathSync, readlinkSync, unlinkSync } from "node:fs";
import { prefillFromPeer, restorePeer, type PeerBoundary } from "./transfer-peer";
import { readManagedObject, resolveManagedSource } from "../../media/managed-object";
import { assertLinkedLayout, linkBoundFiles, verifiedSources, verifySeed } from "./isolated-seed";
import type { Registration } from "@podible/engine/values/family";
import { some, type Discovery, type FeedOffer, type Session, type Setup } from "../../runtime/lifecycle-session";
import type { SearchOptions } from "../../media/indexer-gateway";
import type { ReleaseOffer } from "../../media/release-offer";
import { fetchRetainedMetainfo, readRelease, retainedRelease } from "../../media/release-retrieval";
import { feedOrigin, listing as describeListing } from "../../media/lifecycle-listings";
import { AdvertisedHashMismatch, inspectMetainfo } from "../../media/metainfo";
import { TorrentNotFoundError, type TorrentClient, type TorrentRef, type TorrentSnapshot } from "../../media/torrent-client";
import { downloadDirectory } from "../../media/storage-paths";

// Transmission may write either name. Only private, regular files can
// be resumed. A read-only seed is verified separately against its sources.
function assertWritableDownload(directory:string, files:readonly {path:string}[]) {
  if (realpathSync(directory)!==directory) throw Error("Unsafe writable download directory");
  const checked = new Set<string>();
  for (const file of files) {
    let parent=directory;
    const parts=file.path.split("/");
    const name=parts.pop()!;
    for (const part of parts) {
      parent=path.join(parent,part);
      if (checked.has(parent)) continue;
      const entry=lstatSync(parent,{throwIfNoEntry:false});
      if (entry && !entry.isDirectory()) throw Error("Unsafe writable download directory");
      checked.add(parent);
    }
    for (const leaf of [name,name+".part"]) {
      const entry=lstatSync(path.join(parent,leaf),{throwIfNoEntry:false});
      if (entry && (!entry.isFile() || entry.nlink!==1)) throw Error("Unsafe writable download file");
    }
  }
}

type Conflict = { rejected: { release:string; revision:string; expected:string|null; observed:string } };
type Observation = { result:Receipt["result"]; facts?:Discovery|Conflict; metainfo?:Uint8Array };
type Boundary = PeerBoundary & {
  agents?: AppSettings["agents"];
  assistSignal?: AbortSignal;
  searchOptions?: Pick<SearchOptions, "ids" | "coordinates" | "requireCoordinates">;
  online?():Promise<boolean>;
  selected?: readonly ReleaseOffer[];
  withdrawn?: boolean;
  readers?: readonly Registration[];
  maximumBytes?():number|undefined;
  searchHold?: SearchHold;
  restored?: boolean;
  currentFeed?(media:string,id:number,prior:ReleaseOffer,endpoint?:string):ReleaseOffer;
  minimumFree:number;
  lostSources?(transfer:Transfer):readonly {id:string;path:string;size:number}[];
  readProperties?(file:File):Promise<Terms>;
  currentLocal?(version:Version):boolean;
  publish(version:Version, files:readonly File[], destination:string, versions:readonly Version[],recovering?:boolean):Promise<Publication>;
};
const digest = (v:unknown) => createHash("sha256").update(JSON.stringify(v)).digest("hex");
export function requireValue<T>(v:T|undefined):T {
  if (v===undefined) throw Error("Missing reserved lifecycle input");
  return v;
}

// Both a new download and an optimistic registration must come back with
// the exact client and native identity bound by the committed action.
export async function submitTransfer(client: Pick<TorrentClient,"ensureAdded">, ref: TorrentRef,
  input: Parameters<TorrentClient["ensureAdded"]>[0]) {
  const added=await client.ensureAdded(input);
  if (added.nativeId!==ref.nativeId || added.clientId!==ref.clientId) throw Error("Unexpected client receipt");
}

type DiscoveryBoundary = Pick<Boundary,"io"|"blocked"|"minimumFree"|"check">;

async function measure({ io, check, minimumFree }: DiscoveryBoundary) {
  const disk = await statfs(path.dirname(io.root)).catch(()=>statfs(path.dirname(path.dirname(io.root))));
  check();
  return { device:io.root, online:true, availableBytes:disk.bavail*disk.bsize, reservedBytes:minimumFree };
}

// Search and push are different sources of evidence for the same listing.
// Neither the transport URL nor the arrival time changes the release revision.
async function observeListings(rows: readonly { offer:ReleaseOffer; origin:Origin }[], setup: Setup,
  prior: Discovery | undefined, boundary: DiscoveryBoundary, batchId?: string) {
  const { catalog, reader, schema } = setup;
  const { io } = boundary;
  const offers = new Map<string,ReleaseOffer>();
  const context = new Map(prior?.offers.map(o=>[o.key,o]));
  const fresh = new Map<string,Listing>();
  const earlier = new Map(prior?.listings.map(l=>[l.id,l]));
  for (const {offer:o,origin} of rows) {
    const old = fresh.get(o.key) ?? earlier.get(o.key);
    const history = old?.foundBy ?? [];
    const foundBy = history.some(v=>JSON.stringify(v)===JSON.stringify(origin)) ? history : [...history,origin];
    const next=describeListing(o,some(foundBy));
    if (old && old.revision!==next.revision) throw Error("Changed release under an existing key");
    fresh.set(o.key,next);
    // A replayed RSS row can omit the hash verified during reconciliation.
    const known = (offers.get(o.key) ?? context.get(o.key))?.infoHash;
    offers.set(o.key,!o.infoHash && known ? {...o,infoHash:known} : o);
  }
  // Include the most recent neighbors for a new feed observation, with
  // no time window to fill. Never discard an incoming row to fit a neighbor.
  const room = setup.policy.maxBatch-fresh.size;
  const neighbors = batchId===undefined && room>0 ?
    (prior?.listings.filter(l=>!fresh.has(l.id)).slice(-room) ?? []) : [];
  const listings = [...neighbors, ...fresh.values()];
  const revision = digest(listings);
  const key = {work:catalog.work,catalog:catalog.revision,format:catalog.items[0].format,reader,schema,
    kind:"listings" as const,batch:batchId ?? "feed:"+revision,revision};
  for (const [id,o] of offers) context.set(id,o);
  const input:BatchIndex = {key,listings:some(listings.map(({id,revision,bytes})=>({
    id,source:{source:requireValue(context.get(id)).provider,externalId:id,revision},
    ...(bytes!==undefined?{bytes}:{})})))};
  const devices=[await measure(boundary)];
  const device=io.root;
  const admissions:Admission[] = listings.map(({id,revision})=>({
    release:id,revision,...(context.get(id)?.infoHash && {identity:context.get(id)!.infoHash!}),approval:boundary.blocked(id,requireValue(context.get(id)).infoHash)?"denied":"granted",
    placement:{client:io.client.id,root:io.root,device,target:"release-"+digest(id)},
  }));
  const facts:Discovery={offers:[...offers.values()],listings,admissions,devices};
  return {input,facts};
}

// Retain only the facts required to read and reconcile a fixed choice.
// Transport URLs and provider attributes stay in the private selection store.
export async function selectedObservation(offers: readonly ReleaseOffer[], setup: Setup, boundary: DiscoveryBoundary) {
  if (!offers.length || offers.length > setup.policy.maxBatch) throw Error("Invalid selection size");
  const rows = offers.map(offer => ({offer, origin:{via:"manual" as const, source:offer.provider}}));
  const {input,facts} = await observeListings(rows, setup, undefined, boundary, "manual:" + digest(offers.map(o => o.key)));
  facts.offers = facts.offers.map(o => ({...o, url:"", attributes:{}}));
  return {event:{kind:"batch" as const,input},facts};
}

export async function feedObservation(offers: readonly FeedOffer[], setup: Setup, prior: Discovery | undefined,
  boundary: DiscoveryBoundary):Promise<{event:Extract<Event,{kind:"batch"}>;facts:Discovery}> {
  if (!offers.length || offers.length>setup.policy.maxBatch) throw Error("Invalid feed batch size");
  const rows=offers.map(offer=>({offer,origin:feedOrigin(offer)}));
  const {input,facts}=await observeListings(rows,setup,prior,boundary);
  return {event:{kind:"batch",input},facts:{...facts,inboxIds:offers.map(o=>o.inboxId)}};
}

export async function execute(action:Action, session:Session, boundary:Boundary):Promise<Observation> {
  const { io, check } = boundary;
  const { setup, discovery, descriptors, state } = session;
  const { catalog, reader, schema } = setup;
  const basis = { work:catalog.work, catalog:catalog.revision, format:catalog.items[0].format, reader, schema };
  const listing = (id:string) => requireValue(discovery.listings.find(x=>x.id===id));
  const offer = (id:string) => requireValue(discovery.offers.find(x=>x.key===id));
  const descriptor = (id:string) => inspectMetainfo(requireValue(descriptors.get(id)),offer(id).infoHash);
  const entries = (id:string):FileEntry[] => descriptor(id).files.map(({path, size},index)=>
    ({index, path, bytes:size, tracks:[], properties:[]}));
  // Every member must be absent under the original canonical directory.
  // Never grant downloads through a view, or into a partially shared pack.
  const loss = (transfer:Transfer) => {
    const root=io.contentRoot;
    if (!root || transfer.bindings.length || !boundary.lostSources) return;
    const missing=boundary.lostSources(transfer);
    if (!missing.length || missing.length>256) return;
    const directory=downloadDirectory({downloadRoot:io.root,rootId:io.rootId},
      {rootId:io.rootId,relativePath:transfer.placement.target});
    if (transfer.placement.root!==io.root || realpathSync(directory)!==directory) return;
    const proofs=missing.map(file=>{
      const object=path.resolve(root,file.path);
      if (!object.startsWith(root+path.sep)) throw Error("Unknown lost content root");
      const receipt=readManagedObject(root,object,{sizeBytes:file.size});
      return {object,receipt};
    });
    const links:string[]=[];
    const members=entries(transfer.release);
    for (const {path:name,bytes} of members) {
      const source=path.resolve(directory,name);
      if (!source.startsWith(directory+path.sep) || realpathSync(path.dirname(source))!==path.dirname(source)) return;
      const proof=proofs.find(p=>p.receipt?.source===source && p.receipt.presence==="missing" &&
        p.receipt.kind==="projection" && p.receipt.sizeBytes===bytes);
      if (!proof) return;
      if (lstatSync(source+".part",{throwIfNoEntry:false})) return;
      const found=lstatSync(source,{throwIfNoEntry:false});
      if (found) {
        if (!found.isSymbolicLink() || path.resolve(path.dirname(source),readlinkSync(source))!==proof.object) return;
        links.push(source);
      }
    }
    return {links,revision:digest([transfer.id,proofs,members])};
  };
  switch(action.kind) {
    case "measure": {
      if (action.device!==io.root) throw Error("Changed storage device");
      return {result:{kind:"measured",resource:await measure(boundary)}};
    }
    case "search": {
      const query = requireValue(catalog.searches.find(q=>q.id===action.query));
      const search = {endpoint:action.endpoint,query:query.id,items:action.items};
      let batch;
      const alternateQuery = catalog.searches[1]?.text;
      try { batch = await providerRead(check, () => io.search(query.text,undefined,
        {...boundary.searchOptions,alternateQuery}), boundary.searchHold?.(session.turn)); }
      catch (error) {
        if (!(error instanceof OperationDeferred) || !state.attempts.some(a=>a.phase==="receiving" && a.reason==="no-progress"))
          throw error;
        // An indexer cooldown cannot suspend polling of a live transfer.
        return {result:{kind:"discovery",search:{...search,status:"unavailable",
          retryAt:new Date((state.transfers.find(t=>t.progress)?.progress?.now ?? Date.now())+error.delayMs).toISOString()},batches:[]},facts:{offers:[],listings:[],admissions:[],devices:[]}};
      }
      const {offers,deferred}=batch;
      if (!offers.length) return {result:{kind:"discovery",search:{...search,status:"empty"},batches:[]},
        facts:{offers:[],listings:[],admissions:[],devices:[]}};
      const rows=offers.map(offer=>{
        const found = batch.matchedQueries?.get(offer.key);
        const origin = found ? requireValue(catalog.searches.find(q=>q.text===found)) : query;
        return {offer,origin:{via:"search" as const,endpoint:offer.provider,query:origin.id,text:origin.text}};
      });
      const {input,facts}=await observeListings(rows,setup,discovery,boundary,session.input.id);
      // Use viable results immediately. Only an unresolved search needs the
      // earliest retry deadline, and only the deadline needs to persist.
      const retryAt=deferred?.map(row=>row.retryAt).sort()[0];
      return {result:{kind:"discovery",search:{...search,status:"answered",...(retryAt && {retryAt})},batches:[input]},facts};
    }
    case "assist": {
      const accepted=await confirmAliases(action,catalog,entries,boundary.agents,boundary.assistSignal,listing);
      return {result:{kind:"hints",input:action.key,model:action.model,accepted,
        reply:digest([action.model,action.request,accepted])}};
    }
    case "read-listings":
    case "read-files": {
      const {registrationFor}=await import("../../runtime/lifecycle-readers");
      const reg=registrationFor(action.key.format,boundary.readers);
      if (reg.schema!==action.key.schema || reg.readerVersion!==action.key.reader) throw Error("Reader has changed");
      if (action.kind==="read-listings") {
        const batch=requireValue(state.batches.find(b=>b.key.batch===action.key.batch &&
          b.key.revision===action.key.revision));
        const listings=batch.listings.map(row=>listing(row.id));
        if (digest(listings)!==action.key.revision) throw Error("Discovery batch changed before reading");
        return {result:{kind:"listings-read",value:reg.reader.readListings({
          key:action.key,catalog,listings:some(listings)},action.hints)}};
      }
      const source=listing(action.key.release);
      const context=[...state.batches].reverse().find(batch=>batch.listings.some(l=>l.id===source.id));
      const neighbors=context?.listings.filter(l=>l.id!==source.id).map(l=>listing(l.id)) ?? [];
      const files = entries(source.id);
      if (action.key.stage === "observed" && boundary.readProperties) {
        const inspection = requireValue(state.inspections.find(i => i.input.release === source.id &&
          i.input.revision === action.key.revision));
        const { readProperties } = boundary;
        // Independent file reads share the effect's lease. Drain a group
        // on failure before returning control or releasing the writer.
        const width = 4;
        for (let i = 0; i < files.length; i += width) {
          const group = await Promise.allSettled(files.slice(i, i + width).map(async entry => {
            check();
            const binding = requireValue(inspection.bindings.find(b => b.index === entry.index));
            const file = requireValue(state.files.find(f => f.id === binding.file && f.revision === binding.revision));
            entry.properties = await readProperties(file);
            check();
          }));
          for (const result of group) if (result.status === "rejected") throw result.reason;
        }
      }
      return {result:{kind:"files-read",value:reg.reader.readFiles({key:action.key,catalog,listing:source,
        title:source.title,neighbors,files:some(files)},action.hints)}};
    }
    case "get-file-list": {
      const saved=offer(action.release);
      const selected=boundary.selected && requireValue(boundary.selected.find(o => o.key===saved.key));
      const o=selected ? {...retainedRelease(saved,selected), attributes:selected.attributes} : saved;
      const source=listing(o.key);
      if (source.revision!==action.revision) throw Error("Stale listing");
      const feed=source.foundBy.find(v=>v.via==="feed" && v.entry===String(o.inboxId));
      if (!feed && source.foundBy.some(v=>v.via==="feed") && o.inboxId!==undefined)
        throw Error("Mismatched retained feed entry");
      const current=o.inboxId !== undefined && boundary.currentFeed ?
        boundary.currentFeed(setup.source ?? catalog.items[0].format,o.inboxId,o,
          feed?.via==="feed" ? feed.endpoint : undefined) : o;
      const origin=source.foundBy.find(v=>v.via==="search" && v.endpoint===o.provider);
      const refresh=boundary.restored && o.inboxId===undefined && origin?.via==="search" ?
        async () => (await io.search(origin.text,o.provider,
          origin.query===catalog.searches[0]?.id ? boundary.searchOptions : undefined)).offers : undefined;
      try {
        const bytes=await providerRead(check, () => fetchRetainedMetainfo(check,current,offer=>io.metainfo(offer),refresh));
        const {metainfo,metadata:meta}=readRelease(bytes,o.infoHash);
        check();
        if (boundary.blocked(o.key,meta.infoHash)) return {result:{kind:"invalid",reason:"conflict"}};
        const key={...basis,kind:"files" as const,stage:"declared" as const,release:o.key,revision:meta.infoHash};
        return {metainfo,result:{kind:"file-list",input:{key,members:some(meta.files.map((f,index)=>({index,bytes:f.size})))}}};
      } catch (error) {
        if (!(error instanceof AdvertisedHashMismatch)) throw error;
        return {result:{kind:"invalid",reason:"conflict"},facts:{rejected:{
          release:o.key,revision:action.revision,expected:o.infoHash,observed:error.actual,
        }}};
      }
    }
    case "restore-transfer": {
      const value=await restorePeer(session,boundary,action);
      return {result:value?{kind:"transfer",value}:{kind:"invalid",reason:"reuse-mismatch"}};
    }
    case "add":
    case "reconcile":
    case "seal-transfer":
    case "resume-transfer":
    case "observe-transfer": {
      const original = action.kind==="reconcile" ? state.registrations?.find(i=>i.id===action.original)?.action : action;
      const selected = action.kind==="seal-transfer" || action.kind==="observe-transfer" || action.kind==="resume-transfer" ? state.transfers.find(t=>t.id===action.transfer) : original;
      if (!selected || !("placement" in selected) || !("release" in selected)) throw Error("Unbound add");
      const {placement,release}=selected;
      if (placement.client!==io.client.id || placement.root!==io.root) throw Error("Client or destination changed");
      const meta=descriptor(release);
      const location={rootId:io.rootId,relativePath:placement.target};
      const directory=downloadDirectory({downloadRoot:io.root,rootId:io.rootId},location);
      const ref={clientId:io.client.id,nativeId:meta.infoHash};
      const admission=requireValue(state.admissions.find(a=>a.release===release));
      let denied=admission.approval==="denied";
      const blocked=()=>denied ||= boundary.blocked(release,meta.infoHash) ||
        (action.kind==="resume-transfer" && meta.size>(boundary.maximumBytes?.() ?? Infinity));
      const existing = "protection" in selected ? selected.bindings :
        "access" in selected && typeof selected.access==="object" && selected.access.kind === "read-only" ? selected.access.existing : [];
      const seedOnly = existing.length>0;
      const verifyLinks=async()=>{
        const sources=requireValue(await verifiedSources(requireValue(io.contentRoot),meta.files,requireValue(descriptors.get(release)),
          meta.infoHash,existing,state.files,check,false) ?? undefined);
        await assertLinkedLayout(directory,meta.files,sources);
      };
      const conflict = {result:{kind:"invalid",reason:"conflict"}} as const;
      if (original?.kind==="add" && original.expected.revision!==meta.infoHash) throw Error("Unverified transfer");
      if (action.kind==="resume-transfer" && (!("authority" in selected) || selected.authority!=="managed" ||
          selected.state!=="stopped" || selected.protection==="unverified" || selected.id!=="torrent:"+ref.clientId+":"+ref.nativeId))
        throw Error("Unverified transfer start");
      // A prior managed publication can prove ownership of an existing
      // registration. Matching a client hash or a directory alone cannot.
      const lostRegistration=(row:TorrentSnapshot)=>{
        if (existing.length || !row.registrationDigest || row.sizeBytes!==meta.size ||
            row.ref.clientId!==ref.clientId || row.ref.nativeId!==ref.nativeId ||
            row.location.rootId!==location.rootId || row.location.relativePath!==location.relativePath) return;
        const prior:Transfer={id:"torrent:"+ref.clientId+":"+ref.nativeId,release,placement,
          identity:meta.infoHash,registration:row.registrationDigest,authority:"managed",bindings:[],
          protection:row.seedOnly?"read-only":"isolated-writes",state:"error",
          members:meta.files.map((_,index)=>({index,complete:false})),obligation:"unknown",seededSeconds:0};
        const proof=loss(prior);
        if (proof) return {...prior,missingLayout:proof.revision};
      };
      let prefilled=false;
      if (action.kind==="add") {
        if (blocked()) return conflict;
        if (meta.size>(boundary.maximumBytes?.() ?? Infinity)) return {result:{kind:"invalid",reason:"oversize"}};
        try {
          const prior=await io.client.inspect(ref,meta.files);
          check();
          const known=lostRegistration(prior);
          if (known) return {result:{kind:"transfer",value:known}};
          throw Error("Unexpected existing registration");
        } catch(e) { if (!(e instanceof TorrentNotFoundError)) throw e; }
        check();
        if (blocked()) return conflict;
        if (meta.size>(boundary.maximumBytes?.() ?? Infinity)) return {result:{kind:"invalid",reason:"oversize"}};
        const metainfo=requireValue(descriptors.get(release));
        let sources;
        if (action.access.kind==="read-only") {
          if (!action.access.existing.every(b=>state.files.some(f=>f.id===b.file && f.revision===b.revision))) return conflict;
          if (!io.client.capabilities?.readOnlySeeding || !io.client.resumeSeedOnly || !io.client.recheck || !io.contentRoot)
            return {result:{kind:"invalid",reason:"reuse-mismatch"}};
          sources=await verifiedSources(io.contentRoot,meta.files,metainfo,meta.infoHash,action.access.existing,state.files,check);
          if (blocked()) return conflict;
          if (meta.size>(boundary.maximumBytes?.() ?? Infinity)) return {result:{kind:"invalid",reason:"oversize"}};
          // This is the only conclusive mismatch before any external mutation.
          // A writable add, if warranted, requires a separate engine intent.
          if (!sources) return {result:{kind:"invalid",reason:"reuse-mismatch"}};
        }
        await mkdir(io.root,{recursive:true});
        if (await realpath(io.root)!==io.root) throw Error("Download root changed");
        await mkdir(directory);
        if (action.access.kind==="isolated-writes" && action.access.peer)
          prefilled=await prefillFromPeer(session,boundary,action.access.peer,metainfo,directory);
        if (sources) {
          await linkBoundFiles(directory,meta.files,sources,check);
          await verifyLinks();
        }
        check();
        if (blocked()) throw Error("Release no longer eligible");
        await submitTransfer(io.client,ref,{metainfo,location,...(seedOnly && {seedOnly:true})});
      }
      check();
      let row:TorrentSnapshot;
      try { row=await io.client.inspect(ref,meta.files); }
      catch (error) {
        if (seedOnly && action.kind==="reconcile" && error instanceof TorrentNotFoundError) return conflict;
        throw error;
      }
      if (action.kind==="reconcile" && !blocked()) {
        if (original?.kind==="add" && original.access.kind==="isolated-writes" && original.access.peer)
          prefilled=meta.files.some(f=>lstatSync(path.join(directory,f.path),{throwIfNoEntry:false})?.isFile());
        const known=lostRegistration(row);
        if (known) return {result:{kind:"transfer",value:known}};
      }
      if (row.ref.clientId!==ref.clientId || row.ref.nativeId!==ref.nativeId ||
          row.location.relativePath!==location.relativePath || row.location.rootId!==location.rootId ||
          (!seedOnly && row.seedOnly && action.kind!=="seal-transfer") || (row.sizeBytes!==null && row.sizeBytes!==meta.size) ||
          ("registration" in selected && selected.registration && selected.registration!==row.registrationDigest))
        throw Error("Transfer identity or destination mismatch");
      const returning = "returning" in selected && selected.returning;
      if (returning && (!selected.registration || row.sizeBytes!==meta.size ||
          !boundary.access?.exclusive(selected,io.rootId))) throw Error("Returning transfer ownership changed");
      // A lost add has no committed registration yet. Never adopt
      // a broken client row as the starting point for recovery.
      if (action.kind==="reconcile" && original?.kind==="add") {
        if (row.integrityError) throw Error("Transfer identity or destination mismatch");
        if (row.errorKind==="storage") throw Error("Transfer storage error");
      }
      if (action.kind==="seal-transfer") {
        if (!("authority" in selected) || selected.authority!=="managed" || !selected.seal || !selected.registration ||
            !io.client.sealDownload || blocked()) return conflict;
        const guard=(current:typeof row)=>{
          check();
          if (blocked() || current.ref.clientId!==ref.clientId || current.ref.nativeId!==ref.nativeId ||
              current.registrationDigest!==selected.registration || current.location.rootId!==location.rootId ||
              current.location.relativePath!==location.relativePath || current.sizeBytes!==meta.size ||
              current.verifiedBytes!==meta.size || current.uncheckedBytes!==0 || current.integrityError ||
              current.errorKind==="storage" || current.errorKind==="unknown") throw Error("Unverified completed transfer");
        };
        guard(row);
        if (!row.seedOnly || row.state==="inactive") await controlTransfer(io.client,"sealDownload",ref,guard);
        row=await io.client.inspect(ref,meta.files);
        guard(row);
        if (!row.seedOnly || row.state!=="seeding") throw new OperationDeferred(5000);
      }
      if (action.kind==="resume-transfer" && "prefilled" in selected && selected.prefilled && !blocked()) {
        if (!io.client.recheck || !selected.registration) throw Error("Cannot recheck private clone");
        const guard=(current:TorrentSnapshot)=>{
          check();
          if (blocked() || current.registrationDigest!==selected.registration || current.seedOnly || current.downloadedEver!==0 ||
              current.ref.clientId!==ref.clientId || current.ref.nativeId!==ref.nativeId ||
              current.location.rootId!==location.rootId || current.location.relativePath!==location.relativePath)
            throw Error("Changed clone target");
        };
        guard(row);
        if (row.state==="inactive") {
          await controlTransfer(io.client,"recheck",ref,guard);
          row=await io.client.inspect(ref,meta.files);
          guard(row);
        }
      }
      let mismatch=false;
      // Observing an add cannot start a transfer or trigger a piece
      // check. The reducer must see the exact registration first.
      const inquiry=action.kind==="add" || action.kind==="reconcile";
      if (seedOnly && inquiry) {
        if (!row.seedOnly || row.downloadedEver!==0 || row.sizeBytes!==meta.size || row.state==="downloading")
          throw Error("Unverified seed registration");
        await verifyLinks();
      }
      if (seedOnly && !inquiry && !boundary.withdrawn) {
        await verifyLinks();
        const seed=await verifySeed(io.client,row,meta.size,meta.files,action.kind!=="observe-transfer",check,blocked);
        check();
        if (!seed) return conflict;
        if (seed==="piece-mismatch") mismatch=true;
        else row=seed;
      } else if (!boundary.withdrawn && !row.complete && row.state==="inactive" && action.kind==="resume-transfer" && !row.integrityError && !row.errorKind) {
        check();
        const revision=state.repairs?.find(r=>r.transfer===action.transfer)?.rechecked;
        if (!blocked() && revision) {
          await withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async()=>{
            const current=await io.client.inspect(ref,meta.files);
            check();
            if (!("authority" in selected)) throw Error("Unbound recovery transfer");
            const fresh=loss(selected);
            if (!fresh || fresh.revision!==revision || fresh.links.length || current.seedOnly ||
                current.state!=="inactive" || current.registrationDigest!==selected.registration || blocked() ||
                current.location.relativePath!==placement.target || current.location.rootId!==io.rootId)
              throw Error("Changed recovery destination");
            assertWritableDownload(directory,meta.files);
            await io.client.resume(ref);
          });
        } else if (!blocked()) {
          assertWritableDownload(directory,meta.files);
          await io.client.resume(ref);
        }
      }
      // A denied add can still have happened. Keep custody and record the
      // new admission alongside this receipt, including the verified hash.
      const facts:Discovery|undefined=blocked()?{
        offers:[{...offer(release),infoHash:meta.infoHash}],listings:[],devices:[],
        admissions:[{...admission,approval:"denied"}],
      }:undefined;
      // A recheck may be acknowledged while the daemon still returns
      // cached completion. Poll the same grant without dispatching it twice.
      if (action.kind==="observe-transfer" && "authority" in selected && selected.state==="checking" &&
          row.complete && state.repairs?.some(r=>r.transfer===selected.id && r.rechecked) &&
          loss(selected)) return {result:{kind:"transfer",value:selected}};
      const storage=row.errorKind==="storage" && !row.integrityError;
      const seal=!storage && !row.integrityError && !row.seedOnly && io.client.capabilities?.canonicalDownloads &&
        io.client.sealDownload && row.complete && (row.state==="seeding" || row.state==="inactive");
      const complete=!storage && !seal && !row.integrityError && !mismatch && row.complete && row.state==="seeding" && !(inquiry && seedOnly);
      const stopped=row.state==="inactive" && (denied || (inquiry && (seedOnly || !row.complete)) ||
        (action.kind==="observe-transfer" && "state" in selected && (selected.state==="checking" || selected.returning) && !row.complete));
      const value:Transfer={ id:"torrent:"+ref.clientId+":"+ref.nativeId, release, placement,
        ...(complete && row.completedAt && {completedAt:row.completedAt}),
        ...(returning && stopped && {returning:true}),
        identity:meta.infoHash, ...(prefilled && {prefilled:true}), ...(row.registrationDigest && {registration:row.registrationDigest}), ...(seal && {seal:true}),
        authority:"managed",bindings:existing,protection:row.seedOnly?"read-only":"isolated-writes",
        state:mismatch || row.integrityError || row.errorKind==="unknown" ? "error" : storage?"moving":
          stopped || seal?"stopped":complete?"seeding":row.state==="checking"?"checking":"receiving",
        members:meta.files.map(({path},index)=>({index,complete,...(existing.length && row.seedOnly ? {path} : {})})),obligation:"unknown",seededSeconds:0 };
      let sample;
      if ((value.state==="receiving" || value.state==="error") && !seedOnly) {
        const prior=state.transfers.find(t=>t.id===value.id);
        const probe=needsConnectivity(value,prior?.progress,row);
        const offline=probe && !await boundary.online?.();
        if (probe) check();
        sample={observedAt:row.observedAt,bytesDone:row.bytesDone,downloadBytesPerSecond:row.downloadBytesPerSecond,offline};
      }
      return {result:{kind:"transfer",value,...(sample && {sample})},facts};
    }
    case "recheck-transfer": {
      const t=requireValue(state.transfers.find(t=>t.id===action.transfer));
      const meta=descriptor(t.release);
      const ref={clientId:io.client.id,nativeId:meta.infoHash};
      const authorize=()=>{
        check();
        if (boundary.blocked(t.release,ref.nativeId) || boundary.withdrawn ||
            t.id!=="torrent:"+ref.clientId+":"+ref.nativeId || t.protection!=="isolated-writes" ||
            t.authority!=="managed" || meta.size>(boundary.maximumBytes?.() ?? Infinity))
          throw Error("Transfer repair authorization changed");
        const proof=loss(t);
        if (!proof || proof.revision!==action.revision) throw Error("Lost transfer layout changed");
        return proof.links;
      };
      const guard=(row:TorrentSnapshot)=>{
        authorize();
        if (!t.registration || row.ref.clientId!==ref.clientId || row.ref.nativeId!==ref.nativeId ||
            row.location.rootId!==io.rootId || row.location.relativePath!==t.placement.target || row.seedOnly ||
            row.registrationDigest!==t.registration || row.sizeBytes!==meta.size)
          throw Error("Changed recovery registration");
      };
      const verify=async()=>{
        const row=await io.client.inspect(ref,meta.files);
        guard(row);
        return row;
      };
      return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async():Promise<Observation>=>{
        authorize();
        let row=await verify();
        if (!io.client.recheck || !io.client.quiesce) throw Error("No safe recheck available");
        if (row.state!=="checking" && (row.complete || authorize().length)) {
          await controlTransfer(io.client,"quiesce",ref,guard);
          row=await verify();
          if (row.state!=="inactive") throw Error("Recovery registration is still active");
          // Remove only exact dangling projections. On a retry all may
          // already be absent. The committed proof is still required.
          for (const link of authorize()) unlinkSync(link);
          const clear=(snapshot:TorrentSnapshot)=>{
            guard(snapshot);
            if (authorize().length) throw Error("Recovery destination is a link");
          };
          clear(row);
          await controlTransfer(io.client,"recheck",ref,clear);
          row=await verify();
        }
        if (authorize().length) throw Error("Changed transfer layout");
        return {result:{kind:"transfer",value:{...t,state:row.complete || row.state==="checking"?"checking":
          row.state==="inactive"?"stopped":"receiving",members:t.members.map(m=>({...m,complete:false}))}}};
      });
    }
    case "inspect": {
      const transfer=requireValue(state.transfers.find(t=>t.id===action.transfer && t.release===action.release));
      if (transfer.placement.root!==io.root) throw Error("Changed transfer root");
      const directory=downloadDirectory({downloadRoot:io.root,rootId:io.rootId},
        {rootId:io.rootId,relativePath:transfer.placement.target});
      const missing=loss(transfer);
      if (transfer.state!=="seeding" && (!missing || missing.revision!==transfer.missingLayout))
        throw Error("Unfinished transfer");
      if (missing) return {result:{kind:"layout-missing",transfer:transfer.id,revision:missing.revision}};
      const files:File[]=[];
      if (transfer.bindings.length) {
        if (transfer.protection!=="read-only") throw Error("Unprotected shared transfer");
        const meta=descriptor(transfer.release);
        const sources=requireValue(await verifiedSources(requireValue(io.contentRoot),meta.files,
          requireValue(descriptors.get(transfer.release)),meta.infoHash,transfer.bindings,state.files,check,false) ?? undefined);
        await assertLinkedLayout(directory,meta.files,sources);
        for (const source of sources) files.push(requireValue(state.files.find(f=>f.id===source.id)));
      } else for (const entry of entries(action.release)) {
        const file=path.resolve(directory,entry.path);
        if (!file.startsWith(directory+path.sep)) throw Error("File does not match approved directory");
        const object=(await lstat(file)).isSymbolicLink() && transfer.protection==="read-only" ?
          resolveManagedSource(requireValue(io.contentRoot),file) : file;
        const stat=await lstat(object,{bigint:true});
        if (await realpath(object)!==object || !stat.isFile() || stat.nlink!==1n ||
            stat.size!==BigInt(entry.bytes)) throw Error("File does not match approved path and size");
        const id=digest([String(stat.dev),String(stat.ino),file]);
        files.push({id,device:String(stat.dev),revision:digest([id,String(stat.mtimeNs),entry.bytes]),
          pathRef:file,bytes:entry.bytes});
      }
      const key={...basis,kind:"files" as const,stage:"observed" as const,release:action.release,revision:digest(files)};
      const input={key,members:some(files.map((f,index)=>({index,bytes:f.bytes})))};
      const inspection={id:key.revision,input:key,expected:requireValue(action.expected),transfer:transfer.id,
        bindings:some(files.map((f,index)=>({index,file:f.id,revision:f.revision}))),checkedAt:new Date().toISOString()};
      return {result:{kind:"inspected",input,inspection,files:some(files)}};
    }
    case "publish":
    case "check-publication": {
      const version=requireValue(state.versions.find(v=>v.id===action.version && v.status==="private"));
      const { destination, bindings } = action;
      try {
        const value=await boundary.publish(version,state.files,destination,state.versions,boundary.restored && action.kind==="publish");
        return {result:{kind:"publication",value}};
      } catch (error) {
        const stale=version.reusedFrom && boundary.currentLocal?.(version)===false;
        if (!stale && !destinationBusy(error)) throw error;
        boundary.check();
        return {result:{kind:"publication",value:{ id:digest([destination,version.id,bindings]),
          destination,version:version.id,bindings,result:{kind:stale?"failed":"pending"} }}};
      }
    }
    default: throw Error("Unsupported lifecycle effect "+action.kind);
  }
}
