import { createHash } from "node:crypto";
import { lstat, mkdir, realpath, statfs } from "node:fs/promises";
import path from "node:path";
import { assertReadable } from "@podible/engine/observation";
import type { Action, Admission, BatchIndex, Event, File, Publication, Receipt, Transfer, Version } from "@podible/engine/values/engine";
import type { Discovery as Origin, FileEntry, Listing, Terms } from "@podible/engine/values/evidence";
import { providerRead, type Providers, type SearchHold } from "./providers";
import { assertPrivateLayout, prefillBoundFiles, verifiedSources, verifySeed } from "./isolated-seed";
import type { Registration } from "@podible/engine/values/family";
import { some, type Discovery, type FeedOffer, type Session, type Setup } from "./session";
import type { ReleaseOffer } from "../../media/release-offer";
import { fetchRetainedMetainfo, readRelease, retainedRelease } from "../../media/release-retrieval";
import { feedOrigin, listing as describeListing } from "../../media/lifecycle-listings";
import { AdvertisedHashMismatch, inspectMetainfo } from "../../media/metainfo";
import { TorrentNotFoundError, type TorrentClient, type TorrentRef } from "../../media/torrent-client";
import { downloadDirectory } from "../../media/storage-paths";

type Conflict = { rejected: { release:string; revision:string; expected:string|null; observed:string } };
type Observation = { result:Receipt["result"]; facts?:Discovery|Conflict; metainfo?:Uint8Array };
type Boundary = {
  selected?: readonly ReleaseOffer[];
  withdrawn?: boolean;
  readers?: readonly Registration[];
  maximumBytes?():number|undefined;
  searchHold?: SearchHold;
  restored?: boolean;
  currentFeed?(id: number): FeedOffer;
  io:Providers; minimumFree:number; check():void;
  blocked(key:string,hash:string|null):boolean;
  readProperties?(file:File):Promise<Terms>;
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
    release:id,revision,approval:boundary.blocked(id,requireValue(context.get(id)).infoHash)?"denied":"granted",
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
  switch(action.kind) {
    case "measure": {
      if (action.device!==io.root) throw Error("Changed storage device");
      return {result:{kind:"measured",resource:await measure(boundary)}};
    }
    case "search": {
      const query = requireValue(catalog.searches.find(q=>q.id===action.query));
      const offers = await providerRead(check, () => io.search(query.text), boundary.searchHold?.(session.turn));
      const search = {endpoint:action.endpoint,query:query.id,items:action.items};
      if (!offers.length) return {result:{kind:"discovery",search:{...search,status:"empty"},batches:[]},
        facts:{offers:[],listings:[],admissions:[],devices:[]}};
      const rows=offers.map(offer=>({offer,origin:{via:"search" as const,endpoint:offer.provider,
        query:query.id,text:query.text}}));
      const {input,facts}=await observeListings(rows,setup,discovery,boundary,session.input.id);
      return {result:{kind:"discovery",search:{...search,status:"answered"},batches:[input]},facts};
    }
    case "read-listings":
    case "read-files": {
      const {registrationFor}=await import("./readers");
      const reg=registrationFor(action.key.format,boundary.readers);
      if (reg.schema!==action.key.schema || reg.readerVersion!==action.key.reader) throw Error("Reader has changed");
      if (action.kind==="read-listings") {
        const batch=requireValue(state.batches.find(b=>b.key.batch===action.key.batch &&
          b.key.revision===action.key.revision));
        const listings=batch.listings.map(row=>listing(row.id));
        if (digest(listings)!==action.key.revision) throw Error("Discovery batch changed before reading");
        return {result:{kind:"listings-read",value:reg.reader.readListings({
          key:action.key,catalog,listings:some(listings)})}};
      }
      const source=listing(action.key.release);
      const context=[...state.batches].reverse().find(batch=>batch.listings.some(l=>l.id===source.id));
      const neighbors=context?.listings.filter(l=>l.id!==source.id).map(l=>listing(l.id)) ?? [];
      const files = entries(source.id);
      if (action.key.stage === "observed" && boundary.readProperties) {
        const inspection = requireValue(state.inspections.find(i => i.input.release === source.id &&
          i.input.revision === action.key.revision));
        for (const entry of files) {
          const binding = requireValue(inspection.bindings.find(b => b.index === entry.index));
          const file = requireValue(state.files.find(f => f.id === binding.file && f.revision === binding.revision));
          entry.properties = await boundary.readProperties(file);
          check();
        }
      }
      return {result:{kind:"files-read",value:reg.reader.readFiles({key:action.key,catalog,listing:source,
        title:source.title,neighbors,files:some(files)})}};
    }
    case "get-file-list": {
      const saved=offer(action.release);
      const selected=boundary.selected && requireValue(boundary.selected.find(o => o.key===saved.key));
      const o=selected ? {...retainedRelease(saved,selected), attributes:selected.attributes} : saved;
      const source=listing(o.key);
      if (source.revision!==action.revision) throw Error("Stale listing");
      const current=o.inboxId !== undefined && boundary.currentFeed ?
        retainedRelease(o,boundary.currentFeed(o.inboxId)) : o;
      const origin=source.foundBy.find(v=>v.via==="search" && v.endpoint===o.provider);
      const refresh=boundary.restored && o.inboxId===undefined && origin?.via==="search" ?
        () => io.search(origin.text,o.provider) : undefined;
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
    case "add":
    case "reconcile":
    case "resume-transfer":
    case "observe-transfer": {
      const original = action.kind==="reconcile" ? state.intents.find(i=>i.id===action.original)?.action : action;
      const selected = action.kind==="observe-transfer" || action.kind==="resume-transfer" ? state.transfers.find(t=>t.id===action.transfer) : original;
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
      const seedOnly = "protection" in selected ? selected.protection === "read-only" :
        "access" in selected && typeof selected.access==="object" && selected.access.kind === "read-only";
      const conflict = {result:{kind:"invalid",reason:"conflict"}} as const;
      if (original?.kind==="add" && original.expected.revision!==meta.infoHash) throw Error("Unverified transfer");
      if (action.kind==="resume-transfer" && (!("authority" in selected) || selected.authority!=="managed" ||
          selected.state!=="stopped" || selected.protection==="unverified" || selected.id!=="torrent:"+ref.clientId+":"+ref.nativeId))
        throw Error("Unverified transfer start");
      if (action.kind==="add") {
        if (blocked() || meta.size>(boundary.maximumBytes?.() ?? Infinity)) throw Error("Release no longer eligible");
        // A pre-existing registration cannot establish our authority.
        try {
          await io.client.inspect(ref,meta.files);
          throw Error("Unexpected existing registration");
        } catch(e) { if (!(e instanceof TorrentNotFoundError)) throw e; }
        check();
        const metainfo=requireValue(descriptors.get(release));
        let sources;
        if (action.access.kind==="read-only") {
          if (!io.client.resumeSeedOnly || !io.contentRoot) return conflict;
          sources=await verifiedSources(io.contentRoot,meta.files,metainfo,meta.infoHash,action.access.existing,state.files,check);
          if (blocked() || meta.size>(boundary.maximumBytes?.() ?? Infinity)) throw Error("Release no longer eligible");
          // This is the only conclusive mismatch before any external mutation.
          // A writable add, if warranted, requires a separate engine intent.
          if (!sources) return {result:{kind:"invalid",reason:"reuse-mismatch"}};
        }
        await mkdir(io.root,{recursive:true});
        if (await realpath(io.root)!==io.root) throw Error("Download root changed");
        await mkdir(directory);
        if (sources) {
          await prefillBoundFiles(directory,meta.files,sources,check);
          await assertPrivateLayout(directory,meta.files);
        }
        check();
        if (blocked()) throw Error("Release no longer eligible");
        await submitTransfer(io.client,ref,{metainfo,location,...(seedOnly && {seedOnly:true})});
      }
      check();
      let row;
      try { row=await io.client.inspect(ref,meta.files); }
      catch (error) {
        if (seedOnly && action.kind==="reconcile" && error instanceof TorrentNotFoundError) return conflict;
        throw error;
      }
      if (row.ref.clientId!==ref.clientId || row.ref.nativeId!==ref.nativeId ||
          row.location.relativePath!==location.relativePath || row.location.rootId!==location.rootId ||
          (!seedOnly && (row.integrityError || row.seedOnly)) || (row.sizeBytes!==null && row.sizeBytes!==meta.size))
        throw Error("Transfer identity or destination mismatch");
      assertReadable(row);
      let mismatch=false;
      // Observing an add cannot start a transfer or trigger a piece
      // check. The reducer must see the exact registration first.
      const inquiry=action.kind==="add" || action.kind==="reconcile";
      if (seedOnly && inquiry) {
        if (!row.seedOnly || row.downloadedEver!==0 || row.sizeBytes!==meta.size || row.state==="downloading")
          throw Error("Unverified seed registration");
        await assertPrivateLayout(directory,meta.files);
      }
      if (seedOnly && !inquiry && !boundary.withdrawn) {
        await assertPrivateLayout(directory,meta.files);
        const seed=await verifySeed(io.client,row,meta.size,meta.files,action.kind!=="observe-transfer",check,blocked);
        check();
        if (!seed) return conflict;
        if (seed==="piece-mismatch") mismatch=true;
        else row=seed;
      } else if (!boundary.withdrawn && !row.complete && row.state==="inactive" && action.kind==="resume-transfer") {
        check();
        if (!blocked()) await io.client.resume(ref);
      }
      // A denied add can still have happened. Keep custody and journal the
      // new admission alongside this receipt, including the verified hash.
      const facts:Discovery|undefined=blocked()?{
        offers:[{...offer(release),infoHash:meta.infoHash}],listings:[],devices:[],
        admissions:[{...admission,approval:"denied"}],
      }:undefined;
      const complete=!mismatch && row.complete && row.state==="seeding" && !(inquiry && seedOnly);
      const stopped=row.state==="inactive" && (denied || (inquiry && (seedOnly || !row.complete)));
      const value:Transfer={ id:"torrent:"+ref.clientId+":"+ref.nativeId, release, placement,
        authority:"managed",bindings:[],protection:seedOnly?"read-only":"isolated-writes",
        state:mismatch?"error":stopped?"stopped":complete?"seeding":row.state==="checking"?"checking":"receiving",
        members:meta.files.map((_,index)=>({index,complete})),obligation:"unknown",seededSeconds:0 };
      return {result:{kind:"transfer",value},facts};
    }
    case "inspect": {
      const transfer=requireValue(state.transfers.find(t=>t.id===action.transfer && t.release===action.release));
      if (transfer.placement.root!==io.root || transfer.state!=="seeding") throw Error("Unfinished transfer");
      const directory=downloadDirectory({downloadRoot:io.root,rootId:io.rootId},
        {rootId:io.rootId,relativePath:transfer.placement.target});
      const files:File[]=[];
      for (const entry of entries(action.release)) {
        const file=path.resolve(directory,entry.path);
        const stat=await lstat(file,{bigint:true});
        if (!file.startsWith(directory+path.sep) || await realpath(file)!==file || !stat.isFile() ||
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
      return {result:{kind:"publication",value:await boundary.publish(version,state.files,action.destination,state.versions, boundary.restored && action.kind==="publish")}};
    }
    default: throw Error("Unsupported lifecycle effect "+action.kind);
  }
}
