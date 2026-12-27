import path from "node:path";
import { reuseDigest } from "@podible/application/reuse-digest";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Action, Decision, Event, ReuseFile, ReuseRequest, Transfer } from "@podible/engine/values/engine";
import type { Execution, Frame, LifecycleTurn, Observation } from "./driver";
import type { ReleaseOffer } from "../../media/release-offer";
import type { SeedReceipt, OptimisticRegistration, CrossSeedRepo } from "../../media/cross-seed-state";
import type { ItemServices } from "../../media/item-family";
import { captureReuseFile, captureReuseRoot, reuseCandidate, stageSeedLayout } from "../../media/reuse-layout";
import { planContentReuse, type ReuseSourceFile } from "../../media/reuse-plan";
import { inspectIfPresent, type TorrentSnapshot } from "../../media/torrent-client";
import { verifySeedLayout } from "../../media/seed-layout-evidence";
import { withRegistrationLock } from "../../media/torrent-use";
import { providers } from "./providers";
import { requireValue, submitTransfer } from "./effects";
import { startProtectedSeed } from "./isolated-seed";

type Store = {
  receipt: SeedReceipt;
  repo: Pick<CrossSeedRepo,"optimisticRegistration"|"ownsOptimisticRegistration"|"isIncompatible"|"bindRegistrationDigest">;
  records: {
    get(client:string,identity:string): {id:number;transfer_id:string}|null;
    observe(id:number,seen:TorrentSnapshot):void;
  };
  publication(): {id:string;item:string;version:string;path:string;size:number}[];
  latest(): Frame|undefined;
  append(previous:Frame|undefined,event:Event,metainfo?:Uint8Array):void;
  project(decision:Decision):void;
  finish():void;
  offer():ReleaseOffer|undefined;
  descriptor():Uint8Array|undefined;
  blocked(hash?:string):boolean;
  blockedFile(file:string):boolean;
  reserve(input:Pick<OptimisticRegistration,"ref"|"location"|"planId"|"plan">):void;
};
type Add = Extract<Action,{kind:"reuse-add"}>;
const conflict = {kind:"invalid",reason:"conflict"} as const;
const label = (file:string) => reuseDigest(path.basename(file).normalize("NFC").toLowerCase());

async function sources(store:Store,contentRoot:string,check:()=>void) {
  const rows=store.publication();
  const captured=new Map<string,ReuseSourceFile>();
  const files:ReuseFile[]=[];
  if (rows.length) {
    const root=await captureReuseRoot({rootPath:contentRoot,markerName:".podible-content.json"});
    for (const row of rows) {
      check();
      if (captured.has(row.id)) continue;
      const sourcePath=path.resolve(contentRoot,row.path);
      const sourceId="scope" in store.receipt.command ?
        row.id.replace(/^managed:/,"").replace(/^asset:/,"book-file:") : row.id;
      const source=await captureReuseFile({root,sourcePath,sourceId});
      if (source.size!==row.size) throw Error("Active seed source changed");
      captured.set(row.id,source);
      files.push({file:row.id,revision:reuseDigest(source),name:label(sourcePath),bytes:row.size,
        items:rows.filter(r=>r.id===row.id).map(r=>r.item),blocked:store.blockedFile(row.id)});
    }
  }
  return {rows,captured,files};
}

// No client access until an operation owns the observation. A recovered
// submitted add is inspected by its committed binding, never submitted again.
export async function reuseSession(store:Store,settings:AppSettings,items:ItemServices|undefined,
  turn:LifecycleTurn):Promise<Execution> {
  const {check}=turn;
  const {receipt,repo,records}=store;
  const {command,commandHash,origin}=receipt;
  const id=command.operationId;
  const io="offer" in command ? {
    client:requireValue(items).client,contentRoot:requireValue(items).storage.contentRoot,
    root:requireValue(items).storage.downloadRoot,rootId:"items",
  } : providers(settings,"scope" in command ? command.scope.media : command.sourceFormat);
  const {client,root,rootId}=io;
  const offer=store.offer();
  const release=requireValue(receipt.offerKey);
  if (offer && offer.key!==release) throw Error("Changed retained seed offer");
  const identity=receipt.advertisedHash ?? offer?.infoHash ?? undefined;
  const snapshot=await sources(store,requireValue(io.contentRoot),check);
  const {rows,captured,files}=snapshot;
  const placement={client:client.id,root:rootId,target:id,device:reuseDigest(root)};
  const eligible=!!client.capabilities?.optimisticSeeding && !!client.capabilities.readOnlySeeding &&
    !!client.capabilities.pausedAdd && !!client.resumeSeedOnly;
  const registered=(hash?:string)=>!!hash && !!records.get(client.id,hash);
  const current=()=>{
    check();
    if (reuseDigest(rows)!==reuseDigest(store.publication()) || files.some(f=>store.blockedFile(f.file)))
      throw Error("Changed reuse authorization");
  };
  let last=store.latest();
  if (!last) {
    const request:ReuseRequest={
      release,revision:commandHash,items:[...new Set(rows.map(r=>r.item))],sources:files,placement,
      policy:{minReuseRatio:command.policy.minimumReuseRatio,maxExtraDownloadBytes:command.policy.maximumExtraBytes},
      blocked:!eligible || store.blocked(identity),registered:registered(identity),wanted:!!rows.length,
      ...(identity ? {identity} : {}),...(offer?.sizeBytes != null ? {bytes:offer.sizeBytes}:{}),
      origin:origin==="manual" ? "manual" : origin==="acquisition-search" ? "saved" :
        origin?.startsWith("backfill") ? "backfill" : "rss",
    };
    turn.transaction(()=>store.append(undefined,{kind:"reuse",request}));
  }
  return {
    check,
    read(){last=store.latest();return requireValue(last);},
    project:store.project,
    submitted:()=>!!repo.optimisticRegistration(id),
    append:(event,observation)=>store.append(last,event,observation?.metainfo),
    finish(){turn.transaction(store.finish);return {to:"done"};},
    async observe(action):Promise<Observation> {
      if (action.kind==="reuse-metadata") {
        if (release!==action.release || commandHash!==action.revision) throw Error("Changed seed command");
        current();
        const bytes="offer" in command ? await requireValue(items).metainfo(command.offer) :
          "metainfo" in io ? await io.metainfo(requireValue(offer)) : undefined;
        check();
        if (!bytes?.length || bytes.length>8*1024*1024) return {result:conflict};
        let candidate;
        try { candidate=reuseCandidate(bytes); }
        catch { return {result:conflict}; }
        const hash=candidate.identity.v1;
        if (!hash || !candidate.v1) return {result:conflict};
        return {metainfo:bytes,result:{kind:"reuse-manifest",identity:hash,blocked:store.blocked(hash),registered:registered(hash),
          pieceLength:candidate.v1.pieceLength, members:candidate.files.map((m,index)=>({
            index,bytes:m.size,name:label(m.path),role:m.role ?? "content",
          }))}};
      }
      if (action.kind!=="reuse-add" && action.kind!=="reuse-reconcile") throw Error("Unexpected seed action");
      const add=action.kind==="reuse-add" ? action : requireValue(last).state.intents.find(i=>i.id===action.original)?.action;
      if (add?.kind!=="reuse-add" || add.release!==release || add.identity!==action.identity ||
          reuseDigest(add.placement)!==reuseDigest(placement)) throw Error("Changed seed binding");
      const ref={clientId:client.id,nativeId:add.identity};
      const result=await withRegistrationLock({clientId:client.id,infoHash:add.identity},async()=>{
        if (!eligible || add.access!=="read-only" || add.extraBytes!==0 || !client.resumeSeedOnly) return conflict;
        const metainfo=requireValue(store.descriptor());
        const candidate=reuseCandidate(metainfo,add.identity);
        if (candidate.files.length!==add.bindings.length || store.blocked(add.identity)) return conflict;
        const bound=boundSources(add,captured);
        const plan=planContentReuse({candidate,sources:bound,bindings:bound.map((file,index)=>({
          sourceId:file.id,candidatePath:candidate.files[index]!.path,
        })),policy:{version:1,minReuseRatio:command.policy.minimumReuseRatio,maxExtraDownloadBytes:0}});
        const controls=()=>{current();if (store.blocked(add.identity)) throw Error("Blocked reuse");};
        controls();
        if (action.kind==="reuse-add") {
          if (registered(add.identity) || repo.isIncompatible(add.identity,plan.id) ||
              await inspectIfPresent(client,ref,candidate.files)) return conflict;
          const staged=await stageSeedLayout(plan,root,client.id,controls);
          if (staged.kind!=="ready") return conflict;
          if (staged.wait>0) await Bun.sleep(staged.wait);
          const location={rootId,relativePath:path.relative(root,staged.dataPath)};
          const pending={ref,location,planId:plan.id,plan};
          await verifySeedLayout({assertOperationActive:controls},pending,rootId,root);
          controls();
          store.reserve(pending);
          controls();
          await submitTransfer(client,ref,{metainfo,location,seedOnly:true});
        }
        const registration=requireValue(repo.optimisticRegistration(id) ?? undefined);
        const row=requireValue(records.get(client.id,ref.nativeId) ?? undefined);
        const {location}=registration;
        if (registration.planId!==plan.id || registration.torrentId!==row.id || !repo.ownsOptimisticRegistration(id))
          throw Error("Changed seed registration");
        await verifySeedLayout({assertOperationActive:controls},registration,rootId,root);
        const seen=await client.inspect(ref,candidate.files);
        const digest=requireValue(seen.registrationDigest);
        const guard=(value:TorrentSnapshot)=>{
          controls();
          if (value.ref.clientId!==ref.clientId || value.ref.nativeId!==ref.nativeId ||
              value.location.rootId!==rootId || value.location.relativePath!==location.relativePath ||
              value.registrationDigest!==digest || !value.seedOnly || value.downloadedEver!==0 || !value.complete ||
              value.sizeBytes!==plan.summary.totalBytes || value.state==="downloading" || value.integrityError ||
              (value.errorKind && value.errorKind!=="tracker") || !repo.ownsOptimisticRegistration(id))
            throw Error("Unverified seed registration");
        };
        guard(seen);
        repo.bindRegistrationDigest(id,digest);
        if (seen.state==="inactive") await startProtectedSeed(client,ref,guard);
        const result=await client.inspect(ref,candidate.files);
        guard(result);
        if (result.state!=="seeding") throw Error("Waiting for seed-only activation");
        records.observe(row.id,result);
        const value:Transfer={id:row.transfer_id,identity:add.identity,release,placement,authority:"managed",
          protection:"read-only",state:"seeding",bindings:add.bindings,obligation:"open",seededSeconds:0,
          members:add.bindings.map(({index})=>({index,complete:true}))};
        return {kind:"transfer" as const,value};
      });
      return {result};
    },
  };
}

function boundSources(add:Add,files:Map<string,ReuseSourceFile>) {
  return add.bindings.map((b,index)=>{
    const source=requireValue(files.get(b.file));
    if (index!==b.index || reuseDigest(source)!==b.revision) throw Error("Changed seed file revision");
    return source;
  });
}
