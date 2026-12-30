import { controlTransfer } from "../../media/transfer-controls";
import { readOnlyView } from "../../media/file-views";
import { lstatSync, readlinkSync, realpathSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import path from "node:path";
import type { Action, Transfer } from "@podible/engine/values/engine";
import { readManagedObject, resolveManagedSource, renameNoReplace } from "../../media/managed-object";
import { inspectMetainfo } from "../../media/metainfo";
import { clonePartialFile, reuseCandidate } from "../../media/reuse-layout";
import { assertReusePath } from "../../media/reuse-plan";
import { downloadDirectory } from "../../media/storage-paths";
import { TorrentNotFoundError, type TorrentSnapshot } from "../../media/torrent-client";
import { withRegistrationLock } from "../../media/torrent-use";
import { assertLinkedLayout, verifiedSources } from "./isolated-seed";
import type { Providers } from "./providers";
import type { Session } from "../../runtime/lifecycle-session";

export type PeerBoundary = {
  access?: {
    exclusive(t: Transfer,root: string): boolean;
    retain(t: Transfer,root: string,source: string,paths: readonly {path:string;size:number}[]):void;
  };
  io: Providers;
  check(): void;
  blocked(key:string,hash:string|null): boolean;
};
const entry = (file:string)=>lstatSync(file,{throwIfNoEntry:false,bigint:true});

// Work from the original committed registration, never a search result's
// suggested name or hash. The client and the database must still agree.
function peer(session:Session,id:string,{io,access,check,blocked}:PeerBoundary) {
  const t=session.state.transfers.find(t=>t.id===id);
  const bytes=t && session.descriptors.get(t.release);
  if (!t?.identity || !bytes || !access || t.placement.client!==io.client.id ||
      t.placement.root!==io.root || t.authority!=="managed" || t.protection==="unverified") return;
  const meta=inspectMetainfo(bytes,t.identity);
  const ref={clientId:io.client.id,nativeId:meta.infoHash};
  const location={rootId:io.rootId,relativePath:t.placement.target};
  const directory=downloadDirectory({rootId:io.rootId,downloadRoot:io.root},location);
  const allowed=()=>!blocked(t.release,meta.infoHash) && access.exclusive(t,io.rootId);
  const guard=(row?:TorrentSnapshot)=>{
    check();
    if (!allowed() || (row && (row.registrationDigest!==t.registration || row.sizeBytes!==meta.size ||
        row.ref.clientId!==ref.clientId || row.ref.nativeId!==ref.nativeId ||
        row.location.rootId!==location.rootId || row.location.relativePath!==location.relativePath)))
      throw Error("Transfer peer changed before control");
  };
  return {t,ref,meta,bytes,directory,guard,allowed};
}

async function parent(root:string,member:string) {
  assertReusePath(member);
  let directory=root;
  for (const component of member.split("/").slice(0,-1)) {
    if (realpathSync(directory)!==directory) throw Error("Peer directory changed");
    directory=path.join(directory,component);
    if (!entry(directory)) await mkdir(directory);
  }
  if (realpathSync(directory)!==directory) throw Error("Peer directory changed");
  return path.join(root,member);
}

export async function prefillFromPeer(session:Session, boundary:PeerBoundary, id:string, incoming:Uint8Array, target:string) {
  const p=peer(session,id,boundary);
  const {client}=boundary.io;
  if (!p || !p.t.registration || !client.quiesce || p.t.protection!=="isolated-writes") return false;
  const {t,ref,meta,guard,allowed,directory}=p;
  return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async()=>{
    const row=await client.inspect(ref,meta.files).catch(error=>{
      if (error instanceof TorrentNotFoundError) return null;
      throw error;
    });
    if (!row || !allowed() || row.seedOnly || row.complete || row.state==="checking" ||
        row.errorKind==="storage" || (t.progress && ((row.bytesDone??-1)>t.progress.lastBytes ||
          (row.downloadBytesPerSecond??0)>0))) return false;
    guard(row);
    // The replacement has already been selected. Stop the stalled transfer
    // even if no part of its private file can be reused by the replacement.
    await controlTransfer(client,"quiesce",ref,guard);
    if (!client.recheck || !client.capabilities?.pausedAdd || !client.capabilities.recheck) return false;
    const a=reuseCandidate(p.bytes,ref.nativeId), b=reuseCandidate(incoming);
    if (!a.v1 || !b.v1 || a.files.length!==b.files.length ||
        !a.files.every((f,i)=>f.size===b.files[i]!.size) || a.v1.pieceLength!==b.v1.pieceLength ||
        !a.v1.pieceHashes.every((hash,i)=>b.v1!.pieceHashes[i]===hash)) return false;
    const stopped=await client.inspect(ref,meta.files);
    guard(stopped);
    if (stopped.state!=="inactive" || stopped.seedOnly || !stopped.verifiedBytes) return false;
    let cloned=false;
    for (const [i,member] of a.files.entries()) {
      assertReusePath(member.path);
      const file=path.join(directory,member.path);
      const source=entry(file)?file:file+".part";
      const stat=entry(source);
      if (!stat?.isFile() || stat.nlink!==1n || !stat.size || stat.size>BigInt(member.size) ||
          realpathSync(source)!==source) continue;
      const dest=await parent(target,b.files[i]!.path);
      guard();
      if (!await clonePartialFile(source,dest,guard)) break;
      cloned=true;
    }
    return cloned;
  });
}

// A repair may only consume active, immutable files whose entire byte
// stream verifies against the failed torrent, including cross-file pieces.
// No writes through a symlink, even during a crash or a daemon restart.
export async function restorePeer(session:Session,boundary:PeerBoundary,
  action:Extract<Action,{kind:"restore-transfer"}>) {
  const {io,access}=boundary;
  const {client,contentRoot}=io;
  const p=peer(session,action.transfer,boundary);
  if (!p || !p.t.registration || !contentRoot || !access || !client.capabilities?.readOnlySeeding ||
      !client.protectDownload || !client.recheck || !client.resumeSeedOnly || !p.allowed()) return;
  const {t,meta,ref,guard,directory}=p;
  const files=action.bindings.map((b,i)=>{
    const file=session.state.files.find(f=>f.id===b.file && f.revision===b.revision);
    if (!file || b.index!==i) throw Error("Missing bound source");
    const pathRef=file.pathRef.startsWith(contentRoot+path.sep) ? file.pathRef :
      resolveManagedSource(contentRoot,file.pathRef);
    return {...file,pathRef};
  });
  if (files.length!==meta.files.length || files.some((f,i)=>f.bytes!==meta.files[i]!.size)) return;
  const checking=t.state==="checking";
  const lost=session.state.receipts.some(r=>r.result.kind==="layout-missing" && r.result.transfer===t.id);
  const sources=await verifiedSources(contentRoot,meta.files,p.bytes,ref.nativeId,action.bindings,files,guard,!checking);
  if (!sources) return;
  return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async()=>{
    const read=async()=>{
      const row=await client.inspect(ref,meta.files);
      guard(row);
      return row;
    };
    let row=await read();
    const expected=row.downloadedEver;
    if (expected===undefined || (row.errorKind==="storage" && !lost) || (row.complete && !row.seedOnly)) return;
    const protect=(current:TorrentSnapshot)=>{
      guard(current);
      if (current.downloadedEver!==expected || (current.errorKind==="storage" && !lost))
        throw Error("Transfer changed during read-only recovery");
    };
    if (!checking) {
      if (!row.seedOnly && row.state==="checking") return;
      const layout=[];
      for (const [index,member] of meta.files.entries()) {
        const file=await parent(directory,member.path);
        const target=sources[index]!.path;
        const current=entry(file);
        if (current?.isSymbolicLink() && readlinkSync(file)!==target) {
          const old=readlinkSync(file);
          if (!lost || !row.seedOnly || !old.startsWith(contentRoot+path.sep) ||
              readManagedObject(contentRoot,old,{source:file,sizeBytes:member.size})?.presence!=="missing") return;
        }
        if (lost && current && !current.isSymbolicLink()) return;
        if (current && !current.isSymbolicLink() &&
            (!current.isFile() || current.nlink!==1n || current.size>BigInt(member.size))) return;
        if (!row.seedOnly && current?.isSymbolicLink()) return;
        layout.push({file,target,current,index});
      }
      guard(row);
      await controlTransfer(client,"protectDownload",ref,protect);
      row=await read();
      protect(row);
      if (row.state!=="inactive" || !row.seedOnly) throw Error("Transfer still writable");
      access.retain(t,io.rootId,action.source,sources.map(f=>({path:path.relative(contentRoot,f.path),size:f.size})));
      for (const {file,target,current,index} of layout) {
        guard();
        if (realpathSync(path.dirname(file))!==path.dirname(file)) throw Error("Redirected repair directory");
        const latest=entry(file);
        if (latest?.isSymbolicLink() && readlinkSync(file)===target) continue;
        if (latest) {
          if (!current || (!current.isFile() && !(lost && current.isSymbolicLink())) || latest.nlink!==1n || latest.dev!==current.dev ||
              latest.ino!==current.ino || latest.ctimeNs!==current.ctimeNs) throw Error("Transfer content changed during repair");
          // Preserve interrupted data without overwriting another path.
          renameNoReplace(file,path.join(directory,".podible-partial-"+index));
        }
        readOnlyView(sources[index]!,file).restore();
      }
      await assertLinkedLayout(directory,meta.files,sources);
      protect(await read());
      await controlTransfer(client,"recheck",ref,protect);
      row=await read();
    }
    await assertLinkedLayout(directory,meta.files,sources);
    const verified=(current:TorrentSnapshot)=>{
      protect(current);
      if (!current.seedOnly || !current.complete || current.verifiedBytes!==meta.size ||
          current.uncheckedBytes!==0 || current.integrityError || current.errorKind==="unknown" || current.errorKind==="storage" ||
          current.state==="downloading") throw Error("Client did not verify restored layout");
    };
    protect(row);
    if (!row.seedOnly || row.state==="downloading") throw Error("Unprotected seed after recovery");
    if (row.state==="inactive" && row.complete) {
      verified(row);
      await controlTransfer(client,"resumeSeedOnly",ref,verified);
      row=await read();
    }
    if (row.state==="seeding") verified(row);
    const state=row.state==="checking" ? "checking" : row.state==="seeding" ? "seeding" : "error";
    const transfer:Transfer={...t,protection:"read-only",bindings:action.bindings,state,
      members:meta.files.map(({path},index)=>({index,path,complete:state==="seeding"}))};
    return transfer;
  });
}
