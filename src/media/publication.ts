import { isVideoExtension } from "@podible/video/containers";
import { reconcileLibraryView, type PublishedViewEntry } from "./library-view";
import { activateVerified, publicationFiles, PromotionRejected, type ProjectionGrant, type ProjectionStage as Stage, type ProjectionMembers as Members, type PublicationGuard, type Publication, type PublicationBatch, type PublicationBinding } from "@podible/engine/activation";
import { IncompletePublication } from "@podible/lifecycle/store";
import type { SyncTransactionCallback } from "../db-transaction";
import path from "node:path";
import { measurePublicationPhase, measureView, recordPublicationPhase } from "./acquisition-latency";
import { effectPhase } from "../runtime/execution-effects";
import { withKeyedMutex } from "../runtime/keyed-mutex";

export function withPublicationLock<T>(root: string, action: () => Promise<T>): Promise<T> {
  return withKeyedMutex({ kind: "publication", key: path.resolve(root) }, action);
}

// A damaged batch is a hold on its scope, not on recovery of every other
// title. Never catch cancellation, lost leases, storage or provider errors.
export async function recoverPublications<T>(pending: readonly T[], recover: (row:T) => Promise<void | (() => Promise<unknown>)>,
  reconcile: () => Promise<void>) {
  const held: IncompletePublication[] = [];
  const checks: Array<() => Promise<unknown>> = [];
  const attempt = async (action: () => Promise<unknown>) => {
    try { await action(); }
    catch (error) {
      if (!(error instanceof IncompletePublication)) throw error;
      held.push(error);
    }
  };
  // Release every abandoned fence before a slow or unavailable Plex can
  // interrupt re-verification of an already selected version.
  for (const row of pending) await attempt(async () => {
    const verify = await recover(row);
    if (verify) checks.push(verify);
  });
  for (const check of checks) await attempt(check);
  await reconcile();
  if (held.length) throw new AggregateError(held, "Incomplete staged publications: " + held.map(e => e.scope).join(", "));
}

export { PromotionRejected, type PublicationGuard };
export type PublicationRecovery = {
  stage(action: Stage): ReturnType<Stage>;
  finish(): boolean;
};

export type ViewRoots = { contentRoot:string; viewRoot:string; serverViewRoot:string };
type Subscribe = () => {scan:boolean;pending():never};
type Verification = <T>(attempt:(subscribe:Subscribe)=>Promise<T | false>)=>Promise<T>;
export type PublicationRequest = {
  verification?:Verification;
  targetId:number; versionId:number; roots:ViewRoots;
  batch?:PublicationBatch; recovery?:PublicationRecovery;
  assertActive?():void; scan?:boolean; pendingIsExpected?:boolean; onReconcile?(ms:number):void;
  onWithdrawn?():void;
};

export function contentFile(root:string, file:string) {
  const extension = path.extname(file).toLowerCase();
  if (!isVideoExtension(extension)) throw new Error("Unsupported video container");
  const contentPath = path.resolve(root,file);
  if (!contentPath.startsWith(path.resolve(root) + path.sep)) throw new Error("Content file escapes root");
  return {extension,contentPath};
}

// Derive the catalog request and the ordered per-item proof from the same
// links. A multipart movie and a combined episode file differ only in which
// items each path proves. Shared file IDs must agree on path and size.
export function plexEvidence<Link extends {relativePath:string}, Projected>(
  {roots,versionId}:PublicationRequest,
  files:readonly {id:string|number; relativePath:string; sizeBytes:number}[],
  links:readonly Link[],
  project:(link:Link,serverPath:string) => {value:Projected; items:PublicationBinding[]},
) {
  if (!files.length || files.length !== links.length) throw Error("Incomplete Plex publication files");
  const members = new Map<string,{paths:string[][]; files:{id:string|number;path:string;size:number}[]}>();
  const projection = links.map((link,index) => {
    const file = files[index]!;
    const serverPath = path.posix.join(roots.serverViewRoot,link.relativePath);
    const {value,items} = project(link,serverPath);
    if (!items.length) throw Error("Missing Plex publication item");
    for (const {itemId,identity} of items) {
      const member = members.get(itemId) ?? {paths:[],files:[]};
      member.paths.push([identity,serverPath]);
      member.files.push({id:file.id,path:file.relativePath,size:file.sizeBytes});
      members.set(itemId,member);
    }
    return value;
  });
  const {bindings} = publicationFiles([...members].map(([itemId,{paths,files}]) =>
    ({itemId,identity:JSON.stringify([versionId,paths]),files})));
  return {bindings,paths:links.map(link=>link.relativePath),projection};
}

export function reconcileView(roots:ViewRoots, entries:()=>PublishedViewEntry[], assertActive:()=>void = () => {}) {
  return withPublicationLock(roots.viewRoot, () => {
    assertActive();
    return reconcileLibraryView({...roots,entries:entries(),assertActive,onLinkApplied:assertActive});
  });
}

export function publishProjection<E,T,R>(input: Pick<Publication<T,E>,
  "batch" | "staged" | "assertActive" | "confirm" | "pending" | "promote" | "eligible" | "scan" | "verify" | "seal"> & {
  verification?:Verification;
  grant?:ProjectionGrant<T,R>;
  transaction(commit:()=>T):R;
  handoff?(result:R):Promise<void>;
  current?():readonly string[];
  evidence():{bindings:readonly PublicationBinding[]; value:E; seal?:string};
  submit(value:E, missing:readonly string[]):Promise<unknown>;
  receipts?:NonNullable<Publication<T,E>["publisher"]>["receipts"];
  failure:string;
}) {
  const {current,verification,receipts} = input;
  const activate = (subscribe?:Subscribe) => {
    // Views subscribe before staging. Receipt destinations must be able
    // to retract obsolete bindings before opening a verification window.
    const view = !receipts && subscribe?.();
    return activateVerified<T,R,E>({
      ...input,demand:current && {current},
      bindings() {
        const projection = input.evidence();
        return {...projection,value:structuredClone(projection.value)};
      },
      subscribe:receipts && subscribe ? ()=>subscribe().pending : undefined,
      publisher:{receipts,submit:(missing,value)=>input.submit(value,missing)},
      scan:!view || view.scan ? input.scan : undefined,
      unverified() { throw new Error(input.failure); },
    });
  };
  return verification ? verification<R>(activate) : activate();
}

export function publishToPlex<E>(input:PublicationRequest & {
  media:"movie"|"tv";
  repo:{
    transaction<T>(commit:SyncTransactionCallback<T>):T;
    publications():readonly {target_id:number; version_id:number; expected_revision:number}[];
    clearPublication(target:number,version:number):void;
  };
  members?:Members;
  stage(revision?:number,ids?:number[]):void;
  entries():PublishedViewEntry[];
  evidence():{value:E; bindings:PublicationBinding[]; paths:string[]};
  requestScan(evidence:E):Promise<void>;
  verify(evidence:E):Promise<boolean>;
  failure:string;
  promote(revision:number,verified:readonly string[]):void;
  complete():void;
}) {
  const {media,repo,roots,targetId,versionId,batch,recovery,members} = input;
  const active = input.assertActive ?? (() => {});
  const guard = members?.guard;
  if (batch && recovery) throw new Error("Recovery cannot close an acquisition");
  let revision:number, recheckUnchangedPaths:Set<string>|undefined;
  const reconcile = () => measureView(() => reconcileLibraryView({
    ...roots,entries:input.entries(),assertActive:active,onLinkApplied:active,recheckUnchangedPaths,
  }),input.onReconcile);
  effectPhase("publication:mutex-wait");
  const queued = performance.now();
  return withPublicationLock(roots.viewRoot, async () => {
    recordPublicationPhase(media,"lock_wait",performance.now()-queued);
    effectPhase("publication:stage");
    return publishProjection<E,boolean,boolean>({
      batch,verification:input.verification,assertActive:active,transaction:commit=>repo.transaction(commit),
      grant:{
        members, stage:input.stage,
        pending() {
          const prior = repo.publications().find(row=>row.target_id===targetId);
          return prior && (prior.version_id===versionId ? prior.expected_revision : "other");
        },
        reserve:stage=>recovery ? recovery.stage(stage) : repo.transaction(stage),
        revision:value=>{ revision=value; },
        selected(){ input.complete(); return true; },
        blocked:false, cancelled:true,
        withdrawn:()=>input.onWithdrawn?.(),
        async rollback(){
          effectPhase("publication:rollback");
          recheckUnchangedPaths=undefined;
          await reconcile();
        },
      },
      evidence() {
        const projection = input.evidence();
        recheckUnchangedPaths = new Set(projection.paths);
        return projection;
      },
      submit() {
        effectPhase("publication:reconcile");
        return reconcile();
      },
      async scan(evidence) {
        effectPhase("publication:scan");
        if (input.scan !== false) await measurePublicationPhase(media,"scan_request",()=>input.requestScan(evidence));
      },
      async verify(evidence) {
        effectPhase("publication:verify");
        const verified = await measurePublicationPhase(media,"verify_catalog",()=>input.verify(evidence));
        return !verified && input.pendingIsExpected ? "pending" : verified;
      },
      confirm:guard && !recovery ? async()=>{
        if (!await measurePublicationPhase(media,"verify_roster",()=>guard.verifyRoster()))
          throw new PromotionRejected("Authoritative roster changed before promotion");
      } : undefined,
      async handoff(promoted) {
        if (!promoted) return;
        effectPhase("publication:cleanup");
        await reconcile();
        effectPhase("publication:complete");
      },
      pending:()=>false,
      failure:input.failure,
      promote(verified) {
        if (recovery) {
          if (!recovery.finish()) return false;
        } else {
          effectPhase("publication:promote");
          guard?.validate();
          input.promote(revision,verified);
          active();
          repo.clearPublication(targetId,versionId);
          guard?.onPromote?.();
        }
        input.complete();
        return true;
      },
    });
  });
}
