import { isVideoExtension } from "@podible/video/containers";
import { reconcileLibraryView, type PublishedViewEntry } from "./library-view";
import { activateVerified, PublicationDemandChanged, exactCoverage, reconcileBatch, type Publication, type PublicationBatch, type PublicationBinding } from "@podible/engine/activation";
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

type Stage = () => number | { selected: readonly string[] };
export type PublicationRecovery = {
  stage(action: Stage): ReturnType<Stage> | false;
  finish(): boolean;
};

export class PromotionRejected extends Error {}
export type PublicationGuard = {
  expectedRevision: number;
  validate(): void;
  verifyRoster(): Promise<boolean>;
  onPromote?(): void;
};

export type ViewRoots = { contentRoot:string; viewRoot:string; serverViewRoot:string };
export type PublicationRequest = {
  targetId:number; versionId:number; roots:ViewRoots;
  batch?:PublicationBatch; recovery?:PublicationRecovery;
  assertActive?():void; scan?:boolean; pendingIsExpected?:boolean; onReconcile?(ms:number):void;
};

export function contentFile(root:string, file:string) {
  const extension = path.extname(file).toLowerCase();
  if (!isVideoExtension(extension)) throw new Error("Unsupported video container");
  const contentPath = path.resolve(root,file);
  if (!contentPath.startsWith(path.resolve(root) + path.sep)) throw new Error("Content file escapes root");
  return {extension,contentPath};
}

export function reconcileView(roots:ViewRoots, entries:()=>PublishedViewEntry[], assertActive:()=>void = () => {}) {
  return withPublicationLock(roots.viewRoot, () => {
    assertActive();
    return reconcileLibraryView({...roots,entries:entries(),assertActive,onLinkApplied:assertActive});
  });
}

// Read live bindings on every fence check, but submit, scan and verify the
// same evidence. Re-reading a projection must never replace an in-flight proof.
export function publishProjection<E,T,R>(input: Pick<Publication<T>,
  "batch" | "staged" | "assertActive" | "confirm" | "subscribe" | "pending" | "promote"> & {
  transaction(commit:()=>T):R;
  current?():readonly string[];
  evidence():{bindings:readonly PublicationBinding[]; value:E};
  eligible?(value:E):void;
  submit(value:E, missing:readonly string[]):Promise<unknown>;
  receipts?:NonNullable<Publication<T>["publisher"]>["receipts"];
  scan?(value:E):Promise<void>;
  verify(value:E):ReturnType<Publication<T>["verify"]>;
  failure:string;
}) {
  let proof:{value:E} | undefined;
  function evidence() {
    if (!proof) throw new Error("Missing publication evidence");
    return proof.value;
  }
  const {batch,staged,assertActive,current,transaction,confirm,subscribe,pending,promote} = input;
  return activateVerified<T,R>({
    batch,staged,assertActive,transaction,confirm,subscribe,pending,promote,
    demand:current && {current},
    bindings() {
      const projection = input.evidence();
      proof ??= projection;
      return projection.bindings;
    },
    eligible:input.eligible && (() => input.eligible!(evidence())),
    publisher:{receipts:input.receipts,submit:missing => input.submit(evidence(),missing)},
    scan:input.scan && (() => input.scan!(evidence())),
    verify:() => input.verify(evidence()),
    unverified() { throw new Error(input.failure); },
  });
}

// A single item stages as a unit. A version spanning several independently
// requested items may narrow before submission; an approved whole set may not.
type Members = {
  wanted?():number[]|undefined;
  guard?:PublicationGuard;
  revision():number;
  complete():number[];
  selected():number[];
  staged():number[];
  abort():void;
  rescan():Promise<void>;
  key(id:number):string;
};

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
  promote(revision:number):void;
  complete():void;
}) {
  const {media,repo,roots,targetId,versionId,batch,recovery,members} = input;
  const active = input.assertActive ?? (() => {});
  const {guard,wanted} = members ?? {};
  if (batch && recovery) throw new Error("Recovery cannot close an acquisition");
  const pending = () => repo.publications().find(row => row.target_id === targetId);
  let original:number[]|undefined, recheckUnchangedPaths:Set<string>|undefined;
  let fenceFailed = false;
  function transaction<T>(commit:SyncTransactionCallback<T>) {
    try { return repo.transaction(() => {active(); return commit();}); }
    catch (error) { fenceFailed = true; throw error; }
  }
  const reconcile = () => measureView(() => reconcileLibraryView({
    ...roots,entries:input.entries(),assertActive:active,onLinkApplied:active,recheckUnchangedPaths,
  }),input.onReconcile);

  const stage:Stage = () => {
    active();
    const prior = pending();
    if (members && (guard || wanted)) {
      const selected = members.selected();
      const promoted = guard ? members.revision() === guard.expectedRevision+1 &&
        members.complete().every(id => selected.includes(id)) : !prior;
      if (selected.length && promoted) {
        const result = {selected:selected.map(members.key)};
        if (batch) reconcileBatch(batch,result);
        input.complete();
        return result;
      }
      if (prior?.version_id === versionId) original = members.staged();
      guard?.validate();
      const ids = guard ? undefined : wanted?.();
      if (ids && !ids.length) throw new PublicationDemandChanged();
      if (ids && original && !exactCoverage(original,ids)) {
        if (selected.length) throw new Error("Cannot restage a selected version");
        members.abort();
      }
      input.stage(guard?.expectedRevision,ids);
    } else input.stage();
    if (members) {
      const staged = members.staged();
      if (guard && !exactCoverage(staged,members.complete()))
        throw new PromotionRejected("Season promotion requires the entire staged pack");
      original = staged;
    }
    const row = pending();
    if (row?.version_id !== versionId) throw new Error("Missing staged publication");
    return row.expected_revision;
  };
  effectPhase("publication:mutex-wait");
  const queued = performance.now();
  return withPublicationLock(roots.viewRoot, async () => {
    recordPublicationPhase(media,"lock_wait",performance.now()-queued);
    try {
      effectPhase("publication:stage");
      const revision = recovery ? recovery.stage(stage) : transaction(stage);
      if (revision === false) return false;
      if (typeof revision === "number") {
        const staged = original && members && original.map(members.key);
        const promoted = await publishProjection<E,boolean,boolean>({
          batch,assertActive:active,transaction,
          staged: staged && {items:staged,label:"episodes"},
          current: staged && members && wanted && !guard && !recovery
            ? () => wanted()?.map(members.key) ?? staged : undefined,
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
          confirm: guard && !recovery ? async () => {
            try {
              if (!await measurePublicationPhase(media,"verify_roster",()=>guard.verifyRoster()))
                throw new PromotionRejected("Authoritative roster changed before promotion");
            } catch (error) { fenceFailed = true; throw error; }
          } : undefined,
          pending:()=>false,
          failure:input.failure,
          promote() {
            if (recovery) {
              if (!recovery.finish()) return false;
            } else {
              effectPhase("publication:promote");
              guard?.validate();
              input.promote(guard?.expectedRevision ?? revision);
              active();
              repo.clearPublication(targetId,versionId);
              guard?.onPromote?.();
            }
            input.complete();
            return true;
          },
        });
        if (!promoted) return false;
      }
    } catch (error) {
      if (members && (guard || wanted) && fenceFailed) {
        effectPhase("publication:rollback");
        repo.transaction(() => {
          active();
          if (original && pending()?.version_id === versionId && !members.selected().length &&
              exactCoverage(original,members.staged())) members.abort();
        });
        recheckUnchangedPaths = undefined;
        await reconcile();
        await members.rescan();
      }
      throw error;
    }
    effectPhase("publication:cleanup");
    active();
    await reconcile();
    active();
    effectPhase("publication:complete");
    return true;
  });
}
