import path from "node:path";
import { admitSeed, seedMismatch } from "@podible/engine/observation";
import { optimisticRegistrationFits, type OptimisticRegistration } from "./cross-seed-state";
import type { BooksRepo } from "../repo";
import { seedControls } from "./transfer-controls";
import type { FileRecord, Transfer } from "./item-family";
import { reuseCandidate, stageSeedLayout, type materializeReuseLayout } from "./reuse-layout";
import { planContentReuse, type ReusePlan, type ReuseCandidateManifest, type ReuseSourceFile } from "./reuse-plan";
import type { CrossSeedOutcome, CrossSeedPolicy } from "./cross-seed-state";
import { recordIndexerTraffic } from "./indexer-traffic";
import { commitRegistration, observePinnedTransfer } from "./transfer-manager";
import { settleRegistration, withRegistrationLock } from "./torrent-use";
import type { SeedClient, TorrentRef, TorrentSnapshot } from "./torrent-client";

type Observation = Parameters<typeof admitSeed<TorrentSnapshot>>[0];
type Outcome = Awaited<ReturnType<typeof admitSeed>>;
type Layout = {
  downloadRoot:string;
  rootId:string;
  materialize?:typeof materializeReuseLayout;
};

type Intent = Pick<OptimisticRegistration,"ref"|"location"|"plan"|"planId">;
type Rejection = Omit<CrossSeedOutcome,"at"|"kind"> & {kind:"unsupported"|"skipped"|"incompatible"};

export function seedPlan(candidate:ReuseCandidateManifest, sources:ReuseSourceFile[], policy:CrossSeedPolicy) {
  return planContentReuse({candidate,sources,policy:{version:1,minReuseRatio:policy.minimumReuseRatio,
    maxExtraDownloadBytes:policy.maximumExtraBytes}});
}

// A pending add must be reconciled before discovery, including when an
// indexer is offline or the offer can no longer be selected.
export async function executeSeed<R>(input:{
  repo:BooksRepo;
  receipt:Parameters<BooksRepo["crossSeed"]["recordOutcome"]>[0];
  reservationId?:string;
  client:SeedClient;
  item?:{transfer:Transfer; files:FileRecord[]; verify(registration:OptimisticRegistration):Promise<void>; checkCurrent():void};
  active():void;
  watching:boolean;
  validate?(intent:Intent):void;
  offer:{key:string;infoHash:string|null};
  metadata():Promise<Uint8Array|string>;
  metadataFailure?(error:unknown):R;
  refresh?(bytes:Uint8Array):Uint8Array;
  sources(candidate:ReuseCandidateManifest):Promise<ReuseSourceFile[]>;
  storage():Promise<Layout>;
  owns?(hash:string):boolean;
  unavailable(reason:Rejection):R;
  prepare(intent:Intent,wait:number):R | undefined;
  decline?(intent:Intent):R | undefined | Promise<R | undefined>;
  bind(intent:Intent):void;
  layout(saved:OptimisticRegistration):Promise<unknown>;
  sourceBlocked(id:string,torrent?:string):boolean;
  observation(saved:OptimisticRegistration, transferId:string):Pick<Observation,"wait"|"priorPoll"|"limit"|"delay">;
  finish(result:Outcome,record:()=>void):R;
}):Promise<R> {
  const {repo,receipt,client,active} = input;
  const {operationId} = receipt.command;
  const admission = input.reservationId ?? operationId;
  const key = (ref:TorrentRef) => ({clientId:ref.clientId,infoHash:ref.nativeId});
  const claimed = (ref:TorrentRef) =>
    repo.registrations.state(key(ref)).users.some(user=>user.operationId!==admission) ||
    (!!repo.reuseTorrent(ref) && repo.crossSeed.registrationOwner(ref)!==operationId);
  const blocked = (plan:ReusePlan) =>
    repo.releaseHealth.isOfferBlocked({key:input.offer.key,infoHash:plan.candidate.identity.v1 ?? null}) ||
    plan.files.some(({source})=>source && input.sourceBlocked(source.id,source.sourceTorrentId));
  const foreign = "Torrent identity already belongs to another registered operation";
  const ineligible = (hash?:string):Rejection | undefined => {
    if (repo.releaseHealth.isOfferBlocked({key:input.offer.key,infoHash:hash ?? null}))
      return {kind:"skipped",reason:"Candidate is a confirmed nuked release",infoHash:hash};
    if (!hash) return;
    if (input.owns?.(hash)) return {kind:"skipped",reason:"Target already owns this torrent identity",infoHash:hash};
    if (claimed({clientId:client.id,nativeId:hash})) return {kind:"skipped",reason:foreign,infoHash:hash};
  };
  function exact(plan:ReusePlan) {
    if (!input.item) return;
    const used = new Set(plan.bindings.map(binding => binding.sourceId));
    const {files} = input.item;
    if (used.size !== files.length || files.some(file => !used.has(file.id)))
      throw Error("Reuse requires the exact active files");
  }
  function validate(intent:Intent) {
    const transfer = input.item?.transfer;
    if (transfer && (intent.ref.clientId!==transfer.clientId || intent.ref.nativeId!==transfer.nativeId))
      throw Error("Seed registration changed");
    exact(intent.plan);
    input.validate?.(intent);
  }
  const bind = (intent:Intent) => {
    input.bind(intent);
    repo.crossSeed.recordOptimistic(operationId,intent);
  };
  active();
  const pending = repo.crossSeed.pendingAdd(operationId);
  if (pending) {
    validate(pending);
    const {ref,location,plan} = pending;
    if (ref.clientId !== client.id) throw Error("Pending seed changed identity");
    await withRegistrationLock(key(ref),async () => {
      const seen = await observePinnedTransfer(client,ref,location,active);
      active();
      if (seen !== "absent" && seen.sizeBytes !== plan.summary.totalBytes) throw Error("Pending seed changed size");
      settleRegistration(repo,key(ref),seen === "absent" ? null : seen.ref,{
        operationId:admission,
        bind:() => bind(pending),
        acknowledge() {
          if (seen !== "absent") return;
          if (repo.reuseTorrent(ref)) throw Error("Reserved torrent missing from client");
          repo.crossSeed.clearAdd(operationId);
        },
      });
    });
  }
  let saved = repo.crossSeed.optimisticRegistration(operationId);
  if (saved) validate(saved);
  else {
    if (input.watching) throw Error("Missing seed registration");
    const advertised = input.offer.infoHash && /^[a-f0-9]{40}$/i.test(input.offer.infoHash) ? input.offer.infoHash.toLowerCase() : undefined;
    const caps = client.capabilities;
    const early = ineligible(advertised);
    if (early || !caps.pausedAdd || !caps.derivedLayouts || !caps.metainfoVersions.includes(1)) {
      recordIndexerTraffic(repo,"reuse","metainfo_prefiltered");
      return input.unavailable(early ?? {kind:"unsupported",reason:"Client cannot safely add this paused derived v1 layout"});
    }
    let encoded;
    try { encoded = await input.metadata(); }
    catch (error) {
      if (input.metadataFailure) return input.metadataFailure(error);
      throw error;
    }
    active();
    const bytes = typeof encoded === "string" ? Buffer.from(encoded,"base64") : encoded;
    const candidate = reuseCandidate(bytes,advertised);
    const hash = candidate.identity.v1;
    if (!hash) throw Error("Missing v1 torrent identity");
    const identity = {clientId:client.id,nativeId:hash};
    if (input.item && (input.item.transfer.clientId!==client.id || input.item.transfer.nativeId!==hash)) throw Error("Seed registration changed");
    const rejected = ineligible(hash);
    if (rejected) return input.unavailable(rejected);
    const plan = seedPlan(candidate,await input.sources(candidate),receipt.command.policy);
    active();
    exact(plan);
    if (blocked(plan)) return input.unavailable({kind:"skipped",reason:"Reuse source was confirmed nuked after planning"});
    if (plan.status==="rejected" || !plan.summary.likelyReuseBytes)
      return input.unavailable({kind:"skipped",reason:plan.reasons.join("; ") || "No reusable registered files"});
    if (!caps.optimisticSeeding || !caps.readOnlySeeding || !client.resumeSeedOnly)
      return input.unavailable({kind:"unsupported",reason:"Optimistic reuse requires persistent no-download protection"});
    if (repo.crossSeed.isIncompatible(hash,plan.id))
      return input.unavailable({kind:"incompatible",reason:"This candidate and source layout previously failed a client piece check",planId:plan.id});
    const layout = await input.storage();
    active();
    const staged = await stageSeedLayout(plan,layout.downloadRoot,client.id,active,layout.materialize);
    if (staged.kind !== "ready") return input.unavailable(staged);
    const location = {rootId:layout.rootId,relativePath:path.relative(layout.downloadRoot,staged.dataPath)};
    const intent = {ref:identity,location,planId:plan.id,plan};
    if (!optimisticRegistrationFits(intent))
      return input.unavailable({kind:"unsupported",reason:"Reuse plan exceeds the 32 MiB ownership record limit"});
    const wait = input.prepare(intent,staged.wait);
    if (wait !== undefined) return wait;
    const stopped = await withRegistrationLock(key(identity),async () => {
      active();
      if (claimed(identity)) return input.unavailable({kind:"skipped",reason:foreign,infoHash:hash});
      if (repo.crossSeed.isIncompatible(hash,plan.id) || blocked(plan)) throw Error("Optimistic reuse source is no longer eligible");
      if (repo.reuseTorrent(identity)) throw Error("Missing seed registration");
      const declined = await input.decline?.(intent);
      active();
      if (declined !== undefined) return declined;
      await commitRegistration(repo,{
        identity,operationId:admission,prior:"fresh",assertActive:active,client,mode:"seed-only",location,
        pin:() => repo.crossSeed.prepareAdd(operationId,intent),metainfo:()=>input.refresh?.(bytes) ?? bytes,
        bind:() => bind(intent),
      });
    });
    if (stopped !== undefined) return stopped;
    saved = repo.crossSeed.optimisticRegistration(operationId);
    if (!saved || saved.planId !== intent.planId || saved.ref.clientId !== identity.clientId ||
        saved.ref.nativeId !== identity.nativeId || saved.location.relativePath !== location.relativePath ||
        saved.location.rootId !== location.rootId) throw Error("Seed registration changed");
  }
  const {ref:identity,plan} = saved;
  const item = input.item && {...input.item,verify:() => input.item!.verify(saved)};
  if (saved.status !== "monitoring") {
    const outcome = repo.crossSeed.seedReceipt(operationId)?.outcome;
    if (outcome?.kind !== "incompatible" || outcome.planId !== saved.planId || outcome.infoHash !== identity.nativeId ||
        outcome.torrentId !== saved.torrentId || !repo.crossSeed.isIncompatible(identity.nativeId,saved.planId))
      throw Error("Seed removal evidence changed");
    if (saved.status === "removing") {
      const layout = () => input.layout(saved);
      await layout();
      await withRegistrationLock(key(identity), () =>
        seedControls(client,repo.crossSeed,saved,active,layout,() => blocked(plan),item).reconcileMismatch());
      active();
      if (repo.crossSeed.optimisticRegistration(operationId)?.status !== "removed") throw Error("Seed removal is pending");
    }
    return input.finish(seedMismatch,active);
  }
  const torrent = repo.reuseTorrent(identity);
  if (identity.clientId !== client.id || plan.candidate.identity.v1 !== identity.nativeId ||
      !torrent || saved.torrentId !== torrent.id || (input.item && torrent.transfer_id !== input.item.transfer.id) ||
      repo.crossSeed.registrationOwner(identity) !== operationId || saved.planId !== plan.id)
    throw Error("Seed registration changed");
  const layout = () => input.layout(saved);
  await layout();
  const controls = seedControls(client,repo.crossSeed,saved,active,layout,() => blocked(plan),item);
  const result = await admitSeed({...input.observation(saved,torrent.transfer_id),...controls});
  active();
  return input.finish(result,() => {
    active();
    const size = plan.summary.totalBytes;
    repo.crossSeed.recordOutcome(receipt,{
      ...result,at:new Date().toISOString(),infoHash:identity.nativeId,torrentId:torrent.id,
      planId:plan.id,verification:"assumed",
      ...(result.kind === "seeding" && {totalBytes:size,reusedBytes:size,downloadedBytes:0}),
    },plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
  });
}
