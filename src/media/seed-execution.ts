import path from "node:path";
import { z } from "zod";
import { ReconciledRejection, type RejectedRelease } from "@podible/engine/acquisition";
import { admitSeed, seedMismatch } from "@podible/engine/observation";
import type { WorkerContext } from "../worker/context";
import type { AcquisitionWaits } from "../worker/transfer-wait";
import type { Transfer } from "./item-family";
import { formatJobs } from "./formats";
import { configuredClient, configuration, storageRoots, qualifySeed, type ExactInventory } from "./cross-seed";
import { seedBlocked } from "./reuse-policy";
import { crossSeedOffer, assertCrossSeedDemand } from "./seed-queue";
import { optimisticRegistrationFits, isBookCrossSeedScope, type OptimisticRegistration,
  type CrossSeedCommand, type CrossSeedReceipt, type SelectedSeedReceipt, type CrossSeedOutcome } from "./cross-seed-state";
import { cachedReleaseMetainfo, MetainfoHttpError } from "./offers";
import { retrieveRelease } from "./release-retrieval";
import { MetainfoHold } from "./metainfo-client";
import { ReuseStepFailure } from "./reuse-failure";
import { validateSeedLayout, verifySeedLayout } from "./seed-layout-evidence";
import { assertVideoStorage } from "./video-storage";
import { captureReuseRoot, reuseCandidate, stageSeedLayout } from "./reuse-layout";
import { reuseDigest, type ReusePlan } from "./reuse-plan";
import { seedControls } from "./transfer-controls";
import type { TorrentClient, TorrentRef } from "./torrent-client";
import { recordIndexerTraffic } from "./indexer-traffic";
import { commitRegistration, observePinnedTransfer } from "./transfer-manager";
import { settleRegistration, withRegistrationLock } from "./torrent-use";

type Intent = Pick<OptimisticRegistration,"ref"|"location"|"plan"|"planId">;
type Rejection = Omit<CrossSeedOutcome,"at"|"kind"> & {kind:"unsupported"|"skipped"|"incompatible"};

const continuation = z.object({
  v: z.literal(1), config: z.string(), offer: z.string(), client: z.string(),
  attempted: z.boolean().optional(), holds: z.number().int().min(0).max(3).optional(),
  layout: z.string().nullable(),
}).strict();
type Cursor = z.infer<typeof continuation>;
type Waits = Pick<AcquisitionWaits,"deferProvider"|"deferRegistration"|"resumeGroup"|"group">;
type SeedRequest = {receipt:CrossSeedReceipt;stage:string;state:unknown} | {
  receipt:SelectedSeedReceipt; item:ExactInventory & {transfer:Transfer};
  active():void; client:TorrentClient; metadata():Promise<Uint8Array>; bind():void;
  decline():Promise<RejectedRelease|undefined>; commit(write:()=>void):void;
  checkpoint:{v:number;rankingId:string}; watching:boolean;
};

function supplied(ctx:WorkerContext,command:CrossSeedCommand,waits:Waits,resume?:Cursor) {
  const {repo,crossSeedAdapters:adapters} = ctx, {scope} = command;
  const services = scope.media === "movie" ? ctx.movieServices : scope.media === "tv" ? ctx.tvServices : undefined;
  const offer = crossSeedOffer(repo,command);
  return {
    offer, client:adapters?.client?.(scope) ?? services?.client ?? configuredClient(ctx.getSettings(),scope),
    metadata:() => retrieveRelease(offer, () => crossSeedOffer(repo,command),
      current => adapters?.fetchMetainfo?.(current) ?? services?.fetchMetainfo(current,"reuse") ??
        cachedReleaseMetainfo(repo,current,"reuse")),
    refresh:(bytes:Uint8Array) => repo.trackerAnnounces.currentMetainfo(crossSeedOffer(repo,command).provider,bytes),
    metadataFailure(error:unknown,cursor:Cursor):never {
      const holds = resume?.holds ?? 0, attempted = resume?.attempted ?? !!resume;
      if (error instanceof MetainfoHold) {
        if (holds >= 3 || resume?.layout) throw error;
        return waits.deferProvider(error.retryAfterMs,{ ...cursor, attempted, holds: holds + 1 });
      }
      if (!(error instanceof MetainfoHttpError) || error.status !== 429 || attempted)
        return ReuseStepFailure.fail("metainfo",error);
      return waits.deferProvider(error.retryAfterMs,{ ...cursor, holds, attempted: true });
    },
  };
}

export async function executeSeed(request:SeedRequest & {ctx:WorkerContext;waits:Waits}):Promise<RejectedRelease|"done"> {
  const {ctx,waits} = request;
  const {repo,assertOperationActive:guard,crossSeedAdapters:adapters} = ctx;
  if (!guard) throw Error("Missing application ownership");
  const {receipt} = request, {operationId} = receipt.command;
  const selected = "item" in request ? request : undefined;
  const command = "item" in request ? undefined : request.receipt.command;
  const settings = ctx.getSettings();
  let resume:Cursor|undefined;
  if ("state" in request) {
    if (receipt.outcome) return "done";
    if (request.state !== null) resume = continuation.parse(request.state);
    if (request.stage === "observe-transfer" ? !resume?.layout : request.stage !== (resume?.layout ? "register" : "plan"))
      throw Error("Invalid seed continuation");
  }
  const watching = "item" in request ? request.watching : request.stage === "observe-transfer";
  const expected = command ? configuration(settings,command.scope) : "";
  const active = () => {
    guard();
    selected?.active();
    if (!command) return;
    assertCrossSeedDemand(repo,command.scope);
    if (configuration(ctx.getSettings(),command.scope) !== expected) throw Error("Reuse configuration changed");
  };
  active();
  const provider = "item" in request ? {
    client:request.client,offer:{key:request.receipt.offerKey,infoHash:request.receipt.advertisedHash},
    metadata:request.metadata,refresh:undefined,metadataFailure:undefined,
  } : supplied(ctx,request.receipt.command,waits,resume);
  const {offer} = provider, client = await provider.client;
  const cursor:Cursor = {v:1,config:expected,client:client.id,offer:reuseDigest([offer.key,receipt.commandHash]),layout:null};
  if (resume && (cursor.config !== resume.config || cursor.client !== resume.client || cursor.offer !== resume.offer))
    throw Error("Seed configuration or offer changed");
  const signatureOf = ({ref,location,planId}:Pick<OptimisticRegistration,"ref"|"location"|"planId">) =>
    reuseDigest([ref.clientId,ref.nativeId,location.rootId,location.relativePath,planId]);
  const checkpoint = (layout:string) => selected?.checkpoint ?? {...cursor,layout};
  const item = selected?.item;
  const unavailable = (outcome:Rejection) => {
    active();
    if (selected) throw Error(outcome.reason);
    repo.crossSeed.recordOutcome(receipt,{...outcome,at:new Date().toISOString()},[]);
    return "done" as const;
  };
  const admission = selected?.receipt.command.acquisitionId ?? operationId;
  const key = (ref:TorrentRef) => ({clientId:ref.clientId,infoHash:ref.nativeId});
  const claimed = (ref:TorrentRef) =>
    repo.registrations.state(key(ref)).users.some(user=>user.operationId!==admission) ||
    (!!repo.reuseTorrent(ref) && repo.crossSeed.registrationOwner(ref)!==operationId);
  const blocked = (plan:ReusePlan) => seedBlocked(repo,!!command,offer.key,plan);
  const foreign = "Torrent identity already belongs to another registered operation";
  const ineligible = (hash?:string):Rejection | undefined => {
    if (repo.releaseHealth.isOfferBlocked({key:offer.key,infoHash:hash ?? null}))
      return {kind:"skipped",reason:"Candidate is a confirmed nuked release",infoHash:hash};
    if (!hash) return;
    if (command && repo.crossSeed.owns(command.scope,client.id,hash)) return {kind:"skipped",reason:"Target already owns this torrent identity",infoHash:hash};
    if (claimed({clientId:client.id,nativeId:hash})) return {kind:"skipped",reason:foreign,infoHash:hash};
  };
  function exact(plan:ReusePlan) {
    if (!item) return;
    const used = new Set(plan.bindings.map(binding => binding.sourceId));
    const {files} = item;
    if (used.size !== files.length || files.some(file => !used.has(file.id)))
      throw Error("Reuse requires the exact active files");
  }
  function validate(intent:Intent) {
    const transfer = item?.transfer;
    if (transfer && (intent.ref.clientId!==transfer.clientId || intent.ref.nativeId!==transfer.nativeId))
      throw Error("Seed registration changed");
    exact(intent.plan);
    if (command && resume?.layout !== signatureOf(intent)) throw Error("Seed registration no longer matches its intent");
  }
  const bind = (intent:Intent) => {
    if ("item" in request) request.bind();
    else if (!repo.reuseTorrent(intent.ref))
      repo.reserveReuseTorrent(intent.ref,intent.location,offer.key,request.receipt.command.scope,operationId);
    repo.crossSeed.recordOptimistic(operationId,intent);
  };
  active();
  const pending = repo.crossSeed.pendingAdd(operationId);
  if (pending) {
    validate(pending);
    const {ref,location,plan} = pending;
    if (ref.clientId !== client.id) throw Error("Pending seed changed identity");
    await withRegistrationLock(key(ref),async () => {
      const seen = await observePinnedTransfer(client,ref,location,active,plan.candidate.files);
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
    if (watching) throw Error("Missing seed registration");
    const advertised = offer.infoHash && /^[a-f0-9]{40}$/i.test(offer.infoHash) ? offer.infoHash.toLowerCase() : undefined;
    const caps = client.capabilities;
    const early = ineligible(advertised);
    if (early || !caps.pausedAdd || !caps.derivedLayouts || !caps.metainfoVersions.includes(1)) {
      recordIndexerTraffic(repo,"reuse","metainfo_prefiltered");
      return unavailable(early ?? {kind:"unsupported",reason:"Client cannot safely add this paused derived v1 layout"});
    }
    let encoded;
    try { encoded = await provider.metadata(); }
    catch (error) {
      if (provider.metadataFailure) return provider.metadataFailure(error,cursor);
      throw error;
    }
    active();
    const bytes = typeof encoded === "string" ? Buffer.from(encoded,"base64") : encoded;
    const candidate = reuseCandidate(bytes,advertised);
    const hash = candidate.identity.v1;
    if (!hash) throw Error("Missing v1 torrent identity");
    const identity = {clientId:client.id,nativeId:hash};
    if (item && (item.transfer.clientId!==client.id || item.transfer.nativeId!==hash)) throw Error("Seed registration changed");
    const rejected = ineligible(hash);
    if (rejected) return unavailable(rejected);
    const plan = await qualifySeed(repo,settings,"item" in request ? request.item : request.receipt.command,candidate,receipt.command.policy,ctx);
    active();
    exact(plan);
    if (blocked(plan)) return unavailable({kind:"skipped",reason:"Reuse source was confirmed nuked after planning"});
    if (plan.status==="rejected" || !plan.summary.likelyReuseBytes)
      return unavailable({kind:"skipped",reason:plan.reasons.join("; ") || "No reusable registered files"});
    if (!caps.optimisticSeeding || !caps.readOnlySeeding || !client.resumeSeedOnly)
      return unavailable({kind:"unsupported",reason:"Optimistic reuse requires persistent no-download protection"});
    if (repo.crossSeed.isIncompatible(hash,plan.id))
      return unavailable({kind:"incompatible",reason:"This candidate and source layout previously failed a client piece check",planId:plan.id});
    const {downloadRoot,contentRoot} = "item" in request ? request.item.storage : await storageRoots(settings,request.receipt.command.scope);
    active();
    if (command && !isBookCrossSeedScope(command.scope)) await assertVideoStorage(repo,contentRoot);
    else await captureReuseRoot({rootPath:contentRoot,markerName:".podible-content.json"});
    active();
    const staged = await stageSeedLayout(plan,downloadRoot,client.id,active,adapters?.materialize);
    if (staged.kind !== "ready") return unavailable(staged);
    const location = {rootId:command ? formatJobs[command.scope.media].rootId : 'items',relativePath:path.relative(downloadRoot,staged.dataPath)};
    const intent = {ref:identity,location,planId:plan.id,plan};
    if (!optimisticRegistrationFits(intent))
      return unavailable({kind:"unsupported",reason:"Reuse plan exceeds the 32 MiB ownership record limit"});
    const signature = signatureOf(intent);
    if (resume?.layout && resume.layout !== signature) throw Error("Seed identity or layout changed before registration");
    if ((command && !resume?.layout) || staged.wait > 0) waits.deferRegistration(Math.max(0,staged.wait),checkpoint(signature));
    const stopped = await withRegistrationLock(key(identity),async () => {
      active();
      if (claimed(identity)) return unavailable({kind:"skipped",reason:foreign,infoHash:hash});
      if (repo.crossSeed.isIncompatible(hash,plan.id) || blocked(plan)) throw Error("Optimistic reuse source is no longer eligible");
      if (repo.reuseTorrent(identity)) throw Error("Missing seed registration");
      const declined = await selected?.decline();
      active();
      if (declined !== undefined) return declined;
      await commitRegistration(repo,{
        identity,operationId:admission,prior:"fresh",assertActive:active,client,mode:"seed-only",location,
        pin:() => repo.crossSeed.prepareAdd(operationId,intent),metainfo:()=>provider.refresh?.(bytes) ?? bytes,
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
  const layout = () => item ? verifySeedLayout(ctx,saved,"items",item.storage.downloadRoot) : validateSeedLayout(ctx,saved);
  const refused = (reason:string) => selected
    ? new ReconciledRejection("reuse",offer.key,selected.item.transfer.nativeId,"bound",reason) : "done" as const;
  if (saved.status !== "monitoring") {
    const outcome = repo.crossSeed.seedReceipt(operationId)?.outcome;
    if (outcome?.kind !== "incompatible" || outcome.planId !== saved.planId || outcome.infoHash !== identity.nativeId ||
        outcome.torrentId !== saved.torrentId || !repo.crossSeed.isIncompatible(identity.nativeId,saved.planId))
      throw Error("Seed removal evidence changed");
    if (saved.status === "removing") {
      await layout();
      await withRegistrationLock(key(identity), () =>
        seedControls(client,repo.crossSeed,saved,active,layout,() => blocked(plan),item).reconcileMismatch());
      active();
      if (repo.crossSeed.optimisticRegistration(operationId)?.status !== "removed") throw Error("Seed removal is pending");
    }
    active();
    return refused(seedMismatch.reason);
  }
  const torrent = repo.reuseTorrent(identity);
  if (identity.clientId !== client.id || plan.candidate.identity.v1 !== identity.nativeId ||
      !torrent || saved.torrentId !== torrent.id || (item && torrent.transfer_id !== item.transfer.id) ||
      repo.crossSeed.registrationOwner(identity) !== operationId || saved.planId !== plan.id)
    throw Error("Seed registration changed");
  await layout();
  const controls = seedControls(client,repo.crossSeed,saved,active,layout,() => blocked(plan),item);
  const group = [{...saved.ref,id:torrent.transfer_id}];
  if (watching && command) waits.resumeGroup(group);
  const result = await admitSeed({...controls,wait:waits.group(group,checkpoint(signatureOf(saved))),
    delay:adapters?.pollMs,limit:adapters?.maxPolls});
  active();
  const record = () => {
    active();
    const size = plan.summary.totalBytes;
    repo.crossSeed.recordOutcome(receipt,{
      ...result,at:new Date().toISOString(),infoHash:identity.nativeId,torrentId:torrent.id,
      planId:plan.id,verification:"assumed",
      ...(result.kind === "seeding" && {totalBytes:size,reusedBytes:size,downloadedBytes:0}),
    },plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
  };
  if (selected && result.kind === "seeding") selected.commit(() => {
    selected.item.checkCurrent();
    repo.releaseHealth.assertEligible(offer.key,selected.item.transfer.nativeId);
    record();
  });
  else record();
  return result.kind === "seeding" ? "done" : refused(result.reason);
}
