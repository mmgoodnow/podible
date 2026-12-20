import type { Access } from "../runtime/store-ports";
import path from "node:path";
import { z } from "zod";
import { approvedOffers, inventory, checkRetained } from "./reuse-items";
import { admitSeed, assertReadable } from "@podible/engine/observation";
import type { Lease } from "@podible/application/capabilities";
import type { Settings } from "../runtime/capabilities";
import type { ObservationWait } from "@podible/engine/observation";
import type { TorrentClient } from "./torrent-client";
import type { MetainfoFetcher } from "./offers";
import type { ItemServices } from "./item-family";
import type { CrossSeedAdapters } from "./cross-seed";
import { inspectIfPresent } from "./torrent-client";
import { formatJobs } from "@podible/application/formats";
import { configuredClient, configuration, storageRoots, qualifySeed } from "./cross-seed";
import { seedBlocked } from "./reuse-policy";
import { crossSeedOffer, assertCrossSeedDemand } from "./seed-queue";
import { optimisticRegistrationFits, isBookCrossSeedScope, type OptimisticRegistration,
  type CrossSeedCommand, type SeedReceipt, type CrossSeedOutcome } from "./cross-seed-state";
import { cachedReleaseMetainfo, MetainfoHttpError } from "./offers";
import { MetainfoHold } from "./metainfo-client";
import { ReuseStepFailure } from "./reuse-failure";
import { validateSeedLayout, verifySeedLayout } from "./seed-layout-evidence";
import { assertVideoStorage } from "./video-storage";
import { captureReuseRoot, reuseCandidate, stageSeedLayout } from "./reuse-layout";
import { reuseDigest } from "@podible/application/reuse-digest";
import { type ReusePlan } from "./reuse-plan";
import { seedControls } from "./transfer-controls";
import type { TorrentRef } from "./torrent-client";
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
type VideoProvider = {client:TorrentClient; fetchMetainfo:MetainfoFetcher};
type SeedExecution = Parameters<typeof qualifySeed>[0] & Parameters<typeof checkRetained>[0] &
  Parameters<typeof cachedReleaseMetainfo>[0] & Access<
    "trackerAnnounces" | "registrations" | "reuseTorrent" | "reserveReuseTorrent"
  >;

type SeedContext = { readonly repo: SeedExecution } & Settings & Lease & {
  crossSeedAdapters?:CrossSeedAdapters;
  itemServices?:ItemServices;
  movieServices?:VideoProvider;
  tvServices?:VideoProvider;
};
type SeedProgress = {
  deferProvider(delay:number,state:Cursor):never;
  deferRegistration(delay:number,state:Cursor):never;
  registration(state:Cursor):void;
  observe(transfer:TorrentRef & {id:string},state:Cursor):ObservationWait;
};
function catalogProvider(ctx:SeedContext,command:CrossSeedCommand,key:string) {
  const {repo,crossSeedAdapters:adapters} = ctx, {scope} = command;
  const services = scope.media === "movie" ? ctx.movieServices : scope.media === "tv" ? ctx.tvServices : undefined;
  const retained = () => {
    const offer = crossSeedOffer(repo,command);
    if (offer.key!==key) throw Error("Release changed identity");
    return offer;
  };
  return {
    client:adapters?.client?.(scope) ?? services?.client ?? configuredClient(ctx.getSettings(),scope),
    metadata() {
      const current = retained();
      return adapters?.fetchMetainfo?.(current) ?? services?.fetchMetainfo(current,"reuse") ??
        cachedReleaseMetainfo(repo,current,"reuse");
    },
    refresh:(bytes:Uint8Array) => repo.trackerAnnounces.currentMetainfo(retained().provider,bytes),
  };
}

export async function executeSeed({ctx,progress,receipt,stage,state}:{
  ctx:SeedContext;progress:SeedProgress;
  receipt:SeedReceipt;stage:string;state:unknown;
}) {
  const {repo,assertOperationActive:guard,crossSeedAdapters:adapters,itemServices:services} = ctx;
  if (!guard) throw Error("Missing application ownership");
  const {operationId} = receipt.command;
  const command = "scope" in receipt.command ? receipt.command : undefined;
  const pin = "offer" in receipt.command ? receipt.command : undefined;
  const settling = stage==="settle-add", watching = stage==="observe-transfer";
  if (receipt.outcome && receipt.outcome.kind!=="incompatible") return;
  const settings = ctx.getSettings();
  const resume = state===null ? undefined : continuation.parse(state);
  if (watching || settling ? !resume?.layout : stage !== (resume?.layout ? "register" : "plan"))
    throw Error("Invalid seed continuation");
  const configurationId = () => command ? configuration(ctx.getSettings(),command.scope) : reuseDigest(services?.storage);
  const expected = configurationId();
  const owned = () => {
    guard();
    if (configurationId()!==expected) throw Error("Reuse configuration changed");
  };
  const active = () => {
    owned();
    if (command) assertCrossSeedDemand(repo,command.scope);
    if (!pin) return;
    const current = inventory(repo,services!,pin.grant);
    if (!Bun.deepEquals(current.grant,pin.grant,true)) throw Error("Changed seed inventory");
    return current;
  };
  if (pin && (!services || services.client.id!==pin.offer.transfer.clientId)) throw Error("Foreign seed client");
  owned();
  const pending = repo.crossSeed.pendingAdd(operationId);
  const offer = receipt.offerKey ? {key:receipt.offerKey,infoHash:receipt.advertisedHash} : crossSeedOffer(repo,command!);
  const provider = command ? catalogProvider(ctx,command,offer.key) : {
    client:services!.client,metadata:()=>services!.metainfo(pin!.offer),refresh:undefined,
  };
  const client = await provider.client;
  const cursor:Cursor = {v:1,config:expected,client:client.id,offer:reuseDigest([offer.key,receipt.commandHash]),layout:null};
  if (resume && (cursor.config !== resume.config || cursor.client !== resume.client || cursor.offer !== resume.offer))
    throw Error("Seed configuration or offer changed");
  const signatureOf = ({ref,location,planId}:Pick<OptimisticRegistration,"ref"|"location"|"planId">) =>
    reuseDigest([ref.clientId,ref.nativeId,location.rootId,location.relativePath,planId]);
  const checkpoint = (layout:string) => ({...cursor,layout});
  const unavailable = (outcome:Rejection) => {
    active();
    repo.crossSeed.recordOutcome(receipt,{...outcome,at:new Date().toISOString()},[]);
    return "done" as const;
  };
  const key = (ref:TorrentRef) => ({clientId:ref.clientId,infoHash:ref.nativeId});
  const claimed = (ref:TorrentRef) =>
    repo.registrations.state(key(ref)).users.some(user=>user.operationId!==operationId) ||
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
    const transfer = pin?.offer.transfer;
    if (transfer && (intent.ref.clientId!==transfer.clientId || intent.ref.nativeId!==transfer.nativeId))
      throw Error("Seed registration changed");
    if (resume?.layout !== signatureOf(intent)) throw Error("Seed registration no longer matches its intent");
  }
  const bind = (intent:Intent) => {
    if (!repo.reuseTorrent(intent.ref))
      repo.reserveReuseTorrent(intent.ref,intent.location,offer.key,command?.scope ?? pin!.offer,operationId);
    repo.crossSeed.recordOptimistic(operationId,intent);
  };
  owned();
  if (pending) {
    validate(pending);
    const {ref,location,plan} = pending;
    if (ref.clientId !== client.id) throw Error("Pending seed changed identity");
    await withRegistrationLock(key(ref),async () => {
      const seen = await observePinnedTransfer(client,ref,location,owned,plan.candidate.files);
      owned();
      if (seen !== "absent" && seen.sizeBytes !== plan.summary.totalBytes) throw Error("Pending seed changed size");
      if (seen !== "absent" && settling) {
        if (!seen.seedOnly) throw Error("Seed registration changed");
        assertReadable(seen);
        if (pin) await verifySeedLayout(ctx,pending,"items",services!.storage.downloadRoot);
        else await verifySeedLayout(ctx,pending,formatJobs[command!.scope.media].rootId,(await storageRoots(settings,command!.scope)).downloadRoot);
        owned();
      }
      settleRegistration(repo,key(ref),seen === "absent" ? null : seen.ref,{
        operationId,requirePriorHold:true,
        bind:() => bind(pending),
        acknowledge() {
          if (seen !== "absent") return;
          if (repo.reuseTorrent(ref)) throw Error("Reserved torrent missing from client");
          repo.crossSeed.clearAdd(operationId);
        },
      });
    });
  }
  if (settling) return;
  const snapshot = active();
  const item = pin && {
    transfer:pin.offer.transfer,storage:services!.storage,checkCurrent:active,
    files:[...new Map(snapshot!.scope.items.flatMap(row=>row.files).map(file=>[file.id,file])).values()],
  };
  let saved = repo.crossSeed.optimisticRegistration(operationId);
  if (saved) { validate(saved); exact(saved.plan); }
  else {
    if (watching) throw Error("Missing seed registration");
    if (pin) {
      checkRetained(repo,pin);
      if (!approvedOffers(snapshot!,[pin.offer]).length) return unavailable({kind:"skipped",reason:"Offer no longer approved"});
    }
    const advertised = offer.infoHash && /^[a-f0-9]{40}$/i.test(offer.infoHash) ? offer.infoHash.toLowerCase() : undefined;
    const caps = client.capabilities;
    const early = ineligible(advertised);
    if (early || !caps.pausedAdd || !caps.derivedLayouts || !caps.metainfoVersions.includes(1)) {
      recordIndexerTraffic(repo,"reuse","metainfo_prefiltered");
      return unavailable(early ?? {kind:"unsupported",reason:"Client cannot safely add this paused derived v1 layout"});
    }
    let bytes;
    try { bytes = await provider.metadata(); }
    catch (error) {
      const holds = resume?.holds ?? 0, attempted = resume?.attempted ?? !!resume;
      if (error instanceof MetainfoHold) {
        if (holds >= 3 || resume?.layout) throw error;
        return progress.deferProvider(error.retryAfterMs,{...cursor,attempted,holds:holds+1});
      }
      if (error instanceof MetainfoHttpError && error.status===429 && !attempted)
        return progress.deferProvider(error.retryAfterMs,{...cursor,holds,attempted:true});
      if (command) return ReuseStepFailure.fail("metainfo",error);
      throw error;
    }
    active();
    const candidate = reuseCandidate(bytes,advertised);
    const hash = candidate.identity.v1;
    if (!hash) throw Error("Missing v1 torrent identity");
    const identity = {clientId:client.id,nativeId:hash};
    if (item && (item.transfer.clientId!==client.id || item.transfer.nativeId!==hash)) throw Error("Seed registration changed");
    const rejected = ineligible(hash);
    if (rejected) return unavailable(rejected);
    const plan = await qualifySeed(repo,settings,item ?? command!,candidate,receipt.command.policy,
      error=>ReuseStepFailure.fail("inventory",error));
    active();
    exact(plan);
    if (blocked(plan)) return unavailable({kind:"skipped",reason:"Reuse source was confirmed nuked after planning"});
    if (plan.status==="rejected" || !plan.summary.likelyReuseBytes)
      return unavailable({kind:"skipped",reason:plan.reasons.join("; ") || "No reusable registered files"});
    if (!caps.optimisticSeeding || !caps.readOnlySeeding || !client.resumeSeedOnly)
      return unavailable({kind:"unsupported",reason:"Optimistic reuse requires persistent no-download protection"});
    if (repo.crossSeed.isIncompatible(hash,plan.id))
      return unavailable({kind:"incompatible",reason:"This candidate and source layout previously failed a client piece check",planId:plan.id});
    const {downloadRoot,contentRoot} = item?.storage ?? await storageRoots(settings,command!.scope);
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
    if ((!item?.transfer && !resume?.layout) || staged.wait > 0) progress.deferRegistration(Math.max(0,staged.wait),checkpoint(signature));
    if (!resume?.layout) progress.registration(checkpoint(signature));
    const stopped = await withRegistrationLock(key(identity),async () => {
      active();
      if (claimed(identity)) return unavailable({kind:"skipped",reason:foreign,infoHash:hash});
      if (repo.crossSeed.isIncompatible(hash,plan.id) || blocked(plan)) throw Error("Optimistic reuse source is no longer eligible");
      if (repo.reuseTorrent(identity)) throw Error("Missing seed registration");
      if (item && await inspectIfPresent(client,item.transfer)) throw Error("Seed identity already in use");
      active();
      // After dispatch, fence custody by lease, not by an eligibility check that can change in flight.
      await commitRegistration(repo,{
        identity,operationId,prior:"fresh",assertActive:guard,client,mode:"seed-only",location,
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
    return;
  }
  active();
  const torrent = repo.reuseTorrent(identity);
  if (identity.clientId !== client.id || plan.candidate.identity.v1 !== identity.nativeId ||
      !torrent || saved.torrentId !== torrent.id || (item && torrent.transfer_id !== item.transfer.id) ||
      repo.crossSeed.registrationOwner(identity) !== operationId || saved.planId !== plan.id)
    throw Error("Seed registration changed");
  await layout();
  const controls = seedControls(client,repo.crossSeed,saved,active,layout,() => blocked(plan),item);
  const result = await admitSeed({...controls,
    wait:progress.observe({...saved.ref,id:torrent.transfer_id},checkpoint(signatureOf(saved))),
    delay:adapters?.pollMs,limit:adapters?.maxPolls});
  active();
  repo.transaction(() => {
    active();
    if (result.kind==="seeding") repo.releaseHealth.assertEligible(offer.key,identity.nativeId);
    const size = plan.summary.totalBytes;
    repo.crossSeed.recordOutcome(receipt,{
      ...result,at:new Date().toISOString(),infoHash:identity.nativeId,torrentId:torrent.id,
      planId:plan.id,verification:"assumed",
      ...(result.kind === "seeding" && {totalBytes:size,reusedBytes:size,downloadedBytes:0}),
    },plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
  });
}
