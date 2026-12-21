import type { Database } from "bun:sqlite";
import { notifications, settings } from "../../runtime/persistence/accounts";
import { catalog } from "../../runtime/persistence/books";
import { itemJobs, operations } from "../../runtime/persistence/jobs";
import { rankings, registrations, retention, selections } from "../../runtime/persistence/lifecycle";
import { crossSeed, registrationCache, releaseHealth, releaseInbox, reuse, trackerAnnounces } from "../../runtime/persistence/transfers";
import { movies, tv } from "../../runtime/persistence/video";
import { acquisitionSubject } from "@podible/engine/acquisition";
import type { AppSettings } from "@podible/application/settings-schema";
import type { ItemCommand, Selection } from "@podible/application/item-command";
import type { JobStore } from "../../db/job-store";
import path from "node:path";
import { familyIdentity, formatJobs } from "@podible/application/formats";
import { bindFamily, familyById, familyByStorage, type FamilyRegistration } from "../../media/formats";
import { reuseDigest } from "@podible/application/reuse-digest";
import { inspectIfPresent, type TorrentClient, type TorrentRef } from "../../media/torrent-client";
import type { SeedCommand } from "../../media/cross-seed-state";
import { configuration, configuredClient, storageRoots, qualifySeed, type CrossSeedAdapters } from "../../media/cross-seed";
import { storageRoots as managedRoots } from "../../media/managed-roots";
import { assertVideoStorage } from "../../media/video-storage";
import { seedAdmission, seedBlocked } from "../../media/reuse-policy";
import { assertCrossSeedDemand, crossSeedOffer, scopeRegistration } from "../../media/seed-queue";
import { validateSeedLayout, verifySeedLayout } from "../../media/seed-layout-evidence";
import { recordIndexerTraffic } from "../../media/indexer-traffic";
import { commitRegistration, observePinnedTransfer, scopedDownloadClient } from "../../media/transfer-manager";
import { settleRegistration } from "../../media/torrent-use";
import { cachedReleaseMetainfo, type MetainfoFetcher } from "../../media/offers";
import { captureReuseRoot, reuseCandidate, stageSeedLayout } from "../../media/reuse-layout";
import { ReuseStepFailure } from "../../media/reuse-failure";
import { executeSeed, type SeedExecution } from "../../media/seed-execution";
import { familyFor, type ItemFamily, type ItemServices } from "../../media/item-family";
import { downloadLocation, scopedDownloadControls, scopedSeedClient, seedControls } from "../../media/transfer-controls";
import { approvedCopies } from "../../media/reuse-dispatch";
import { approvedItemSource, approvedOffers, checkRetained, feedOffers, registeredInventory, saveItemCopies, seedListings } from "../../media/reuse-items";
import { orderedInputs, type Acquisition } from "../acquisition-input";
import { registerGroup } from "../download-plan";
import { orderedTransfer, type Downloads, type Settlement } from "../ordered-transfer";
import { publicationSnapshot, type Publication } from "../publish-versions";
import { restorePlan, type Candidates } from "../selection";
import { bind, evidence, provider } from "../binding";
import type { PolicyFor } from "../family-policy";
import type { Turn } from "../turn";
import { bindItemRetirement } from "./maintenance";

type VideoProvider = {client:TorrentClient;fetchMetainfo:MetainfoFetcher};
export type OrderedProviders = {
  getSettings():AppSettings;
  itemServices?:ItemServices;
  downloadNetworkAvailable?():Promise<boolean>;
  crossSeedAdapters?:CrossSeedAdapters;
  movieServices?:VideoProvider;
  tvServices?:VideoProvider;
};
type Providers = OrderedProviders;

function itemCommands(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  const items = itemJobs(db, jobs);
  const store = items.store, delivery = notifications(db, guard).delivery;
  const parts = jobs.acquisitionParts;
  const holds = registrations(db, guard);
  const ops = operations(db, guard);
  const selected = selections(db, guard);
  const cache = registrationCache(db, jobs);
  const inbox = releaseInbox(db, guard);
  const health = releaseHealth(db, guard);
  const policy = retention(db, guard);
  const plans = rankings(db, guard);
  return {
    candidateHistory: jobs.candidateHistory.bind(jobs),
    itemJobs: {
      authorize: items.authorize.bind(items), scope: items.scope.bind(items),
      versionFiles: items.versionFiles.bind(items), registerDownload: items.registerDownload.bind(items),
      withdrawnDownload: items.withdrawnDownload.bind(items), assertDownload: items.assertDownload.bind(items),
      assertPartPrefix: items.assertPartPrefix.bind(items), confirmPart: items.confirmPart.bind(items),
      reservePart: items.reservePart.bind(items), registration: items.registration.bind(items),
      family: items.family.bind(items),
      store: {
        versionSources: store.versionSources.bind(store), activate: store.activate.bind(store),
        cancelStaged: store.cancelStaged.bind(store), assertStaged: store.assertStaged.bind(store),
        status: store.status.bind(store), stage: store.stage.bind(store), exhausted: store.exhausted.bind(store),
      },
    },
    acquisitionParts: {
      proof: parts.proof.bind(parts), linkVersion: parts.linkVersion.bind(parts),
    },
    registrations: {
      state: holds.state.bind(holds), admit: holds.admit.bind(holds), release: holds.release.bind(holds),
      assertWritable: holds.assertWritable.bind(holds), settleAdd: holds.settleAdd.bind(holds),
    },
    operations: {
      enqueue: ops.enqueue.bind(ops),
    },
    selections: {
      get: selected.get.bind(selected), remember: selected.remember.bind(selected),
    },
    registrationCache: {
      registration: cache.registration.bind(cache), pinned: cache.pinned.bind(cache),
    },
    releaseInbox: {
      itemOffer: inbox.itemOffer.bind(inbox),
    },
    releaseHealth: {
      isOfferBlocked: health.isOfferBlocked.bind(health), assertEligible: health.assertEligible.bind(health),
    },
    retention: {
      pendingItemRemoval: policy.pendingItemRemoval.bind(policy),
      finishRestoredItems: policy.finishRestoredItems.bind(policy),
    },
    rankings: {
      read: plans.read.bind(plans), save: plans.save.bind(plans),
    },
    fulfilled: delivery.fulfilled.bind(delivery),
    reuseTorrent: reuse(db, jobs).reuseTorrent,
  };
}
type ItemCommands = ReturnType<typeof itemCommands>;

type ItemTurn = Turn<"item_lifecycle">;
type OrderedSources = Pick<ItemFamily,"sources"> & Pick<FamilyRegistration<"ordered">["policy"],"position">;
type Owner = {
  command:ItemCommand;
  active():void;
  family:PolicyFor<"ordered"> & OrderedSources;
  services:ItemServices;
};

function publication(source:ItemCommands, turn:ItemTurn, owner:Owner):Publication {
  const {active,services,command,family} = owner;
  const {id,workId} = command;
  const version = "version:"+id;
  const jobs = source.itemJobs, {store} = jobs;
  const evidence = {
    itemJobs:{versionFiles: jobs.versionFiles,store:{ versionSources: store.versionSources }},
    acquisitionParts:{ proof: source.acquisitionParts.proof },
  };
  let committing = false;
  function writing() {
    active();
    if (!committing) throw Error("Publication must commit with its acknowledgement");
  }
  return {
    active, scope:()=>jobs.scope(command,"reconcile",family.position),
    check:expected=>store.assertStaged(id,expected),
    snapshot:items=>publicationSnapshot(evidence,turn.job.id,id,version,items),
    assertEligible:(key,hash)=>source.releaseHealth.assertEligible(key,hash),
    verifyWindow(receipt,failure,attempt) {
      if (receipt.versionId !== version) throw Error("Publication changed identity");
      return turn.waits.publicationWait.verify({
        source:"publication:"+version,identity:receipt,seal:receipt.seal,assertActive:active,failure,
      },attempt);
    },
    submitted:provider(owner,items=>services.submitted(version,items)),
    retract:provider(owner,ids=>services.retract(version,ids)),
    publish:provider(owner,coverage=>services.publish(version,coverage)),
    verify:provider(owner,coverage=>services.verify(version,coverage)),
    commit(write) {
      turn.commit(()=>turn.transaction(()=>{
        active();
        committing = true;
        try { write(); } finally { committing = false; }
      }));
    },
    cancel() { writing(); store.cancelStaged(id,version); },
    activate(ids,baseline) { writing(); return store.activate(version,ids,baseline); },
    approveCopies() {
      writing();
      for (const {source:release} of store.versionSources(version,id)) {
        const approval = approvedItemSource({
          itemJobs:{ family: jobs.family }, selections:{ get: source.selections.get },
        },workId,id,release.key);
        if (approval) turn.copyReady(approvedCopies({operations:{ enqueue: source.operations.enqueue }},approval).id);
      }
    },
    notify(first) {
      writing();
      source.fulfilled("items:"+version,
        {title:"Available in Podible",message:workId},first.map(item=>({item,title:item})),"Podible");
    },
  };
}

function cached(source:ItemCommands, {release,transfer}:Selection, bytes?:Uint8Array) {
  const {registrationCache:cache} = source;
  const {provider,externalId} = release;
  const pin = cache.registration(provider,transfer.nativeId,bytes && {torrentBytes:bytes,providerGuid:externalId,url:""});
  return pin && cache.pinned(pin,provider);
}

function admitted(source:ItemCommands, id:string, part:Selection) {
  const {clientId,nativeId:infoHash} = part.transfer;
  return source.registrations.state({clientId,infoHash}).users.some(user=>
    !user.removing && (user.operationId === id || source.itemJobs.withdrawnDownload(user.operationId,part)));
}

function readRanking(source:ItemCommands, acquisitionId:string) {
  return (id:string) => {
    const value = source.rankings.read(id);
    if (value && (typeof value !== "object" || !("acquisitionId" in value) || value.acquisitionId !== acquisitionId))
      throw Error("Ranking belongs to a different acquisition");
    return value;
  };
}

function settlement(source:ItemCommands, turn:ItemTurn, owner:Owner):Settlement {
  const {active,command,family,services:{client,storage}} = owner;
  const {id} = command, jobs = source.itemJobs, writer = turn.job.id;
  function current() {
    active();
    jobs.scope(command,"settle-add",family.position);
    const plan = restorePlan({read:readRanking(source,id)},(...args)=>jobs.assertPartPrefix(id,...args),
      id,turn.journal.cursor,writer,source.candidateHistory(writer,id));
    const index = plan.part ?? 0;
    const part = plan.attempts[plan.position]!.parts[index]!;
    if (part.transfer.clientId !== client.id) throw Error("Registration client changed");
    return {part,index,ordered:plan.ordered};
  }
  return {
    read:()=>current().part,
    pinned() {
      const {part} = current();
      const {transfer,release} = part;
      const location = downloadLocation(transfer);
      return {
        client:{id:client.id,inspect:provider(owner,(_ref,files)=>client.inspect(transfer,files))},
        metadata:{infoHash:transfer.nativeId},location,
        layout:{contentRoot:storage.contentRoot,downloadRoot:storage.downloadRoot,rootId:location.rootId,
          owner:id,assigned:{transferId:transfer.id,offerKey:release.id}},
        records:{torrent:()=>source.reuseTorrent(transfer)},
        selection:{operationId:id,metadata:()=>cached(source,part)?.metadata,admitted:()=>admitted(source,id,part)},
      };
    },
    bind() {
      turn.transaction(()=>{
        const {part,index,ordered} = current();
        jobs.registerDownload(part,downloadLocation(part.transfer));
        jobs.confirmPart(id,part,index,ordered,"settle-add");
      });
    },
  };
}

function downloads(source:ItemCommands, turn:ItemTurn, owner:Owner, network?:()=>Promise<boolean>) {
  const {services,command:{id},active} = owner;
  const {client,storage} = services;
  const jobs = source.itemJobs;
  const observed = new Map<string,Selection>();
  function owned(ref:TorrentRef) {
    const part = observed.get(ref.nativeId);
    if (!part || part.transfer.clientId !== ref.clientId) throw Error("Unknown transfer");
    const location = downloadLocation(part.transfer);
    jobs.assertDownload(id,part,location);
    return location;
  }
  const journal = {
    transaction:turn.transaction,
    registrations:{
      admit: source.registrations.admit,
      release: source.registrations.release,
      assertWritable: source.registrations.assertWritable,
      settleAdd: source.registrations.settleAdd,
    },
  };
  const writer = turn.job.id;
  const projected:Downloads["client"] = Object.freeze({
    ...scopedDownloadClient(client,{
      active,
      approve({ref,location,operationId,token}) {
        const expected = downloadLocation(ref);
        const identity = {clientId:ref.clientId,infoHash:ref.nativeId};
        if (operationId !== id || location.rootId !== expected.rootId || location.relativePath !== expected.relativePath ||
            !source.registrations.assertWritable(identity,token).users.some(user=>user.token === token && user.operationId === id))
          throw Error("Missing item registration admission");
      },
    }),
    inspectGroup:client.inspectGroup && provider(owner,(refs:readonly TorrentRef[])=>client.inspectGroup!(refs)),
    ...scopedDownloadControls(client,{active,owned}),
  });
  const transfer:Downloads = {
    storage:{contentRoot:storage.contentRoot,downloadRoot:storage.downloadRoot},
    client:projected,
    cached:part=>cached(source,part),
    descriptor:provider(owner,async (part,guard)=>{
      const known = cached(source,part);
      if (known) return known;
      const bytes = await services.metainfo(part);
      return turn.transaction(()=>{
        guard();
        const saved = cached(source,part,bytes);
        if (!saved) throw Error("Cannot pin registration metadata");
        return saved;
      });
    }),
    admitted:part=>admitted(source,id,part),
    torrent:(clientId,nativeId)=>source.reuseTorrent({clientId,nativeId}),
    bind:part=>turn.transaction(()=>jobs.registerDownload(part,downloadLocation(part.transfer))),
    confirm:(part,index,ordered)=>turn.transaction(()=>jobs.confirmPart(id,part,index,ordered)),
    registration(parts,group,count) {
      if (group.writer !== writer) throw Error("Mismatched registration writer");
      return jobs.registration(parts,group,count);
    },
    register:group=>registerGroup(journal,{
      ...group,
      async prepare(...args) {
        const step = await group.prepare(...args);
        active();
        if ("history" in step || step.client !== projected || step.acquisitionId !== writer || step.layout.owner !== id ||
            step.selection?.operationId !== id || step.layout.rootId !== "items")
          throw Error("Registration does not belong to this acquisition");
        return step;
      },
    }),
    assertDownload(part) {
      jobs.assertDownload(id,part,downloadLocation(part.transfer));
      observed.set(part.transfer.nativeId,part);
    },
    wait:(transfers,receipt)=>turn.waits.group(transfers,receipt),
    online:network && provider(owner,network),
  };
  return {transfer,inspection:{
    storage:transfer.storage,
    client:{id:client.id,files:provider(owner,(ref:TorrentRef)=>{ owned(ref); return client.files(ref); })},
  }};
}

function candidates(source:ItemCommands, turn:ItemTurn, owner:Owner):Candidates {
  const {command,family,services} = owner;
  const {id,workId,feed} = command;
  const jobs = source.itemJobs, writer = turn.job.id;
  const {cursor} = turn.journal;
  const itemJobs = { family: jobs.family };
  return {
    writer,cursor:{stage:cursor.stage,state_json:cursor.state_json},
    history:()=>source.candidateHistory(writer,id),
    rankings:{
      read:readRanking(source,id),
      save(plan) {
        if (plan.acquisitionId !== id) throw Error("Ranking belongs to a different acquisition");
        return source.rankings.save(plan);
      },
    },
    assertPrefix:(...args)=>jobs.assertPartPrefix(id,...args),
    reserve:(parts,index,group)=>turn.transaction(()=>{
      if (group && group.writer !== writer) throw Error("Mismatched registration writer");
      jobs.reservePart(id,parts,index,group);
    }),
    scope:()=>jobs.scope(command,"acquire",family.position),
    registration:value=>turn.journal.registration(value),
    selection:value=>turn.journal.selection(value),
    deferProvider:delay=>turn.waits.deferProvider(delay),
    source:feed ? {
      feed:()=>feedOffers({itemJobs,releaseInbox:{ itemOffer: source.releaseInbox.itemOffer }},
        {client:{id:services.client.id}},{workId,...feed}),
    } : {
      discover:provider(owner,scope=>{
        if (scope.workId !== workId) throw Error("Changed discovery target");
        return services.discover(scope);
      }),
      remember:(scope,part,copies)=>turn.transaction(()=>{
        if (scope.workId !== workId) throw Error("Changed copy target");
        saveItemCopies({itemJobs,selections:{ remember: source.selections.remember }},scope,id,part,copies);
      }),
    },
  };
}

function retirement(retire: ReturnType<typeof bindItemRetirement>, {command:{workId,id},active,family}:Owner):ReturnType<typeof bindItemRetirement> {
  const {workFamily,reviews,available,busy,sealed} = retire;
  function check(work:string) {
    active();
    if (work !== workId) throw Error("Retirement work changed");
  }
  return {
    active,busy,available,
    workFamily(work) { check(work); return workFamily(workId); },
    reviews(work) { check(work); return reviews(workId); },
    sealed:sealed && {
      registered:key=>key===family.family && sealed.registered(key),
      unfinished:()=>sealed.unfinished().filter(row=>row.workId===workId),
      retire(work,transfer,operationId) {
        check(work);
        // An older dispatch with a lost reply must keep its original
        // journal identity, but it cannot authorize a different transfer.
        if (operationId !== id && !sealed.unfinished().some(row=>row.workId === workId &&
            row.operationId === operationId && row.transfer.id === transfer.id))
          throw Error("Unknown retirement command");
        return sealed.retire(workId,transfer,operationId);
      },
    },
  };
}

function item(db: Database, scoped: JobStore, providers:Providers, turn:ItemTurn,
  policy:PolicyFor<"ordered">, {position,sources}:OrderedSources):{
  dependencies:Parameters<typeof orderedInputs>[0]; input:Parameters<typeof orderedInputs>[1];
} {
  const services = providers.itemServices;
  if (!services) throw Error("Unconfigured item job");
  const source = itemCommands(db, scoped);
  const jobs = source.itemJobs;
  const {command,active} = jobs.authorize(turn.job.id,turn.job.payload_json,turn.active);
  const {id,workId} = command, input = {id,workId};
  const family = {...policy, position, sources};
  if (jobs.family(workId) !== family.family || (command.feed && command.feed.family !== family.family))
    throw Error("Mismatched acquisition family");
  const owner = {command,active,services,family};
  if (turn.stage === "settle-add") return {input,dependencies:{settle:settlement(source,turn,owner)}};
  if (command.action === "retire")
    return {input,dependencies:{retire:retirement(bindItemRetirement(db, scoped, services, active), owner)}};
  const {phase,cursor,initial} = turn.journal;
  const publisher = publication(source,turn,owner);
  if (phase === "publication") {
    const demand = publisher.scope();
    const {items} = acquisitionSubject(family,workId,family.sources.snapshot(demand),demand,active);
    const receipt = turn.waits.publicationWait.pending ?? JSON.parse(cursor.state_json ?? "null");
    return {input,dependencies:{resume:publisher,items,receipt}};
  }
  if (phase !== "registration" && phase !== "transfer" && (phase !== undefined || cursor.stage !== initial))
    throw Error("Unexpected item job stage");
  const selection = candidates(source,turn,owner);
  const {writer,reserve,registration} = selection;
  const {transfer,inspection} = downloads(source,turn,owner,providers.downloadNetworkAvailable && (()=>providers.downloadNetworkAvailable!()));
  const releaseHealth = { isOfferBlocked: source.releaseHealth.isOfferBlocked };
  const assertOpen = () => {
    active();
    if (jobs.store.status(id) !== "open") throw Error("Acquisition closed");
  };
  const dependencies:Acquisition = {
    phase,transaction:turn.transaction,releaseHealth,assertOpen,
    family:{
      ...policy,
      sources:{
        snapshot: family.sources.snapshot.bind(family.sources),
        listings: family.sources.listings.bind(family.sources),
        probe: family.sources.probe.bind(family.sources),
        inventory: family.sources.inventory.bind(family.sources),
        destination: family.sources.destination.bind(family.sources),
      },
    },
    candidates:selection,inspection,assertDownload:transfer.assertDownload,
    transfer:offers=>orderedTransfer({
      downloads:transfer,acquisitionId:id,assertActive:assertOpen,releaseHealth,
      candidates:{writer,reserve,registration},resumed:!!phase,
    },offers),
    staging:{
      stage:(evidence,choice)=>turn.transaction(()=>{
        jobs.store.stage({...evidence,acquisitionId:id,versionId:"version:"+id});
        if (choice) source.acquisitionParts.linkVersion(choice,turn.job.id,"version:"+id);
      }),
      staged:receipt=>turn.journal.staged(receipt),
    },
    publication:publisher,
    ...(cursor.stage === "observe-transfer" && {
      validateSubscription:parts=>turn.journal.validateSubscription(()=>parts.map(part=>part.transfer)),
    }),
    exhausted:()=>turn.commit(()=>jobs.store.exhausted(id)),
    ...(!phase && command.action === "initial" && {restore:{
      pending:()=>source.retention.pendingItemRemoval(id),
      verify:provider(owner,(version,ids)=>services.verify(version,jobs.versionFiles(version,ids))),
      finish:items=>turn.commit(()=>source.retention.finishRestoredItems(id,items)),
    }}),
  };
  return {input,dependencies};
}

type SeedTurn = Turn<"torrent_reuse">;
type Live = NonNullable<SeedExecution["live"]>;
type Pending = NonNullable<SeedExecution["pending"]>;

async function checkContentRoot(_: Parameters<typeof assertVideoStorage>[0], rootPath: string) {
  await captureReuseRoot({rootPath,markerName:".podible-content.json"});
}

// Resolve the persisted address on every turn, including settlement. A pending
// add needs the original provider, but not a still-live request or offer.
function seedSource(installed: readonly FamilyRegistration[], identities: JobStore["familyIdentities"],
  providers: Providers, items: Parameters<typeof registeredInventory>[0]["itemJobs"], command: SeedCommand) {
  const entry = "scope" in command
    ? scopeRegistration(command.scope, installed)
    : familyByStorage(items.family(command.grant.workId), installed);
  const family = "scope" in command ? entry.family : command.grant.family;
  if (familyById(family, installed) !== entry || !identities.includes(familyIdentity(entry)))
    throw Error("Mismatched seed registration");

  function scoped(binding: FamilyRegistration<"book" | "movie" | "tv">,
    checkRoot: typeof assertVideoStorage, video?: VideoProvider) {
    if (!("scope" in command) || binding.jobs !== formatJobs[command.scope.media])
      throw Error("Mismatched seed registration");
    const { scope } = command;
    const roots = managedRoots(providers.getSettings());
    const adapters = providers.crossSeedAdapters;
    return {
      command, scope, roots, rootId:binding.jobs.rootId, checkRoot,
      configuration:()=>configuration(providers.getSettings(),scope),
      storage:()=>storageRoots(roots,scope),
      client:()=>adapters?.client?.(scope) ?? video?.client ?? configuredClient(roots,scope),
      fetch:(offer:ReturnType<typeof crossSeedOffer>, cached:MetainfoFetcher)=>
        adapters?.fetchMetainfo?.(offer) ?? video?.fetchMetainfo(offer,"reuse") ?? cached(offer),
    };
  }
  function pinned(binding: FamilyRegistration<"ordered">) {
    const services = providers.itemServices;
    if (!("grant" in command) || !services || services.registrations !== installed || binding.family !== command.grant.family)
      throw Error("Mismatched seed registration");
    const pin = command;
    if (services.client.id !== pin.offer.transfer.clientId) throw Error("Foreign seed client");
    const { sources } = familyFor(services.families,binding.family);
    if (sources.family !== binding.family) throw Error("Mismatched catalog binding");
    const evidence = {registrations:[binding],sources:seedListings(sources),client:{id:services.client.id}};
    return {
      pin, rootId:"items", checkRoot:checkContentRoot,
      configuration:()=>reuseDigest(services.storage),
      storage:()=>services.storage,
      client:()=>services.client,
      fetch:()=>services.metainfo(pin.offer),
      snapshot() {
        const data = registeredInventory({itemJobs:items},evidence,pin.grant);
        if (!Bun.deepEquals(data.grant,pin.grant,true)) throw Error("Changed seed inventory");
        return data;
      },
    };
  }
  return bindFamily<ReturnType<typeof scoped> | ReturnType<typeof pinned>>(entry, {
    book:binding=>scoped(binding,checkContentRoot),
    movie:binding=>scoped(binding,assertVideoStorage,providers.movieServices),
    tv:binding=>scoped(binding,assertVideoStorage,providers.tvServices),
    ordered:pinned,
  });
}

function seed(db: Database, jobs: JobStore, providers:Providers, turn:SeedTurn, installed:readonly FamilyRegistration[]):{
  dependencies:Parameters<typeof executeSeed>[0]; input:Parameters<typeof executeSeed>[1];
} {
  const guard = jobs.writeFence(db);
  const seedStore = crossSeed(db, guard);
  const admission = seedAdmission({
    ownsSeed: jobs.ownsSeed.bind(jobs), crossSeed: { seedReceipt: seedStore.seedReceipt.bind(seedStore) },
  }, turn.job);
  if (!admission) throw Error("Unknown reuse execution: Seed selection changed");
  const {receipt} = admission, {stage} = turn;
  if (receipt.outcome && receipt.outcome.kind !== "incompatible")
    return {dependencies:{finished:true},input:{stage}};
  const {operationId,policy} = receipt.command;
  const items = itemJobs(db, jobs);
  const source = seedSource(installed,jobs.familyIdentities,providers,{
    family:items.family.bind(items), owned:items.owned.bind(items), seedScope:items.seedScope.bind(items),
  },receipt.command);
  const {rootId,storage,configuration:configurationId} = source;
  const pin = "pin" in source ? source.pin : undefined;
  const scope = "scope" in source ? source.scope : undefined;
  const adapters = providers.crossSeedAdapters;
  const selected = selections(db, guard), inbox = releaseInbox(db, guard);
  const holds = registrations(db, guard);
  const { reuseTorrent, reserveReuseTorrent } = reuse(db, jobs);
  const expected = configurationId();
  const owned = () => {
    turn.active();
    if (expected !== configurationId()) throw Error("Reuse configuration changed");
  };
  const offers = {selections:{ copy: selected.copy.bind(selected) },releaseInbox:{ entries: inbox.entries.bind(inbox) }};
  function readOffer() {
    if (!("command" in source)) throw Error("Missing retained seed offer");
    return crossSeedOffer(offers,source.command);
  }
  const {key,infoHash:hash} = receipt.offerKey ? {key:receipt.offerKey,infoHash:receipt.advertisedHash} : readOffer();
  const input = {stage,state:JSON.parse(turn.journal.cursor.state_json ?? "null"),key,hash,
    commandHash:receipt.commandHash,transfer:pin?.offer.transfer};
  function retained() {
    const offer = readOffer();
    if (offer.key !== key) throw Error("Release changed identity");
    return offer;
  }

  let client:TorrentClient;
  const journal = {
    transaction:turn.transaction,
    registrations:{
      admit: holds.admit.bind(holds),
      release: holds.release.bind(holds),
      assertWritable: holds.assertWritable.bind(holds),
      settleAdd: holds.settleAdd.bind(holds),
    },
  };
  function bindSeed(intent:Pending["intent"]) {
    if (!reuseTorrent(intent.ref))
      reserveReuseTorrent(intent.ref,intent.location,key,"scope" in source ? source.scope : source.pin.offer,operationId);
    seedStore.recordOptimistic(operationId,intent);
  }
  const pending = seedStore.pendingAdd(operationId);
  const dependencies:SeedExecution = {
    active:turn.active,configuration:configurationId,
    clientId:provider(turn,async ()=>{
      client ??= await source.client();
      return client.id;
    }),
  };
  if (pending) {
    const {ref,location,plan} = pending;
    dependencies.pending = {
      intent:pending,
      observe:()=>observePinnedTransfer({id:client.id,inspect:provider(turn,(_,files)=>client.inspect(ref,files))},
        ref,location,owned,plan.candidate.files),
      ...(stage === "settle-add" && {verify:provider(turn,async ()=>{
        await verifySeedLayout({assertOperationActive:owned},pending,rootId,(await storage()).downloadRoot);
      })}),
      settle(seen) {
        settleRegistration(journal,{clientId:ref.clientId,infoHash:ref.nativeId},seen,{
          operationId,requirePriorHold:true,
          bind:()=>bindSeed(pending),
          acknowledge() {
            if (seen) return;
            if (reuseTorrent(ref)) throw Error("Reserved torrent missing from client");
            seedStore.clearAdd(operationId);
          },
        });
      },
    };
  }
  if (stage === "settle-add") return {dependencies,input};

  const books = catalog(db, jobs), films = movies(db, guard), series = tv(db, guard);
  const policyStore = retention(db, guard), checks = releaseHealth(db, guard);
  const demand = {
    catalog:{ getBookRow: books.getBookRow.bind(books) },movies:{ target: films.target.bind(films) },
    tv:{ target: series.target.bind(series) },retention:{ get: policyStore.get.bind(policyStore) },
  };
  const health = {
    isOfferBlocked: checks.isOfferBlocked.bind(checks),
    isContentFileBlocked: checks.isContentFileBlocked.bind(checks),
    isLibraryFileBlocked: checks.isLibraryFileBlocked.bind(checks),
  };
  const blocked:Live["blocked"] = plan=>seedBlocked({releaseHealth:health},!!scope,key,plan);
  function current() {
    owned();
    if ("scope" in source) { assertCrossSeedDemand(demand,source.scope); return; }
    return [...new Map(source.snapshot().scope.items.flatMap(row=>row.files).map(file=>[file.id,file])).values()];
  }
  const saved = ()=>seedStore.optimisticRegistration(operationId);
  const requireSaved = () => {
    const row = saved();
    if (!row || row.operationId !== operationId || row.ref.clientId !== client.id)
      throw Error("Seed registration changed");
    return row;
  };
  const layout = provider(turn,async ()=>{
    const row = requireSaved();
    if ("pin" in source) await verifySeedLayout({assertOperationActive:turn.active},row,rootId,source.storage().downloadRoot);
    else await validateSeedLayout({
      assertOperationActive:turn.active,getSettings:()=>managedRoots(providers.getSettings()),
      repo:{crossSeed:{receipt:()=>seedStore.receipt(operationId)}},
    },row);
  });
  const live:Live = {
    current,saved,blocked,layout,
    outcome:()=>seedStore.seedReceipt(operationId)?.outcome,
    incompatible:(hash,id)=>seedStore.isIncompatible(hash,id),
    torrent(ref) {
      const row = reuseTorrent(ref);
      return row && seedStore.registrationOwner(ref) === operationId ? {id:row.id,transferId:row.transfer_id} : null;
    },
    controls() {
      const row = requireSaved();
      const {ref} = row;
      const files = current();
      return seedControls(scopedSeedClient(client,row,turn.active,"acquire"),{
        ownsOptimisticRegistration:()=>seedStore.ownsOptimisticRegistration(operationId),
        isIncompatible:()=>seedStore.isIncompatible(ref.nativeId,row.planId),
        completeOptimisticRemoval:()=>turn.transaction(()=>seedStore.completeOptimisticRemoval(operationId)),
        markIncompatible:(_hash,_id,reason,_owner,digest)=>turn.transaction(()=>
          seedStore.markIncompatible(ref.nativeId,row.planId,reason,operationId,digest)),
      },row,current,layout,()=>blocked(row.plan),pin && {transfer:pin.offer.transfer,files:files!,checkCurrent:current});
    },
    observe(transfer,state) {
      const group = [transfer];
      if (stage === "observe-transfer") turn.waits.resumeGroup(group);
      return turn.waits.group(group,state);
    },
    record:(outcome,sources)=>turn.transaction(()=>{
      current();
      if (outcome.kind === "seeding") checks.assertEligible(key,outcome.infoHash!);
      seedStore.recordOutcome(receipt,outcome,sources);
    }),
    pollMs:adapters?.pollMs,maxPolls:adapters?.maxPolls,
  };
  dependencies.live = live;
  if (stage === "observe-transfer" || saved()) return {input,dependencies};

  // Keep credentials and tracker-bearing metainfo on the provider side.
  // Only the candidate manifest and exact layout return to the machine.
  let bytes:Uint8Array;
  const config = settings(db, guard), announces = trackerAnnounces(db, guard);
  const traffic = {transaction:turn.transaction,getJsonState: config.getJsonState.bind(config),
  setJsonState: config.setJsonState.bind(config)};
  const cache = registrationCache(db, jobs);
  live.planning = {
    supported() {
      const {pausedAdd,derivedLayouts,metainfoVersions} = client.capabilities;
      return pausedAdd && derivedLayouts && metainfoVersions.includes(1);
    },
    optimistic:()=>!!(client.capabilities.optimisticSeeding && client.capabilities.readOnlySeeding && client.resumeSeedOnly),
    prefiltered:()=>recordIndexerTraffic(traffic,"reuse","metainfo_prefiltered"),
    ...("pin" in source && {
      approved() {
        checkRetained({
          itemJobs:{ family: items.family.bind(items) },selections:offers.selections,
          releaseInbox:{ itemOffer: inbox.itemOffer.bind(inbox) },
        },source.pin);
        return !!approvedOffers(source.snapshot(),[source.pin.offer]).length;
      },
      inUse:provider(turn,async ()=>!!await inspectIfPresent({id:client.id,inspect:()=>client.inspect(source.pin.offer.transfer)},source.pin.offer.transfer)),
    }),
    ...(scope && {owns:(ref:TorrentRef)=>seedStore.owns(scope,client.id,ref.nativeId)}),
    excluded:hash=>health.isOfferBlocked({key,infoHash:hash ?? null}),
    claimed:ref=>holds.state({clientId:ref.clientId,infoHash:ref.nativeId}).users.some(user=>user.operationId!==operationId) ||
      (!!reuseTorrent(ref) && seedStore.registrationOwner(ref)!==operationId),
    fetch:provider(turn,async ()=>{
      bytes = "pin" in source ? await source.fetch() : await source.fetch(retained(),offer=>
        cachedReleaseMetainfo({...traffic,registrationCache:{namespace:cache.namespace,
          get: cache.get.bind(cache),
          put: cache.put.bind(cache),
          blockedUntil: cache.blockedUntil.bind(cache),
          defer: cache.defer.bind(cache)}},offer,"reuse"));
    }),
    candidate:expected=>reuseCandidate(bytes,expected),
    qualify:provider(turn,(candidate,files)=>qualifySeed("scope" in source ? {
      scope:source.scope,settings:source.roots,repo:{
        ...demand,getJsonState: config.getJsonState.bind(config),releaseHealth:{
          isOfferBlocked: checks.isOfferBlocked.bind(checks),
          isContentFileBlocked: checks.isContentFileBlocked.bind(checks),
        },
        crossSeed:{
          filePages: seedStore.filePages.bind(seedStore),
          sourceDownloadPages: seedStore.sourceDownloadPages.bind(seedStore),
          sourceProofs: seedStore.sourceProofs.bind(seedStore),
        },
      },
    } : {contentRoot:source.storage().contentRoot,files:files!,checkCurrent:current,blocked:health.isLibraryFileBlocked},
    candidate,policy,error=>ReuseStepFailure.fail("inventory",error))),
    stage:provider(turn,async plan=>{
      const {downloadRoot,contentRoot} = await storage();
      current();
      await source.checkRoot({ getJsonState: config.getJsonState.bind(config) },contentRoot);
      current();
      const staged = await stageSeedLayout(plan,downloadRoot,client.id,current,adapters?.materialize &&
        provider(turn,input=>adapters.materialize!(input)));
      if (staged.kind !== "ready") return staged;
      return {kind:"ready" as const,location:{rootId,relativePath:path.relative(downloadRoot,staged.dataPath)},wait:staged.wait};
    }),
    register:provider(turn,async intent=>{
      if (reuseTorrent(intent.ref)) throw Error("Missing seed registration");
      await commitRegistration(journal,{
        identity:intent.ref,operationId,prior:"fresh",assertActive:turn.active,mode:"seed-only",location:intent.location,
        client,
        pin:()=>seedStore.prepareAdd(operationId,intent),
        metainfo:()=>pin ? bytes : announces.currentMetainfo(retained().provider,bytes),
        bind:()=>bindSeed(intent),
      });
    }),
    deferProvider:(delay,state)=>turn.waits.deferProvider(delay,state),
    deferRegistration:(delay,state)=>turn.waits.deferRegistration(delay,state),
    registration:state=>turn.journal.registration(state),
  };
  return {dependencies,input};
}

export function orderedEvidence(db: Database, providers:Providers, policy:PolicyFor<"ordered">,
  family:OrderedSources, turn:ItemTurn, jobs:JobStore) {
  return evidence(orderedInputs, item(db, jobs, providers, turn, policy, family));
}

export function seedBinding(db: Database, providers:Providers, installed:readonly FamilyRegistration[]) {
  return bind("torrent_reuse",executeSeed,(turn, jobs) => seed(db, jobs, providers, turn, installed));
}
