import type { SealedSource, Watch, WatchedMember } from "../media/download-observation";
import { assertSeedMembers, verifySeedLayout } from "../media/cross-seed-monitor";
import { captureReuseFile, captureReuseRoot } from "../media/reuse-layout";
import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { assertReadable, downloadComplete } from "@podible/engine/observation";
import { inspectPinnedDownload, downloadDirectory, type DownloadStep } from "../media/transfer-manager";
import { candidateRejection, fileClaims } from "@podible/engine/rules";
import { verifyOriginalMembers, inspectRegisteredMembers } from "./member-import";
import { inspectIfPresent, type TorrentSnapshot } from "../media/torrent-client";
import { downloadLocation, observedRegistration, sameFiles, itemRetirementReview } from "../media/transfer-controls";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import {
  familyFor, type ReleaseChoice, type Coverage, type ItemCommand,
  type ItemServices, type FileRecord, type Selection, type Transfer,
} from "../media/item-family";
import type { Scope } from "./acquisition-operation";
import { restorePlan, orderedOffers } from "./selection";
import { publicationSnapshot, reconcilePublication } from "./publish-versions";
import { assignedGroup, downloadPlan, type SelectedSeed } from "./download-plan";

// The engine must reconcile the pinned call, even when a different part
// disqualified the group. The decision belongs to the failing member.
class BlockedRegistration extends ReconciledRejection {
  constructor(pinned: Selection, proof: "bound" | "absent", readonly failed: RejectedRelease, readonly through:number) {
    super(failed.reason === "capacity" ? "capacity" : "blocked",pinned.release.id,pinned.transfer.nativeId,proof);
  }
}

type CompletedChoice = {choice:ReleaseChoice; sources:SealedSource[]};

function allocatedDownload(repo:Scope["ctx"]["repo"], services:ItemServices, operationId:string, part:Selection) {
  const {transfer,release} = part;
  const {clientId,nativeId} = transfer;
  if (services.client.id !== clientId) throw Error("Registration client changed");
  const location = downloadLocation(transfer);
  return {
    client:services.client, metadata:{infoHash:nativeId}, pinned:location,
    layout:{...services.storage,rootId:location.rootId,owner:operationId},
    records:{torrent:(clientId:string,nativeId:string) => repo.reuseTorrent({clientId,nativeId}),
      bindDownload:() => repo.itemJobs.registerDownload(part,location)},
    allocation:{operationId,transferId:transfer.id,offerKey:release.id,
      metadata() {
        const cache = repo.registrationCache;
        const pinned = cache.registration(release.provider,nativeId);
        return pinned && cache.pinned(pinned,release.provider).metadata;
      },
      admitted:() => repo.registrations.state({clientId,infoHash:nativeId}).users.some(user =>
        !user.removing && (user.operationId === operationId || repo.itemJobs.withdrawnDownload(user.operationId,part))),
    },
  };
}

export function retire(ctx:Scope["ctx"], jobs: ItemJobs, command: ItemCommand, services: ItemServices, active: () => void) {
  const { workId,id } = command;
  const store = jobs.retirement;
  const review = (transfer:Transfer,due?:number) => ({
    due,...itemRetirementReview(services,{
      transfer,operationId:id,store,workId,assertActive:active,
      directory() {
        const owner = ctx.repo.crossSeed.registrationOwner(transfer);
        const location = store.seedOnly(transfer.id)
          ? owner && ctx.repo.crossSeed.optimisticRegistration(owner)?.location : downloadLocation(transfer);
        if (!location) throw Error("Missing registration location");
        return downloadDirectory({downloadRoot:services.storage.downloadRoot,rootId:"items"},location);
      },
      async verify(members,files) {
        if (!store.seedOnly(transfer.id)) return verifyOriginalMembers(services.storage,transfer,members,files);
        const seeds = ctx.repo.crossSeed;
        const owner = seeds.registrationOwner(transfer);
        const seed = owner && seeds.optimisticRegistration(owner);
        if (!seed || !seeds.ownsOptimisticRegistration(owner) ||
            ctx.repo.reuseTorrent(transfer)?.transfer_id !== transfer.id ||
            !sameFiles(seed.plan.sources.map(({id,path,size})=>({id,path,sizeBytes:size})),files))
          throw Error("Reuse requires the exact active files");
        const downloads = await verifySeedLayout(ctx,seed,"items",services.storage.downloadRoot);
        assertSeedMembers(downloads,seed,members);
      },
      files:() => jobs.registrationFiles(transfer.id),
    }),
  });
  return {intent:"retire" as const,pending:store.pending(workId,id).map(t => review(t)),inventories:[() => {
    active();
    return store.reviews(workId).map(({transfer,due}) => review(transfer,due));
  }]};
}

function selectedSeed(repo:Scope['ctx']['repo'],job:number,acquisition:string,{transfer,release}:Selection) {
  const receipt = repo.crossSeed.selectedReceipt(job,transfer.id);
  if (!receipt || receipt.command.acquisitionId!==acquisition || receipt.offerKey!==release.id ||
      receipt.advertisedHash!==transfer.nativeId) throw Error("Seed selection changed");
  return receipt;
}

function authorize({ctx:{repo,itemServices:services},job,active:lease}:Scope) {
  if (!services) throw new Error("Unconfigured item job");
  const jobs = repo.itemJobs;
  const {command,active} = jobs.authorize(job.id,job.payload_json,lease);
  const family = familyFor(services.families,jobs.family(command.workId));
  return {command,jobs,family,services,active};
}

export function itemSettlement(turn:Scope):import("./settle-add").RegistrationCheck {
  const {ctx,claim,job} = turn;
  const { jobs, command, services, family, active } = authorize(turn);
  // New demand may already have published a replacement. The old call still needs an answer.
  const validate = () => {
    active();
    const scope = jobs.scope(command,"settle-add",family.position);
    const plan = restorePlan(ctx.repo,jobs,command,scope,claim,job.id);
    const index = plan.part ?? 0;
    return {part:plan.attempts[plan.position]!.parts[index]!,index,ordered:plan.ordered};
  };
  const selection = validate().part;
  const {transfer} = selection;
  const identity = {clientId:transfer.clientId,infoHash:transfer.nativeId};
  return {
    identity,validate,operationId:command.id,requirePriorHold:false,
    acknowledge(binding) {
      if (command.action === "reuse") {
        const seeds = ctx.repo.crossSeed;
        const {command:{operationId}} = selectedSeed(ctx.repo,job.id,command.id,selection);
        const pending = seeds.pendingAdd(operationId);
        if (binding === null) seeds.clearAdd(operationId);
        else if (pending) seeds.recordOptimistic(operationId,pending);
        else if (!seeds.optimisticRegistration(operationId)) throw Error("Missing seed intent");
      }
    },
    bind:() => {
      const {part,index,ordered} = validate();
      if (command.action !== "reuse") jobs.registerDownload(part,downloadLocation(transfer));
      jobs.confirmPart(command.id,part,index,ordered,"settle-add");
      return transfer.id;
    },
    async observe() {
      if (command.action !== "reuse") {
        const pin = allocatedDownload(ctx.repo,services,command.id,selection);
        return inspectPinnedDownload({...pin,assertActive:active},pin.pinned,pin.metadata);
      }
      const {command:{operationId}} = selectedSeed(ctx.repo,job.id,command.id,selection);
      const seeds = ctx.repo.crossSeed;
      const saved = seeds.pendingAdd(operationId) ?? seeds.optimisticRegistration(operationId);
      const row = await inspectIfPresent(services.client,transfer,saved?.plan.candidate.files);
      if (!row) return null;
      if (!saved || saved.ref.nativeId !== transfer.nativeId || saved.ref.clientId !== transfer.clientId ||
          !row.seedOnly || row.sizeBytes !== saved.plan.summary.totalBytes) throw Error("Seed registration changed");
      observedRegistration(row,transfer,saved.location);
      assertReadable(row);
      await verifySeedLayout(ctx,saved,"items",services.storage.downloadRoot);
      return row.ref;
    },
  };
}

export function itemFacts(turn:Scope) {
  const {ctx,job,waits} = turn;
  const authorization = authorize(turn);
  const {command,family,services,active} = authorization;
  async function publish(receipt:unknown) {
    turn.commit(await reconcilePublication(ctx.repo,job.id,command,services,receipt,active,waits.publicationWait,family.position));
    return "done" as const;
  }
  return {...authorization,publish};
}

export async function itemOffers(turn:Scope,facts:ReturnType<typeof itemFacts>) {
  const {ctx,journal,job,waits} = turn;
  const {cursor,phase} = journal;
  if (phase ? phase !== "registration" && phase !== "transfer" : cursor.stage !== journal.initial)
    throw Error("Unexpected item job stage");
  const {repo} = ctx;
  const {jobs,command,family,services,active,publish} = facts;
  const scope = jobs.scope(command,"acquire",family.position);
  const items = scope.items.map(item => item.id);
  const store = jobs.store;
  const acquisitionId = command.id, versionId = "version:" + acquisitionId;
  const assertActive = () => {
    active();
    if (store.status(acquisitionId) !== "open") throw new Error("Acquisition closed");
  };
  const seedOnly = scope.action === "reuse";
  const blocked = (choice: ReleaseChoice) => {
    const part = choice.parts.find(({release,transfer}) =>
      repo.releaseHealth.isOfferBlocked({key:release.id,infoHash:transfer.nativeId}));
    return part && new RejectedRelease("blocked",part.release.id,part.transfer.nativeId);
  };
  const assess = (choice: ReleaseChoice, coverage?: Coverage) => {
    const failure = blocked(choice);
    if (failure) return failure;
    if (seedOnly) return;
    const listings = choice.parts.map(({release}) => Object.freeze(release));
    for (const item of scope.items) {
      const evidence = coverage
        ? { phase:"imported" as const,files:coverage.find(row => row.itemId === item.id)!.files }
        : { phase:"release" as const };
      const reason = candidateRejection(evidence.phase,scope.action === "upgrade",family.assess(item,listings,evidence));
      if (reason) return new RejectedRelease(reason,choice.parts[0].release.id);
    }
  };
  const offers = await orderedOffers(turn,command,scope,family,services,assertActive,assess);
  const {plan,current:currentParts,guard:checkCurrent,discovery,select,canReplace} = offers;
  const {history,attempts,baseline} = plan;
  const registration = () => {
    if (!plan.rankingId) throw new Error("Missing selection checkpoint");
    return {v:3,rankingId:plan.rankingId};
  };
  const pinned = phase !== undefined && currentParts()[plan.part ?? 0]!;
  function requireDownloadClient(count:number) {
    const {client} = services;
    if (!client.capabilities.canonicalDownloads || !client.capabilities.pausedAdd ||
        !client.sealDownload || (count > 1 && !client.inspectGroup))
      throw Error("Client cannot safely register this download");
  }
  if (pinned && !seedOnly) requireDownloadClient(currentParts().length);
  const files = [...new Map(scope.items.flatMap(item => item.files).map(file => [file.id,file])).values()];
  // Only descriptor evidence survives from registration to observation in
  // this turn. Never reuse a client snapshot or seal across observations.
  const descriptors = new WeakMap<Selection,ReturnType<typeof repo.registrationCache.pinned>>();
  async function descriptor(part:Selection) {
    const known = descriptors.get(part);
    if (known) return known;
    const {provider,externalId} = part.release;
    const hash = part.transfer.nativeId;
    const cache = repo.registrationCache;
    let ref = cache.registration(provider,hash);
    if (!ref) {
      const torrentBytes = await services.metainfo(part);
      assertActive();
      checkCurrent();
      ref = cache.registration(provider,hash,{torrentBytes,providerGuid:externalId,url:""});
    }
    if (!ref) throw Error("Cannot pin registration metadata");
    const pinned = cache.pinned(ref,provider);
    descriptors.set(part,pinned);
    return pinned;
  }
  function seed(choice:ReleaseChoice):SelectedSeed {
    const [part] = choice.parts;
    const {release,transfer} = part;
    const {contentRoot,downloadRoot} = services.storage;
    const receipt = selectedSeed(repo,job.id,acquisitionId,part);
    return {
      receipt,reservationId:acquisitionId,client:services.client,
      active:assertActive,
      item:{transfer,files,checkCurrent},
      sourceBlocked:id=>repo.releaseHealth.isLibraryFileBlocked(id),
      offer:{key:release.id,infoHash:transfer.nativeId},
      metadata:async () => (await descriptor(part)).bytes,
      storage:async () => ({downloadRoot,rootId:"items"}),
      async sources() {
        const root = await captureReuseRoot({rootPath:contentRoot,markerName:".podible-content.json"});
        const sources = [];
        for (const file of files) {
          assertActive();
          const source = await captureReuseFile({root,sourceId:file.id,sourcePath:file.path});
          if (source.size !== file.sizeBytes) throw new Error("Seed source changed size");
          sources.push(source);
        }
        return sources;
      },
      unavailable({reason}) { throw new Error(reason); },
      prepare(_,wait) {
        if (wait > 0) waits.deferRegistration(wait,registration());
      },
      async decline() {
        // Unlike a managed daemon, this client does not validate an
        // existing layout on add. Only a journaled retry may adopt one.
        if (await inspectIfPresent(services.client,transfer)) throw Error("Seed identity already in use");
        checkCurrent();
        const failure = blocked(choice);
        if (failure) return new BlockedRegistration(part,"absent",failure,-1);
      },
      bind:() => jobs.confirmPart(acquisitionId,part,0),
      layout:saved => verifySeedLayout(ctx,saved,"items",downloadRoot),
      observation:() => ({wait:waits.group([transfer],registration())}),
      finish(outcome,record) {
        if (outcome.kind !== "seeding") {
          record();
          return new ReconciledRejection("reuse",release.id,transfer.nativeId,"bound",outcome.reason);
        }
        turn.commit(() => {
          checkCurrent();
          repo.releaseHealth.assertEligible(release.id,transfer.nativeId);
          record();
        });
        return "done";
      },
    };
  }
  const saved = pinned ? {
    key:pinned.release.id, infoHash:pinned.transfer.nativeId, position:plan.position,
    read(position:number) {
      journal.validateSubscription(() => currentParts().map(part => part.transfer));
      return attempts[position]!;
    },
  } : undefined;
  const page = downloadPlan(repo,history,{
    items,assertActive,discovery,select,
    async registration(choice: ReleaseChoice) {
      if (seedOnly) return {seed:seed(choice)};
      const {parts} = choice;
      requireDownloadClient(parts.length);
      const start = plan.part ?? 0;
      const ordered = plan.ordered;
      return assignedGroup<Selection,null,ReleaseChoice>({
        parts, prefix:ordered ? parts.slice(0,plan.confirmed ?? 0).map(() => null) : [],
        reservation: ordered && {
          read:() => repo.acquisitionParts.get(ordered.id),
          receipt:part => ({writer:ordered.writer,release:part.release.id,transfer:part.transfer.id}),
        },
        prepare(part,index):DownloadStep<BlockedRegistration|null> {
          const {nativeId} = part.transfer;
          const pin = allocatedDownload(repo,services,acquisitionId,part);
          let failure: RejectedRelease | undefined;
          return {
            registered:() => null,
            reject(reason,proof,detail) {
              if (reason === "capacity") failure = new RejectedRelease(reason,part.release.id,nativeId,detail);
              if (!failure || !proof) throw Error("Unresolved registration");
              return new BlockedRegistration(parts[start]!,proof,failure,proof === "bound" ? index : index-1);
            },
            download:{
              ...pin,acquisitionId:job.id,offerKey:part.release.id,
              intent:{location:pin.pinned,canonicalDownload:services.client.capabilities.canonicalDownloads},
              assertActive() { assertActive(); checkCurrent(); },
              recordPick() {
                jobs.confirmPart(acquisitionId,part,index,ordered);
                if (index + 1 < parts.length) {
                  jobs.reservePart(acquisitionId,parts,index+1,ordered);
                  journal.registration({...registration(),part:index+1});
                }
              },
              blocked() { failure = blocked(choice); return !!failure; },
              descriptor:async () => (await descriptor(part)).bytes,
            },
          };
        },
      },()=>choice);
    },
    async observation(choice: ReleaseChoice) {
      const {parts} = choice;
      const prior = blocked(choice);
      if (prior) return prior;
      const transfers = parts.map(part => part.transfer);
      if (seedOnly) return {seed:seed(choice)};
      const wait = waits.group(transfers,registration());
      const {client,storage} = services;
      const watched = parts.map(part => {
        const location = downloadLocation(part.transfer);
        let observed:TorrentSnapshot | undefined;
        return {
          ...part,key:part.release.id,client,ref:part.transfer,location,
          assertActive() {
            assertActive();
            checkCurrent();
            jobs.assertDownload(acquisitionId,part,location);
            if (blocked(choice)) throw Error("Download no longer eligible");
          },
          record(row:TorrentSnapshot) { observed = row; },
          async storage() {
            const {metadata} = await descriptor(part);
            if (!observed?.registrationDigest || !downloadComplete(observed) ||
                observed.sizeBytes !== metadata.files.reduce((sum,file) => sum + file.size,0))
              throw Error("Unverified completed registration");
            const sourceRoot = downloadDirectory({...storage,rootId:location.rootId},location);
            return {contentRoot:storage.contentRoot,sourceRoot,client,metadata};
          },
        };
      });
      return {
        wait,parts:watched,
        validate(part,row) {
          jobs.assertDownload(acquisitionId,part,downloadLocation(part.transfer));
          observedRegistration(row,part.transfer);
          if (!row.registrationDigest && !row.complete) throw Error("Missing registration identity");
          if (row.seedOnly && !downloadComplete(row)) throw Error("Transfer mode changed");
        },
        blocked:() => { checkCurrent(); return blocked(choice); },
        online:ctx.downloadNetworkAvailable,assertActive,
        canReplace,
        completed(rows,receipts) {
          if (rows.length !== parts.length || receipts.length !== parts.length) throw Error("Incomplete sealed group");
          const sources = watched.map((part,index) => {
            part.assertActive();
            const source = receipts[index];
            if (!source?.reservation?.sealed || source.row !== rows[index]) throw Error("Missing sealed registration");
            return source;
          });
          return [{choice,sources}];
        },
      } satisfies Watch<WatchedMember & Selection,CompletedChoice>;
    },
    async inspect({choice,sources:sealed}:CompletedChoice) {
      const members: FileRecord[][] = [];
      for (const [index, part] of choice.parts.entries()) {
        members.push(await inspectRegisteredMembers(services, part, sealed[index]!, () => {
          assertActive();
          checkCurrent();
          jobs.assertDownload(acquisitionId,part,downloadLocation(part.transfer));
        }));
      }
      const files = members.flat();
      const claim = fileClaims(items, files, file => file.id, { multipart: true });
      const coverage = claim.complete(family.coverage(scope, files));
      const { sources, unused } = claim.sources(choice.parts.map(({release,transfer},index) => ({
        transferId: transfer.id, releaseId: release.id, files: members[index]!,
      })));
      if (unused) return new RejectedRelease("coverage",unused.releaseId);
      return assess(choice,coverage) ?? {
        transferId:choice.parts[0].transfer.id,releaseId:choice.parts[0].release.id,items:coverage,
        sources:sources.length > 1 ? sources : undefined,
      };
    },
    async claim(evidence: Omit<Parameters<typeof store.stage>[0],"versionId"|"acquisitionId">) {
      return repo.transaction(() => {
        checkCurrent();
        const parts = currentParts();
        if (parts.length > 1) jobs.assertPartPrefix(acquisitionId,parts,parts.length - 1,plan.ordered);
        for (const part of parts) {
          jobs.assertDownload(acquisitionId,part,downloadLocation(part.transfer));
          repo.releaseHealth.assertEligible(part.release.id,part.transfer.nativeId);
        }
        store.stage({acquisitionId,versionId,...evidence});
        if (plan.ordered) repo.acquisitionParts.linkVersion(plan.ordered.id,job.id,versionId);
        const {seal} = publicationSnapshot(repo,job.id,acquisitionId,versionId,items);
        const receipt = {v:4,versionId,baseline,seal};
        journal.staged(receipt);
        return receipt;
      });
    },
    publish,
    async exhausted() {
      turn.commit(() => store.exhausted(acquisitionId));
      return "done";
    },
  },{
    ...(phase && {[phase]:saved}),
  },{
    groupKey:pinned ? currentParts()[0].release.id : undefined,
    rejection:failure=>failure instanceof BlockedRegistration ?
      offers.rejection(failure.failed,failure.through) : offers.rejection(failure),
  });
  return {intent:"offers" as const,requiresCommit:true,page};
}
