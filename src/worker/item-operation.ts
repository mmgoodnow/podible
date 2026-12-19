import { inspectCanonicalDownload } from "../media/canonical-download";
import type { SealedSource, Watch, WatchedMember } from "../media/download-observation";
import { assertSeedMembers, verifySeedLayout } from "../media/cross-seed-monitor";
import { captureReuseFile, captureReuseRoot } from "../media/reuse-layout";
import { queueSelectedSeed } from "../media/seed-queue";
import { prepared, resumePublication, ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { assertReadable, downloadComplete } from "@podible/engine/observation";
import { downloadDirectory, type DownloadStep } from "../media/transfer-manager";
import { beginRetirementPass } from "@podible/engine/retirement";
import { candidateRejection, fileClaims } from "@podible/engine/rules";
import { verifyOriginalMembers, inspectRegisteredMembers } from "./member-import";
import { inspectIfPresent, type TorrentSnapshot } from "../media/torrent-client";
import { downloadLocation, observedRegistration, sameFiles, retireRegistration } from "../media/transfer-controls";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { Transition } from "../db/operations";
import {
  orderedChoice, familyFor, type ReleaseChoice, type Coverage, type ItemCommand,
  type ItemServices, type FileRecord, type Selection, type Transfer,
} from "../media/item-family";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { transferAttachment, transferStage } from "./transfer-wait";
import { checkBaseline, discoveryStage, restorePlan, rankOffers, saveItemPlan, selectionPlan, probeReplacement, selectionCheckpoint } from "./selection";
import { publicationSnapshot, reconcilePublication } from "./publish-versions";
import { verificationStage } from "../media/publication-cursor";
import { downloadPlan, type Registration, type SelectedSeed } from "./download-plan";

// The engine must reconcile the pinned call, even when a different part
// disqualified the group. The decision belongs to the failing member.
class BlockedRegistration extends ReconciledRejection {
  constructor(pinned: Selection, proof: "bound" | "absent", readonly failed: RejectedRelease, readonly through:number) {
    super(failed.reason === "capacity" ? "capacity" : "blocked",pinned.release.id,pinned.transfer.nativeId,proof);
  }
}

type CompletedChoice = {choice:ReleaseChoice; sources:SealedSource[]};

async function pendingDownload(repo:Turn["ctx"]["repo"], services:ItemServices, acquisitionId:string, part:Selection) {
  const {transfer,release} = part;
  const location = downloadLocation(transfer);
  const root = downloadDirectory({...services.storage,rootId:location.rootId},location);
  const {clientId,nativeId} = transfer;
  const cache = repo.registrationCache;
  const pinned = cache.registration(release.provider,nativeId);
  const metadata = pinned && cache.pinned(pinned,release.provider).metadata;
  const row = await inspectIfPresent(services.client,{clientId,nativeId},metadata?.files);
  if (!row) return null;
  observedRegistration(row,transfer);
  assertReadable(row);
  if (!metadata) throw Error("Missing registration metadata");
  const plan = await inspectCanonicalDownload({contentRoot:services.storage.contentRoot,sourceRoot:root,clientId,metadata});
  if (!plan || row.sizeBytes !== plan.files.reduce((n,file)=>n+file.size,0)) throw Error("Unverified transfer ownership");
  if (!!row.seedOnly !== plan.sealed || (row.seedOnly && !downloadComplete(row))) throw Error("Transfer mode changed");
  const existing = repo.reuseTorrent(transfer);
  if (existing && (existing.transfer_id !== transfer.id || existing.offer_key !== release.id ||
      existing.ownership_tag !== null || existing.backend !== null || existing.location_json !== JSON.stringify(location)))
    throw Error("Unverified transfer ownership");
  if (!existing && !repo.registrations.state({clientId,infoHash:nativeId}).users.some(user =>
      !user.removing && (user.operationId === acquisitionId || repo.itemJobs.withdrawnDownload(user.operationId,part))))
    throw Error("Missing original download admission");
  return row.ref;
}

async function retire(ctx:Turn["ctx"], jobs: ItemJobs, command: ItemCommand, services: ItemServices, active: () => void): Promise<Transition> {
  const { workId,id } = command;
  const store = jobs.retirement;
  const review = (transfer:Transfer,due?:number) => ({
    clientId:transfer.clientId,nativeId:transfer.nativeId,due,
    busy:() => store.busy(transfer),
    run:() => retireRegistration(services,{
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
  const pass = await beginRetirementPass(store.pending(workId,id).map(t => review(t)), Date.now, [() => {
    active();
    return store.reviews(workId).map(({transfer,due}) => review(transfer,due));
  }]);
  return pass.deadline === null ? {to:"done"} : {to:"waiting",stage:"retire",deadline:pass.deadline};
}

type Turn = Parameters<AcquisitionAdapter["prepare"]>[0];
function selectedSeed(repo:Turn['ctx']['repo'],job:number,acquisition:string,{transfer,release}:Selection) {
  const receipt = repo.crossSeed.selectedReceipt(job,transfer.id);
  if (!receipt || receipt.command.acquisitionId!==acquisition || receipt.offerKey!==release.id ||
      receipt.advertisedHash!==transfer.nativeId) throw Error("Seed selection changed");
  return receipt;
}

function authorize({ctx:{repo,itemServices:services},job,active:lease}:Turn) {
  if (!services) throw new Error("Unconfigured item job");
  const jobs = repo.itemJobs;
  const {command,active} = jobs.authorize(job.id,job.payload_json,lease);
  const family = familyFor(services.families,jobs.family(command.workId));
  return {command,jobs,family,services,active};
}

export const itemAcquisition: AcquisitionAdapter = {
  failure:"item-lifecycle-failed",
  settlement(turn) {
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
        if (command.action !== "reuse") return pendingDownload(ctx.repo,services,command.id,selection);
        const {command:{operationId}} = selectedSeed(ctx.repo,job.id,command.id,selection);
        const seeds = ctx.repo.crossSeed;
        const saved = seeds.pendingAdd(operationId) ?? seeds.optimisticRegistration(operationId);
        const row = await inspectIfPresent(services.client,transfer);
        if (!row) return null;
        if (!saved || saved.ref.nativeId !== transfer.nativeId || saved.ref.clientId !== transfer.clientId ||
            !row.seedOnly || row.sizeBytes !== saved.plan.summary.totalBytes) throw Error("Seed registration changed");
        observedRegistration(row,transfer,saved.location);
        assertReadable(row);
        const downloads = await verifySeedLayout(ctx,saved,"items",services.storage.downloadRoot);
        assertSeedMembers(downloads,saved,await services.client.files(transfer));
        return row.ref;
      },
    };
  },
  prepare(scope,waits) { return {load: () => itemInputs(scope,waits)}; },
};

async function itemInputs(turn:Turn, waits: Parameters<AcquisitionAdapter["prepare"]>[1]) {
    const {ctx,claim,job} = turn;
    const { repo } = ctx;
    const { jobs,command,family,services,active } = authorize(turn);
    if (command.action === "retire") {
      const result = await retire(ctx,jobs,command,services,active);
      return {result: () => result};
    }
    const publish = (receipt:unknown) =>
      reconcilePublication(repo,job.id,command,services,receipt,active,waits.publicationWait,family.position);
    if (claim.stage === "verify" || claim.stage === verificationStage) {
      const items = jobs.scope(command,"reconcile",family.position).items.map(item => item.id);
      return resumePublication({items,assertActive:active,publish}, waits.publicationWait.pending ?? JSON.parse(claim.state_json ?? "null"));
    }
    const scope = jobs.scope(command,"acquire",family.position);
    const items = scope.items.map(item => item.id);
    const store = jobs.store;
    const acquisitionId = command.id, versionId = "version:" + acquisitionId;
    const assertActive = () => {
      active();
      if (store.status(acquisitionId) !== "open") throw new Error("Acquisition closed");
    };
    const seedOnly = scope.action === "reuse";
    const cursor = claim.stage === transferStage
      ? {stage:claim.stage,state_json:JSON.stringify(transferAttachment(claim))} : claim;
    let plan = await selectionPlan(ctx,jobs,command,scope,family,services,cursor,job.id);
    assertActive();
    const {history,attempts,baseline} = plan;
    const checkpoint = selectionCheckpoint(history,baseline);
    const checkCurrent = () => checkBaseline(jobs.scope(command,"acquire",family.position),baseline);
    checkCurrent();
    const registration = () => {
      if (!plan.rankingId) throw new Error("Missing selection checkpoint");
      return {v:3,rankingId:plan.rankingId};
    };
    const currentParts = () => attempts[plan.position]!.parts;
    const pinned = cursor.stage !== discoveryStage(command) && currentParts()[plan.part ?? 0]!;
    function requireDownloadClient(count:number) {
      const {client} = services;
      if (!client.capabilities.canonicalDownloads || !client.capabilities.pausedAdd ||
          !client.sealDownload || (count > 1 && !client.inspectGroup))
        throw Error("Client cannot safely register this download");
    }
    if (pinned && !seedOnly) requireDownloadClient(currentParts().length);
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
    const files = [...new Map(scope.items.flatMap(item => item.files).map(file => [file.id,file])).values()];
    let commit: (() => Transition) | undefined;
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
        item:{transfer,files,checkCurrent,async verify(saved) {
          assertSeedMembers(downloadRoot,saved,await services.client.files(saved.ref));
        }},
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
          commit = () => {
            checkCurrent();
            repo.releaseHealth.assertEligible(release.id,transfer.nativeId);
            record();
            return {to:"done"};
          };
          return "done";
        },
      };
    }
    const adapter = {
      items,assertActive,
      async registration(choice: ReleaseChoice) {
        if (seedOnly) return {seed:seed(choice)};
        const {parts} = choice;
        requireDownloadClient(parts.length);
        const start = plan.part ?? 0;
        const ordered = plan.ordered;
        return {
          parts, start,
          reservation: ordered && {
            read:() => repo.acquisitionParts.get(ordered.id),
            receipt:part => ({writer:ordered.writer,release:part.release.id,transfer:part.transfer.id}),
          },
          prepare(part,index):DownloadStep<BlockedRegistration|null> {
            const {clientId,nativeId} = part.transfer;
            if (services.client.id !== clientId) throw Error("Registration client changed");
            const location = downloadLocation(part.transfer);
            let failure: RejectedRelease | undefined;
            return {
              registered:() => null,
              reject(reason,proof,detail) {
                if (reason === "capacity") failure = new RejectedRelease(reason,part.release.id,nativeId,detail);
                if (!failure || !proof) throw Error("Unresolved registration");
                return new BlockedRegistration(parts[start]!,proof,failure,proof === "bound" ? index : index-1);
              },
              download:{
                client:services.client,acquisitionId:job.id,offerKey:part.release.id,metadata:{infoHash:nativeId},
                pinned:location,
                records:{
                  torrent:(clientId,nativeId) => repo.reuseTorrent({clientId,nativeId}),
                  bindDownload:() => jobs.registerDownload(part,location),
                },
                intent:{location,canonicalDownload:services.client.capabilities.canonicalDownloads},
                layout:{...services.storage,rootId:location.rootId,owner:acquisitionId},
                assertActive() { assertActive(); checkCurrent(); },
                recordPick() {
                  jobs.confirmPart(acquisitionId,part,index,ordered);
                  if (index + 1 < parts.length) {
                    jobs.reservePart(acquisitionId,parts,index+1,ordered);
                    repo.operations.checkpoint(claim,{...registration(),part:index+1},"register");
                  }
                },
                blocked() { failure = blocked(choice); return !!failure; },
                descriptor:async () => (await descriptor(part)).bytes,
                allocation:{operationId:acquisitionId,transferId:part.transfer.id,
                  observe:() => pendingDownload(repo,services,acquisitionId,part),
                },
              },
            };
          },
          rejected: result => result !== null,
          complete({results,assertAssigned}) {
            const rejection = results.at(-1);
            if (rejection) return rejection;
            assertAssigned();
            return choice;
          },
        } satisfies Registration<Selection,BlockedRegistration|null,ReleaseChoice>;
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
          canReplace:() => {
            const members = (option:ReleaseChoice) => option.parts.map(({release,transfer}) =>
              ({key:release.id,hash:transfer.nativeId}));
            return probeReplacement({
              allowed:true,position:plan.position,current:members(choice),members,
              remaining:attempts.slice(plan.position+1),eligible:candidate => !assess(candidate),
              async search(distinct) {
                const choices = rankOffers(scope,family,await services.discover(scope),history,plan.position+1,distinct);
                assertActive();
                checkCurrent();
                return {choices};
              },
              retain:choices => { attempts.splice(plan.position+1,attempts.length,...choices); },
            });
          },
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
          repo.operations.checkpoint(claim,receipt,"verify");
          return receipt;
        });
      },
      async publish(receipt:unknown) {
        commit = await publish(receipt);
        return "done" as const;
      },
    };
    if (![discoveryStage(command),"register",transferStage,"observe"].includes(claim.stage)) throw new Error("Unexpected item job stage");
    const saved = pinned ? {
      key:pinned.release.id, infoHash:pinned.transfer.nativeId, position:plan.position,
      read(position:number) {
        if (claim.stage === transferStage) waits.resumeGroup(currentParts().map(part => part.transfer));
        return attempts[position]!;
      },
    } : undefined;
    return prepared(downloadPlan(repo,history,{
      ...adapter,
      discovery:{resume:checkpoint.cursor,first:plan.position,get end() { return attempts.length; },attempt:(position:number) => position},
      async select(position) {
        plan = {history,attempts,baseline,position};
        const choice = attempts[position]!;
        checkCurrent();
        const rejection = assess(choice);
        if (rejection) return rejection;
        const parts = currentParts();
        return {
          release:choice,
          parts:parts.map(({release,transfer}) => ({key:release.id,infoHash:transfer.nativeId})),
          approval:{
            checkpoint,position,transferId:parts[0].transfer.id,
            pin() {
              checkCurrent();
              if (parts.length > 1) plan.ordered = orderedChoice(job.id,plan.position);
              jobs.reservePart(acquisitionId,parts,0,plan.ordered);
              const {receipt} = saveItemPlan(repo,acquisitionId,plan);
              plan.rankingId = receipt.rankingId;
              repo.operations.checkpoint(claim,receipt,"register");
              if (seedOnly) queueSelectedSeed(repo,job.id,acquisitionId,receipt.rankingId,parts[0].transfer.id,
                parts[0].release.id,parts[0].transfer.nativeId);
              return receipt.rankingId;
            },
          },
        };
      },
      async exhausted() {
        commit = () => {
          store.exhausted(acquisitionId);
          return {to:"done"};
        };
        return "done";
      },
    },{
      registration:claim.stage === "register" ? saved : undefined,
      transfer:claim.stage === transferStage || claim.stage === "observe" ? saved : undefined,
    },{
      groupKey:pinned ? currentParts()[0].release.id : undefined,
      rejection(rejection) {
        const failed = rejection instanceof BlockedRegistration ? rejection.failed : rejection;
        return {offer:failed,save(action) {
          const parts = currentParts();
          const part = parts.findIndex(member => member.release.id === failed.key);
          const member = parts[part];
          if (!member || failed.hash !== undefined && failed.hash !== member.transfer.nativeId)
            throw new Error("Mismatched candidate rejection");
          // An interrupted add only owns a prefix. After registration the
          // whole group must still belong to us, even to reject one member.
          if (plan.ordered) {
            const through = rejection instanceof BlockedRegistration ? rejection.through : parts.length-1;
            if (through >= 0) jobs.assertPartPrefix(acquisitionId,parts,through,plan.ordered);
          }
          const choiceId = orderedChoice(job.id,plan.position).id;
          const {receipt,choice} = saveItemPlan(repo,acquisitionId,plan,{choiceId,part,offer:failed,action});
          repo.operations.checkpoint(claim,receipt,discoveryStage(command));
          return choice;
        }};
      },
    }), () => {
      if (!commit) throw new Error("Missing lifecycle transition");
      return commit;
    });
}
