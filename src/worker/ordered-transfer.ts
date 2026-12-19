import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { assertReadable } from "@podible/engine/observation";
import { allocatedDownload, inspectPinnedDownload, requireDownloadClient, type DownloadStep } from "../media/transfer-manager";
import { registeredMember, sealedSources, type Watch } from "../media/download-observation";
import { downloadLocation, observedRegistration } from "../media/transfer-controls";
import { verifySeedLayout } from "../media/cross-seed-monitor";
import { captureReuseFile, captureReuseRoot } from "../media/reuse-layout";
import { inspectIfPresent } from "../media/torrent-client";
import type { ReleaseChoice, Selection } from "../media/item-family";
import type { Scope } from "./acquisition-operation";
import { authorize, blockedChoice } from "./member-import";
import type { CompletedChoice, OrderedInput, OrderedOffers } from "./acquisition-input";
import { assignedGroup, type SelectedSeed } from "./download-plan";
import { restorePlan } from "./selection";

// Reconcile the pinned call, but charge the refusal to the offending member.
export class BlockedRegistration extends ReconciledRejection {
  constructor(pinned:Selection, proof:"bound"|"absent", readonly failed:RejectedRelease, readonly through:number) {
    super(failed.reason === "capacity" ? "capacity" : "blocked",pinned.release.id,pinned.transfer.nativeId,proof);
  }
}

function selectedSeed({ctx:{repo},job}:Scope, acquisition:string, {transfer,release}:Selection) {
  const receipt = repo.crossSeed.selectedReceipt(job.id,transfer.id);
  if (!receipt || receipt.command.acquisitionId !== acquisition || receipt.offerKey !== release.id ||
      receipt.advertisedHash !== transfer.nativeId) throw Error("Seed selection changed");
  return receipt;
}

export function orderedSettlement(turn:Scope):import("./settle-add").RegistrationCheck {
  const {ctx,claim,job} = turn;
  const {jobs,command,services,family,active} = authorize(turn);
  const {repo} = ctx, seeds = repo.crossSeed;
  const validate = () => {
    active();
    const scope = jobs.scope(command,"settle-add",family.position);
    const plan = restorePlan(repo,jobs,command,scope,claim,job.id);
    const index = plan.part ?? 0;
    return {part:plan.attempts[plan.position]!.parts[index]!,index,ordered:plan.ordered};
  };
  const {part} = validate();
  const {transfer} = part;
  const seed = command.action === "reuse" ? selectedSeed(turn,command.id,part).command.operationId : undefined;
  const pin = seed ? undefined : allocatedDownload(repo,services,command.id,part);
  return {
    identity:{clientId:transfer.clientId,infoHash:transfer.nativeId},validate,operationId:command.id,requirePriorHold:false,
    acknowledge(binding) {
      if (!seed) return;
      const pending = seeds.pendingAdd(seed);
      if (binding === null) seeds.clearAdd(seed);
      else if (pending) seeds.recordOptimistic(seed,pending);
      else if (!seeds.optimisticRegistration(seed)) throw Error("Missing seed intent");
    },
    bind(ref) {
      const current = validate();
      if (pin) pin.records.bindDownload();
      jobs.confirmPart(command.id,current.part,current.index,current.ordered,"settle-add");
      return transfer.id;
    },
    async observe() {
      if (pin) return inspectPinnedDownload({...pin,assertActive:active},pin.pinned,pin.metadata);
      if (!seed) throw Error("Missing seed intent");
      const saved = seeds.pendingAdd(seed) ?? seeds.optimisticRegistration(seed);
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

export function orderedTransfer(input:OrderedInput, {plan,current,guard:checkCurrent,canReplace}:OrderedOffers) {
  const {turn,services,jobs,scope,command:{id:acquisitionId},assertActive} = input;
  const {ctx,journal,waits,job} = turn;
  const {repo} = ctx;
  const seedOnly = scope.action === "reuse";
  const blocked = (choice:ReleaseChoice) => blockedChoice(input,choice);
  if (journal.phase && !seedOnly) requireDownloadClient(services.client,current().length);
  function registration() {
    if (!plan.rankingId) throw Error("Missing selection checkpoint");
    return {v:3,rankingId:plan.rankingId};
  }
  const descriptors = new WeakMap<Selection,ReturnType<typeof repo.registrationCache.pinned>>();
  async function descriptor(part:Selection) {
    const known = descriptors.get(part);
    if (known) return known;
    const {provider,externalId} = part.release;
    const hash = part.transfer.nativeId, cache = repo.registrationCache;
    let ref = cache.registration(provider,hash);
    if (!ref) {
      const torrentBytes = await services.metainfo(part);
      assertActive();
      checkCurrent();
      ref = cache.registration(provider,hash,{torrentBytes,providerGuid:externalId,url:""});
    }
    if (!ref) throw Error("Cannot pin registration metadata");
    const saved = cache.pinned(ref,provider);
    descriptors.set(part,saved);
    return saved;
  }
  function seed(choice:ReleaseChoice):SelectedSeed {
    const [part] = choice.parts;
    const {release,transfer} = part;
    const {contentRoot,downloadRoot} = services.storage;
    const files = [...new Map(scope.items.flatMap(item => item.files).map(file => [file.id,file])).values()];
    return {
      receipt:selectedSeed(turn,acquisitionId,part),reservationId:acquisitionId,client:services.client,
      active:assertActive,item:{transfer,files,checkCurrent},
      sourceBlocked:id => repo.releaseHealth.isLibraryFileBlocked(id),
      offer:{key:release.id,infoHash:transfer.nativeId},
      metadata:async () => (await descriptor(part)).bytes,
      storage:async () => ({downloadRoot,rootId:"items"}),
      async sources() {
        const root = await captureReuseRoot({rootPath:contentRoot,markerName:".podible-content.json"});
        const sources = [];
        for (const file of files) {
          assertActive();
          const source = await captureReuseFile({root,sourceId:file.id,sourcePath:file.path});
          if (source.size !== file.sizeBytes) throw Error("Seed source changed size");
          sources.push(source);
        }
        return sources;
      },
      unavailable({reason}) { throw Error(reason); },
      prepare(_,wait) { if (wait > 0) waits.deferRegistration(wait,registration()); },
      async decline() {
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

  return {
    async registration(choice:ReleaseChoice) {
      if (seedOnly) return {seed:seed(choice)};
      const {parts} = choice;
      requireDownloadClient(services.client,parts.length);
      const {ordered,confirmed=0,part:start=0} = plan;
      return assignedGroup<Selection,null,ReleaseChoice>({
        parts,prefix:ordered ? parts.slice(0,confirmed).map(() => null) : [],
        reservation:ordered && {
          read:() => repo.acquisitionParts.get(ordered.id),
          receipt:({release,transfer}) => ({writer:ordered.writer,release:release.id,transfer:transfer.id}),
        },
        prepare(part,index):DownloadStep<RejectedRelease|null> {
          const pin = allocatedDownload(repo,services,acquisitionId,part);
          let failure:RejectedRelease|undefined;
          return {
            registered:() => null,
            reject(reason,proof,detail) {
              if (reason === "capacity") failure = new RejectedRelease(reason,part.release.id,part.transfer.nativeId,detail);
              if (!failure || !proof) throw Error("Unresolved registration");
              return new BlockedRegistration(parts[start]!,proof,failure,proof === "bound" ? index : index-1);
            },
            download:{
              ...pin,acquisitionId:job.id,offerKey:part.release.id,
              intent:{location:pin.pinned,canonicalDownload:true},
              assertActive() { assertActive(); checkCurrent(); },
              descriptor:async () => (await descriptor(part)).bytes,
              blocked() { failure = blocked(choice); return !!failure; },
              recordPick() {
                jobs.confirmPart(acquisitionId,part,index,ordered);
                if (index+1 === parts.length) return;
                jobs.reservePart(acquisitionId,parts,index+1,ordered);
                journal.registration({...registration(),part:index+1});
              },
            },
          };
        },
      },()=>choice);
    },
    async observation(choice:ReleaseChoice) {
      const failure = blocked(choice);
      if (failure) return failure;
      if (seedOnly) return {seed:seed(choice)};
      const members = choice.parts.map(part => registeredMember({
        client:services.client,storage:services.storage,ref:part.transfer,key:part.release.id,
        metadata:async () => (await descriptor(part)).metadata,
        assertActive() {
          assertActive();
          checkCurrent();
          jobs.assertDownload(acquisitionId,part,downloadLocation(part.transfer));
          if (blocked(choice)) throw Error("Download no longer eligible");
        },
      }));
      return {
        parts:members,wait:waits.group(choice.parts.map(part => part.transfer),registration()),
        blocked:() => { checkCurrent(); return blocked(choice); },
        online:ctx.downloadNetworkAvailable,assertActive,canReplace,
        completed:(rows,receipts) => [{choice,sources:sealedSources(rows,receipts,members.length)}],
      } satisfies Watch<typeof members[number],CompletedChoice>;
    },
  };
}
