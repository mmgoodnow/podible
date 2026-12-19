import { verifySeedLayout } from "../media/cross-seed-monitor";
import { executeSeed } from "../media/seed-execution";
import { replacementAvailable } from "@podible/engine/choices";
import { captureReuseFile, captureReuseRoot, reuseCandidate } from "../media/reuse-layout";
import { planContentReuse } from "../media/reuse-plan";
import { prepared, resumePublication, ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { observeTransfers } from "@podible/engine/observation";
import { registerLibraryDownload } from "../media/transfer-manager";
import { submitParts } from "@podible/engine/parts";
import { beginRetirementPass } from "@podible/engine/retirement";
import { candidateRejection, fileClaims } from "@podible/engine/rules";
import { inspectIfPresent } from "../media/torrent-client";
import { downloadLocation, registrationIdentity, observedRegistration, ownedRegistration, retireRegistration, sameFiles } from "../media/transfer-controls";
import { withRegistrationLock } from "../media/torrent-use";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { Transition } from "../db/operations";
import {
  orderedChoice, familyFor, type ReleaseChoice, type Coverage, type ItemCommand,
  type ItemServices, type Registration, type Selection, type Transfer,
} from "../media/item-family";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { transferAttachment, transferStage } from "./transfer-wait";
import { checkBaseline, discoveryStage, restorePlan, saveItemPlan, selectionPlan } from "./item-selection";
import { publicationSnapshot, reconcilePublication } from "./item-publication";
import { verificationStage } from "../media/publication-cursor";
import { admission, selectionCheckpoint } from "./selection";

// The engine must reconcile the pinned call, even when a different part
// disqualified the group. The decision belongs to the failing member.
class BlockedRegistration extends ReconciledRejection {
  constructor(pinned: Selection, proof: "bound" | "absent", readonly failed: RejectedRelease, readonly through:number) {
    super(failed.reason === "capacity" ? "capacity" : "blocked",pinned.release.id,pinned.transfer.nativeId,proof);
  }
}

async function retire(jobs: ItemJobs, command: ItemCommand, services: ItemServices, active: () => void): Promise<Transition> {
  const { workId,id } = command;
  const store = jobs.retirement;
  const review = (transfer:Transfer,due?:number) => ({
    clientId:transfer.clientId,nativeId:transfer.nativeId,due,
    busy:() => store.busy(transfer),
    run:() => retireRegistration(services,{
      transfer,operationId:id,store,workId,assertActive:active,
      seedOnly:() => store.seedOnly(transfer.id),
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
    const {transfer,release} = validate().part;
    const identity = {clientId:transfer.clientId,infoHash:transfer.nativeId};
    return {
      identity,validate,
      acknowledge(binding) {
        if (command.action === "reuse") {
          const seeds = ctx.repo.crossSeed;
          const {command:{operationId}} = seeds.acquisitionSeed(job.id,command.id,transfer.id,release.id,transfer.nativeId);
          const pending = seeds.pendingAdd(operationId);
          if (binding === null) seeds.clearAdd(operationId);
          else if (pending) seeds.recordOptimistic(operationId,pending);
          else if (!seeds.optimisticRegistration(operationId)) throw Error("Missing seed intent");
        }
        ctx.repo.registrations.settleAdd(identity,command.id,false);
      },
      bind:() => {
        const {part,index,ordered} = validate();
        jobs.confirmPart(command.id,part,index,ordered,"settle-add");
        return transfer.id;
      },
      async observe(commit) {
        const row = await inspectIfPresent(services.client,transfer);
        if (row !== null) ownedRegistration(row,transfer,command.action === "reuse");
        commit(row?.ref ?? null);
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
      const result = await retire(jobs,command,services,active);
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
    let plan = await selectionPlan(repo,jobs,command,scope,family,services,cursor,job.id);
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
    const pinned = claim.stage !== discoveryStage(command) && currentParts()[plan.part ?? 0]!;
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
    async function descriptor(part:Selection) {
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
      return cache.resolve(ref,provider);
    }
    async function seed(choice:ReleaseChoice, resume:boolean) {
      const [part] = choice.parts;
      const {release,transfer} = part;
      const {contentRoot,downloadRoot} = services.storage;
      const receipt = repo.crossSeed.acquisitionSeed(job.id,acquisitionId,transfer.id,release.id,transfer.nativeId);
      const {operationId} = receipt.command;
      const registered = repo.crossSeed.optimisticRegistration(operationId);
      const saved = registered ?? repo.crossSeed.pendingAdd(operationId);
      if (resume && !registered) throw Error("Missing seed registration");
      const metainfo = registered ? undefined : await descriptor(part);
      const plan = async () => {
        const candidate = reuseCandidate(metainfo!,part.transfer.nativeId);
        const root = await captureReuseRoot({rootPath:contentRoot,markerName:".podible-content.json"});
        const sources = [];
        for (const file of files) {
          assertActive();
          const source = await captureReuseFile({root,sourceId:file.id,sourcePath:file.path});
          if (source.size !== file.sizeBytes) throw new Error("Seed source changed size");
          sources.push(source);
        }
        return planContentReuse({candidate,sources,policy:{version:1,minReuseRatio:1,maxExtraDownloadBytes:0}});
      };
      if (saved) await verifySeedLayout(ctx,saved,"items",downloadRoot);
      const match = saved?.plan ?? await plan();
      const used = new Set(match.bindings.map(binding => binding.sourceId));
      if (used.size !== files.length || files.some(file => !used.has(file.id))) throw new Error("Reuse requires the exact active files");
      checkCurrent();
      const identity = {clientId:transfer.clientId,infoHash:transfer.nativeId};
      return executeSeed<RejectedRelease | "done",Registration>({
        repo,receipt,reservationId:acquisitionId,client:services.client,identity:transfer,plan:match,active:assertActive,
        layout:saved ? {location:saved.location} : {downloadRoot,rootId:"items"},
        unavailable({reason}) { throw new Error(reason); },
        register:registered ? undefined : {
          prepare(_,wait) {
            if (wait > 0) waits.deferRegistration(wait,registration());
            return undefined;
          },
          async prior(location) {
            checkCurrent();
            repo.registrations.assertWritable(identity);
            const row = await inspectIfPresent(services.client,transfer);
            if (!row) return null;
            registrationIdentity(row,transfer,true);
            if (row.location.rootId !== location.rootId || row.location.relativePath !== location.relativePath ||
                !sameFiles(row.files,files)) throw new Error("Reuse requires the exact active files");
            return row.ref;
          },
          decline(prior) {
            checkCurrent();
            const failure = blocked(choice);
            if (!failure) return;
            repo.transaction(() => {
              if (prior) {
                jobs.confirmPart(acquisitionId,part,0);
                if (!saved) throw Error("Missing seed intent");
                repo.crossSeed.recordOptimistic(operationId,saved);
              } else repo.crossSeed.clearAdd(operationId);
              repo.registrations.settleAdd(identity,acquisitionId,false);
            });
            return new BlockedRegistration(part,prior ? "bound" : "absent",failure,prior ? 0 : -1);
          },
          metainfo:() => metainfo!,
          bind:() => jobs.confirmPart(acquisitionId,part,0),
        },
        async monitor(location) {
          const validate = (row:Registration) => {
            assertActive();
            checkCurrent();
            repo.releaseHealth.assertEligible(release.id,transfer.nativeId);
            registrationIdentity(row,transfer,true);
            if (row.location.rootId !== "items" || row.location.relativePath !== location.relativePath || !sameFiles(row.files,files)) throw new Error("Reuse requires the exact active files");
          };
          const control = (action:Parameters<ItemServices["controlSeed"]>[1]) => (row:Registration) =>
            withRegistrationLock({clientId:transfer.clientId,infoHash:transfer.nativeId},() =>
              services.controlSeed(row,action,current => {
                validate(current);
                if (!row.registrationDigest || row.registrationDigest !== current.registrationDigest ||
                    current.state !== row.state || current.integrityError !== row.integrityError ||
                    current.errorKind !== row.errorKind || current.complete !== row.complete)
                  throw new Error("Seed changed before control");
              }));
          return {
            wait:waits.group([transfer],registration()),
            start:control("start"), pause:control("pause"), mismatch:control("reject-mismatch"),
            async read() {
              const row = await inspectIfPresent(services.client,transfer);
              if (!row) throw new Error("Seed registration disappeared");
              validate(row);
              return row;
            },
          };
        },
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
      });
    }
    const adapter = {
      items,assertActive,
      async attach(choice: ReleaseChoice) {
        if (seedOnly) return seed(choice,false);
        const {parts} = choice;
        const start = plan.part ?? 0;
        const ordered = plan.ordered;
        const {results,assertAssigned} = await submitParts({
          parts, start,
          reservation: ordered && {
            read:() => repo.acquisitionParts.get(ordered.id),
            receipt:part => ({writer:ordered.writer,release:part.release.id,transfer:part.transfer.id}),
          },
          async submit(part,index,assertCurrent) {
            const {clientId,nativeId} = part.transfer;
            if (services.client.id !== clientId) throw Error("Registration client changed");
            const identity = {clientId,infoHash:nativeId};
            const guard = () => {
              assertActive();
              checkCurrent();
              assertCurrent();
            };
            const confirm = () => {
              assertCurrent();
              jobs.confirmPart(acquisitionId,part,index,ordered);
              if (index + 1 < parts.length) {
                jobs.reservePart(acquisitionId,parts,index+1,ordered);
                repo.operations.checkpoint(claim,{...registration(),part:index+1},"register");
              }
            };
            const location = downloadLocation(part.transfer);
            let failure: RejectedRelease | undefined;
            const receipt = await registerLibraryDownload(repo,{
              client:services.client,operationId:acquisitionId,metadata:{infoHash:nativeId},
              intent:{location},layout:{...services.storage,rootId:location.rootId,owner:acquisitionId},
              assertActive:guard,bind:confirm,
              blocked() { failure = blocked(choice); return !!failure; },
              descriptor:()=>descriptor(part),
              async observe() {
                const prior = await inspectIfPresent(services.client,part.transfer);
                if (!prior) return null;
                const {ref} = ownedRegistration(prior,part.transfer,false);
                return {clientId:ref.clientId,nativeId:ref.nativeId};
              },
            });
            if ("ref" in receipt) return null;
            if ("noSpace" in receipt) failure = new RejectedRelease("capacity",part.release.id,nativeId,receipt.noSpace);
            if (!failure || !receipt.reconciliation) throw Error("Unresolved registration");
            return new BlockedRegistration(parts[start]!,receipt.reconciliation,failure,
              receipt.reconciliation === "bound" ? index : index-1);
          },
          rejected: result => result !== null,
        });
        const rejection = results.at(-1);
        if (rejection) return rejection;
        assertAssigned();
        return choice;
      },
      async download(choice: ReleaseChoice) {
        const {parts} = choice;
        const prior = blocked(choice);
        if (prior) return prior;
        const transfers = parts.map(part => part.transfer);
        if (seedOnly) return seed(choice,true);
        const wait = waits.group(transfers,registration());
        const next = await observeTransfers({
          parts,wait,
          read:async () => parts.length === 1
            ? [await inspectIfPresent(services.client,parts[0].transfer)] : services.client.inspectGroup(transfers),
          validate:(part,row) => observedRegistration(row,part.transfer,false),
          blocked:() => { checkCurrent(); return blocked(choice); },
          online:ctx.downloadNetworkAvailable,assertActive,
          canReplace:() => {
            const members = (option:ReleaseChoice) => option.parts.map(({release,transfer}) =>
              ({key:release.id,hash:transfer.nativeId}));
            return replacementAvailable({
              allowed:true,position:plan.position,current:members(choice),members,
              remaining:attempts.slice(plan.position+1),eligible:candidate => !assess(candidate),
            });
          },
        });
        if (next instanceof RejectedRelease) return next;
        if (next.kind !== "complete")
          return new RejectedRelease(next.kind,next.part.release.id,next.part.transfer.nativeId);
        return {ready:[{choice,rows:next.rows}]};
      },
      async inspect({choice,rows}: {choice: ReleaseChoice; rows: Registration[]}) {
        const files = rows.flatMap(row => row.files);
        const claim = fileClaims(items, files, file => file.id, { multipart: true });
        const coverage = claim.complete(family.coverage(scope, files));
        const { sources, unused } = claim.sources(choice.parts.map(({release,transfer},index) => ({
          transferId: transfer.id, releaseId: release.id, files: rows[index]!.files,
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
          for (const {release,transfer} of parts)
            repo.releaseHealth.assertEligible(release.id,transfer.nativeId);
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
    return prepared({
      ...adapter,
      admission:admission(repo),
      discovery:{resume:checkpoint.cursor,first:plan.position,end:attempts.length,attempt:(position:number) => position},
      checkpoints:{
        isBlocked: source => repo.releaseHealth.isOfferBlocked(source),
        registration:claim.stage === "register" ? saved : undefined,
        transfer:claim.stage === transferStage || claim.stage === "observe" ? saved : undefined,
      },
      recovery: {
        transaction: decide => repo.transaction(decide),
        substitution:"allowed",
        record(rejection,action) {
          const failed = rejection instanceof BlockedRegistration ? rejection.failed : rejection;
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
          const receipt = saveItemPlan(repo,acquisitionId,plan,{choiceId,part,offer:failed,action});
          repo.operations.checkpoint(claim,receipt,discoveryStage(command));
          return action;
        },
      },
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
              const receipt = saveItemPlan(repo,acquisitionId,plan);
              plan.rankingId = receipt.rankingId;
              repo.operations.checkpoint(claim,receipt,"register");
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
    }, () => {
      if (!commit) throw new Error("Missing lifecycle transition");
      return commit;
    });
}
