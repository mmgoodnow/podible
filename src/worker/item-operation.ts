import { fulfill, prepared, ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { downloadComplete, scheduleObservation } from "@podible/engine/observation";
import { readPartSnapshot, submitParts } from "@podible/engine/parts";
import { beginRetirementPass } from "@podible/engine/retirement";
import { exactCoverage } from "@podible/engine/activation";
import { candidateRejection } from "@podible/engine/rules";
import { observedRegistration, ownedRegistration, retireRegistration, sameFiles } from "../media/transfer-controls";
import { withRegistrationLock } from "../media/torrent-use";
import { jobKey, type ItemJobs } from "../db/lifecycle/item-jobs";
import type { Transition } from "../db/operations";
import {
  choiceParts, orderedChoice, familyFor, itemCommand, type ReleaseChoice, type Coverage, type ItemCommand,
  type ItemServices, type Registration, type Selection, type Transfer,
} from "../media/item-family";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "./context";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { transferAttachment, transferStage } from "./transfer-wait";
import { checkBaseline, restorePlan, saveItemPlan, selectionPlan, type ItemRejection } from "./item-selection";
import { publicationSnapshot, reconcilePublication } from "./item-publication";
import { verificationStage } from "../media/publication-cursor";

// The engine must reconcile the pinned call, even when a different part
// disqualified the group. The decision belongs to the failing member.
class BlockedRegistration extends ReconciledRejection {
  constructor(pinned: Selection, proof: "bound" | "absent", readonly failed: RejectedRelease, readonly through:number) {
    super("blocked",pinned.release.id,pinned.transfer.nativeId,proof);
  }
}

async function retire(jobs: ItemJobs, command: ItemCommand, services: ItemServices, active: () => void): Promise<Transition> {
  const { workId,id } = command;
  const store = jobs.retirement;
  const review = (transfer:Transfer,pending:boolean) => ({
    clientId:transfer.clientId,nativeId:transfer.nativeId,
    run:() => retireRegistration(services,{
      transfer,operationId:id,pending,assertActive:active,
      seedOnly:() => store.seedOnly(transfer.id),
      files:() => jobs.registrationFiles(transfer.id),
      claim:authorize => store.claim(workId,transfer.id,id,new Date().toISOString(),authorize),
      finish:() => store.finish(workId,transfer.id,id,new Date().toISOString()),
    }),
  });
  const pass = await beginRetirementPass(store.pending(workId,id).map(transfer => review(transfer,true)));
  active();
  for (const {transfer,due} of store.reviews(workId))
    await pass.consider({...review(transfer,false),due,busy:() => store.busy(transfer)});
  return pass.deadline === null ? {to:"done"} : {to:"waiting",stage:"retire",deadline:pass.deadline};
}

function authorize({repo,itemServices:services}: WorkerContext, job: JobRow) {
  const command = itemCommand.parse(JSON.parse(job.payload_json ?? "null"));
  if (!services || repo.jobDedupeKey(job.id) !== jobKey(command.id)) throw new Error("Unconfigured item job");
  const jobs = repo.itemJobs;
  jobs.assertJob(job.id,command);
  const family = familyFor(services.families,jobs.family(command.workId));
  return {command,jobs,family,services};
}

export const itemAcquisition: AcquisitionAdapter = {
  failure:"item-lifecycle-failed",
  settlement({ctx,claim,job,active}) {
    const { jobs, command, services, family } = authorize(ctx,job);
    // New demand may already have published a replacement. The old call still needs an answer.
    const validate = () => {
      active();
      jobs.assertJob(job.id,command);
      const scope = jobs.scope(command,"settle-add",family.position);
      const plan = restorePlan(ctx.repo,jobs,command,scope,claim,job.id);
      return choiceParts(plan.attempts[plan.position]!)[plan.part ?? 0]!.transfer;
    };
    const transfer = validate();
    return {
      identity:{clientId:transfer.clientId,infoHash:transfer.nativeId},validate,
      async observe(commit) {
        const row = await services.observe(transfer);
        if (row !== null) ownedRegistration(row,transfer,command.action === "reuse");
        commit();
      },
    };
  },
  plan(scope,waits) { return fulfill(() => itemInputs(scope,waits)); },
};

async function itemInputs({ctx,claim,job,active}: Parameters<AcquisitionAdapter["plan"]>[0], waits: Parameters<AcquisitionAdapter["plan"]>[1]) {
    const { repo } = ctx;
    const { jobs,command,family,services } = authorize(ctx,job);
    if (command.action === "retire") {
      const result = await retire(jobs,command,services,active);
      return {result: () => result};
    }
    if (claim.stage === "verify" || claim.stage === verificationStage)
      return {result: await reconcilePublication(repo,job.id,command,services,claim,active,waits.publicationWait,family.position)};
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
    const plan = await selectionPlan(repo,jobs,command,scope,family,services,cursor,job.id);
    assertActive();
    const checkCurrent = () => checkBaseline(jobs.scope(command,"acquire",family.position),plan.baseline);
    checkCurrent();
    let state = plan.rankingId ? {v:3,rankingId:plan.rankingId} : plan;
    const decision = (choice: Selection, rejected?: ItemRejection) => {
      const ref = saveItemPlan(repo,acquisitionId,plan,rejected);
      store.decision(acquisitionId,{
        releaseId:choice.release.id,transferId:choice.transfer.id,cursor:ref.rankingId,...rejected,
        rankingId:ref.rankingId,position:rejected ? plan.position - 1 : plan.position,
      });
      state = ref;
    };
    if (claim.stage !== "discover" && !store.lastDecision(acquisitionId)) {
      repo.transaction(() => {
        decision(plan.attempts[plan.position]!);
        repo.operations.checkpoint(claim,state,claim.stage);
      });
    }
    const chosen = plan.attempts[plan.position];
    const pinned = chosen && choiceParts(chosen)[plan.part ?? 0];
    const blocked = (choice: ReleaseChoice) => {
      const part = choiceParts(choice).find(({release,transfer}) =>
        repo.releaseHealth.isOfferBlocked({key:release.id,infoHash:transfer.nativeId}));
      return part && new RejectedRelease("blocked",part.release.id,part.transfer.nativeId);
    };
    const assess = (choice: ReleaseChoice, coverage?: Coverage) => {
      const failure = blocked(choice);
      if (failure) return failure;
      if (seedOnly) return;
      for (const item of scope.items) {
        const evidence = coverage
          ? { phase:"imported" as const,files:coverage.find(row => row.itemId === item.id)!.files }
          : { phase:"release" as const };
        const reason = candidateRejection(evidence.phase,scope.action === "upgrade",family.assess(item,choice,evidence));
        if (reason) return new RejectedRelease(reason,choice.release.id);
      }
    };
    const files = [...new Map(scope.items.flatMap(item => item.files).map(file => [file.id,file])).values()];
    let commit: (() => Transition) | undefined;
    const adapter = {
      items,assertActive,
      async attach(choice: ReleaseChoice) {
        const parts = choiceParts(choice);
        const start = choice === chosen && claim.stage === "register" ? plan.part ?? 0 : 0;
        const key = plan.position === 0 ? acquisitionId : acquisitionId + ":" + plan.position;
        const ordered = plan.ordered;
        const {results,assertAssigned} = await submitParts({
          parts, start,
          reservation: ordered && {
            role:"inline",read:() => repo.acquisitionParts.get(ordered.id),
            receipt:part => ({writer:ordered.writer,release:part.release.id,transfer:part.transfer.id}),
          },
          before(_part,index) {
            if (index === start) return; // Already pinned by select or the interrupted call.
            repo.transaction(() => {
              assertActive();
              checkCurrent();
              jobs.attachPart(acquisitionId,parts,index,plan.ordered);
              repo.operations.checkpoint(claim,{...state,part:index},"register");
            });
          },
          async submit(part,index,assertCurrent) {
            const {clientId,nativeId} = part.transfer;
            return withRegistrationLock({clientId,infoHash:nativeId},async () => {
              assertActive();
              const prior = await services.observe(part.transfer);
              assertActive();
              checkCurrent();
              assertCurrent();
              if (prior) ownedRegistration(prior,part.transfer,seedOnly);
              const failure = blocked(choice);
              if (failure) return new BlockedRegistration(parts[start]!,prior || index > start ? "bound" : "absent",failure,index);
              if (!prior) {
                const effect = index ? key + ":part:" + index : key;
                await services.register(part,seedOnly
                  ? {key:effect,mode:"seed-only",files} : {key:effect,mode:"download"});
              }
              return null;
            });
          },
          rejected: result => result !== null,
        });
        const rejection = results.at(-1);
        if (rejection) return rejection;
        assertAssigned();
        return choice;
      },
      async download(choice: ReleaseChoice) {
        const parts = choiceParts(choice);
        const prior = blocked(choice);
        if (prior) return prior;
        const transfers = parts.map(part => part.transfer);
        const saved = waits.subscribeGroup(transfers,state);
        const snapshot = await readPartSnapshot(parts,async () => parts.length === 1
          ? [await services.observe(choice.transfer)] : services.observeGroup(transfers),
          (part,row) => observedRegistration(row,part.transfer,seedOnly));
        assertActive();
        checkCurrent();
        const failure = blocked(choice);
        if (failure) return failure;
        const missing = snapshot.lastIndexOf(null);
        if (missing !== -1) {
          const part = parts[missing]!;
          return new RejectedRelease("missing-transfer",part.release.id,part.transfer.nativeId);
        }
        const rows = snapshot.filter(row => row !== null);
        if (!rows.every(downloadComplete)) {
          const members = rows.map((seen,index) => ({seen,previous:saved[index]}));
          const next = await scheduleObservation(members,{online:ctx.downloadNetworkAvailable,assertActive,
            canReplace:() => seedOnly || plan.attempts.slice(plan.position+1).some(candidate => !assess(candidate)),
          });
          if (next.stalled !== undefined) {
            const part = parts[next.stalled]!;
            return new RejectedRelease("stalled",part.release.id,part.transfer.nativeId);
          }
          return waits.parkGroup(next.saved,next.delay);
        }
        if (seedOnly) {
          if (!sameFiles(rows[0]!.files,files)) throw new Error("Reuse requires the exact active files");
          commit = () => {
            checkCurrent();
            repo.releaseHealth.assertEligible(choice.release.id,choice.transfer.nativeId);
            store.reuse(acquisitionId,choice.transfer.id,files.map(f => f.id));
            return {to:"done"};
          };
          return "done" as const;
        }
        return { choice,rows };
      },
      async inspect({choice,rows}: {choice: ReleaseChoice; rows: Registration[]}) {
        const files = rows.flatMap(row => row.files);
        const inventory = new Map(files.map(file => [file.id,file]));
        if (inventory.size !== files.length) throw new Error("Duplicate file identity");
        const coverage = family.coverage(scope,files).map(({itemId,fileIds}) => ({
          itemId,files:fileIds.map(id => {
            const file = inventory.get(id);
            if (!file) throw new Error("Unknown inspected file");
            return file;
          }),
        }));
        if (!exactCoverage(items,coverage.map(c => c.itemId)) || coverage.some(c => !c.files.length ||
            new Set(c.files.map(file => file.id)).size !== c.files.length))
          throw new Error("Incomplete or ambiguous item coverage");
        const used = new Set(coverage.flatMap(item => item.files.map(file => file.id)));
        const sources = choiceParts(choice).map(({release,transfer},index) => ({
          transferId:transfer.id, releaseId:release.id,
          fileIds:rows[index]!.files.map(file => file.id).filter(id => used.has(id)),
        }));
        const unused = sources.find(source => !source.fileIds.length);
        if (unused) return new RejectedRelease("coverage",unused.releaseId);
        return assess(choice,coverage) ?? {
          transferId:choice.transfer.id,releaseId:choice.release.id,items:coverage,
          sources:sources.length > 1 ? sources : undefined,
        };
      },
      async stageForPublication(evidence: Omit<Parameters<typeof store.stage>[0],"versionId"|"acquisitionId">) {
        commit = () => {
          checkCurrent();
          const parts = choiceParts(plan.attempts[plan.position]!);
          if (parts.length > 1) jobs.assertPartPrefix(acquisitionId,parts,parts.length - 1,plan.ordered);
          for (const {release,transfer} of parts)
            repo.releaseHealth.assertEligible(release.id,transfer.nativeId);
          store.stage({acquisitionId,versionId,...evidence});
          if (plan.ordered) repo.acquisitionParts.linkVersion(plan.ordered.id,job.id,versionId);
          const {seal} = publicationSnapshot(repo,job.id,acquisitionId,versionId,items);
          return {to:"ready",stage:"verify",state:{v:4,versionId,baseline:plan.baseline,seal}};
        };
        return "done" as const;
      },
    };
    if (!["discover","register",transferStage,"observe"].includes(claim.stage)) throw new Error("Unexpected item job stage");
    const saved = chosen && pinned && {
      key:pinned.release.id, infoHash:pinned.transfer.nativeId, position:plan.position,
      read() {
        if (claim.stage === transferStage) waits.resumeGroup(choiceParts(chosen).map(part => part.transfer));
        return chosen;
      },
    };
    return prepared({
      ...adapter,
      discovery:{
        first:plan.position, end:plan.attempts.length, attempt:position => plan.attempts[position]!,
      },
      checkpoints:{
        isBlocked: source => repo.releaseHealth.isOfferBlocked(source),
        registration:claim.stage === "register" ? saved : undefined,
        transfer:claim.stage === transferStage || claim.stage === "observe" ? saved : undefined,
      },
      recovery: {
        transaction: decide => repo.transaction(decide),
        substitution:"allowed",
        record(rejection,action) {
          const choice = plan.attempts[plan.position];
          const failed = rejection instanceof BlockedRegistration ? rejection.failed : rejection;
          const parts = choice ? choiceParts(choice) : [];
          const part = parts.findIndex(member => member.release.id === failed.key);
          const member = parts[part];
          if (!member || failed.hash !== undefined && failed.hash !== member.transfer.nativeId)
            throw new Error("Mismatched candidate rejection");
          // An interrupted add only owns a prefix. After registration the
          // whole group must still belong to us, even to reject one member.
          if (plan.ordered) jobs.assertPartPrefix(acquisitionId,parts,
            rejection instanceof BlockedRegistration ? rejection.through : parts.length - 1,plan.ordered);
          const choiceId = orderedChoice(job.id,plan.position).id;
          plan.position++;
          plan.ordered = undefined;
          decision(member,{choiceId,part,reason:failed.reason,action});
          repo.operations.checkpoint(claim,state,"discover");
          return action;
        },
      },
      async select(choice) {
        checkCurrent();
        const rejection = assess(choice);
        if (rejection) return rejection;
        repo.transaction(() => {
          const parts = choiceParts(choice);
          if (parts.length > 1) plan.ordered = orderedChoice(job.id,plan.position);
          jobs.attachPart(acquisitionId,parts,0,plan.ordered);
          decision(choice);
          repo.operations.checkpoint(claim,state,"register");
        });
        return choice;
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
