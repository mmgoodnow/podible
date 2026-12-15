import { acquire, ReconciledBlock, RejectedRelease } from "@podible/engine/acquisition";
import { exactCoverage } from "@podible/engine/activation";
import { candidateRejection } from "@podible/engine/rules";
import { ownedRegistration, retireRegistration, sameFiles } from "../media/transfer-controls";
import { withRegistrationLock } from "../media/torrent-use";
import { pastRequestGrace } from "@podible/engine/retention";
import { jobKey, type ItemJobs } from "../db/lifecycle/item-jobs";
import type { Transition } from "../db/operations";
import {
  familyFor, itemCommand, type Coverage, type ItemCommand,
  type ItemServices, type Registration, type Selection,
} from "../media/item-family";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "./context";
import type { AcquisitionAdapter } from "./acquisition-operation";
import { transferAttachment, transferStage } from "./transfer-wait";
import { checkBaseline, restorePlan, saveItemPlan, selectionPlan } from "./item-selection";
import { publicationSnapshot, reconcilePublication } from "./item-publication";
import { verificationStage } from "../media/publication-cursor";

async function retire(jobs: ItemJobs, command: ItemCommand, services: ItemServices, active: () => void): Promise<Transition> {
  const { workId,id } = command;
  const store = jobs.retirement;
  const wait = { to:"waiting",stage:"retire",deadline:Date.now()+3_600_000 } as const;
  const pending = store.pending(workId,id);
  const withdrawals = jobs.withdrawals(workId);
  if (!pending.length) {
    if (withdrawals.includes(null)) return {to:"done"};
    if (!pastRequestGrace(withdrawals,Date.now())) return wait;
  }
  let deferred = false;
  for (const transfer of pending.length ? pending : store.candidates(workId)) {
    if (!pending.length && store.busy(transfer)) {
      deferred = true;
      continue;
    }
    const removed = await retireRegistration(services,{
      transfer,operationId:id,pending:pending.length > 0,assertActive:active,
      seedOnly:() => store.seedOnly(transfer.id),
      files:() => jobs.registrationFiles(transfer.id),
      claim:authorize => store.claim(workId,transfer.id,id,new Date().toISOString(),
        prior => pastRequestGrace(jobs.withdrawals(workId),Date.now()) ? authorize(prior) : null),
      finish:() => store.finish(workId,transfer.id,id,new Date().toISOString()),
    });
    if (!removed) deferred = true;
  }
  if (pending.length && !deferred) return {to:"ready",stage:"retire"};
  return deferred ? wait : {to:"done"};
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
    const { jobs, command, services } = authorize(ctx,job);
    // New demand may already have published a replacement. The old call still needs an answer.
    const validate = () => {
      active();
      jobs.assertJob(job.id,command);
      const scope = jobs.scope(command,"settle-add");
      const plan = restorePlan(ctx.repo,jobs,command,scope,claim);
      return plan.attempts[plan.position]!.transfer;
    };
    const transfer = validate();
    return {
      identity:{clientId:transfer.clientId,infoHash:transfer.nativeId},validate,
      async observe() {
        const row = await services.observe(transfer);
        if (row !== null) ownedRegistration(row,transfer,command.action === "reuse");
      },
    };
  },
  async run({ctx,claim,job,active},waits) {
    const { repo } = ctx;
    const { jobs,command,family,services } = authorize(ctx,job);
    if (command.action === "retire") return retire(jobs,command,services,active);
    if (claim.stage === "verify" || claim.stage === verificationStage)
      return reconcilePublication(repo,command,services,claim,active,waits.publicationWait);
    const scope = jobs.scope(command);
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
    const plan = await selectionPlan(repo,jobs,command,scope,family,services,cursor);
    assertActive();
    const checkCurrent = () => checkBaseline(jobs.scope(command),plan.baseline);
    checkCurrent();
    let state = plan.rankingId ? {v:3,rankingId:plan.rankingId} : plan;
    const decision = (choice: Selection, reason?: string, action?: "next" | "stop") => {
      const ref = saveItemPlan(repo,acquisitionId,plan);
      store.decision(acquisitionId,{
        releaseId:choice.release.id,transferId:choice.transfer.id,cursor:ref.rankingId,reason,action,
        rankingId:ref.rankingId,position:reason ? plan.position - 1 : plan.position,
      });
      state = ref;
    };
    if (claim.stage !== "discover" && !store.lastDecision(acquisitionId)) {
      repo.transaction(() => {
        decision(plan.attempts[plan.position]!);
        repo.operations.checkpoint(claim,state,claim.stage);
      });
    }
    const assess = (choice: Selection, coverage?: Coverage) => {
      if (repo.releaseHealth.isOfferBlocked({key:choice.release.id,infoHash:choice.transfer.nativeId}))
        return new RejectedRelease("blocked",choice.release.id);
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
      async attach(choice: Selection) {
        const {clientId,nativeId} = choice.transfer;
        return withRegistrationLock({clientId,infoHash:nativeId},async () => {
          assertActive();
          const prior = await services.observe(choice.transfer);
          assertActive();
          checkCurrent();
          if (prior) ownedRegistration(prior,choice.transfer,seedOnly);
          if (repo.releaseHealth.isOfferBlocked({key:choice.release.id,infoHash:nativeId}))
            return new ReconciledBlock(choice.release.id,nativeId,prior ? "bound" : "absent");
          if (!prior) {
            const key = plan.position === 0 ? acquisitionId : acquisitionId + ":" + plan.position;
            await services.register(choice,seedOnly ? { key,mode:"seed-only",files } : { key,mode:"download" });
          }
          return choice;
        });
      },
      async download(choice: Selection) {
        waits.observeRegistration(choice.transfer,state);
        const row = await services.observe(choice.transfer);
        if (!row || !ownedRegistration(row,choice.transfer,seedOnly).complete)
          return waits.waitForSignal(5000);
        if (seedOnly) {
          if (!sameFiles(row.files,files)) throw new Error("Reuse requires the exact active files");
          commit = () => {
            checkCurrent();
            repo.releaseHealth.assertEligible(choice.release.id,choice.transfer.nativeId);
            store.reuse(acquisitionId,choice.transfer.id,files.map(f => f.id));
            return {to:"done"};
          };
          return "done" as const;
        }
        return { ...row, choice };
      },
      async inspect(row: Registration & { choice: Selection }) {
        const inventory = new Map(row.files.map(file => [file.id,file]));
        if (inventory.size !== row.files.length) throw new Error("Duplicate file identity");
        const coverage = family.coverage(scope,row.files).map(({itemId,fileIds}) => ({
          itemId,files:fileIds.map(id => {
            const file = inventory.get(id);
            if (!file) throw new Error("Unknown inspected file");
            return file;
          }),
        }));
        if (!exactCoverage(items,coverage.map(c => c.itemId)) || coverage.some(c => !c.files.length ||
            new Set(c.files.map(file => file.id)).size !== c.files.length))
          throw new Error("Incomplete or ambiguous item coverage");
        return assess(row.choice,coverage) ?? { transferId:row.transfer.id,releaseId:row.choice.release.id,items:coverage };
      },
      async stageForPublication(evidence: {transferId:string;releaseId:string;items:Coverage}) {
        commit = () => {
          checkCurrent();
          repo.releaseHealth.assertEligible(evidence.releaseId,plan.attempts[plan.position]!.transfer.nativeId);
          store.stage({acquisitionId,versionId,...evidence});
          const {seal} = publicationSnapshot(jobs,acquisitionId,versionId,items);
          return {to:"ready",stage:"verify",state:{v:3,versionId,baseline:plan.baseline,seal}};
        };
        return "done" as const;
      },
    };
    if (!["discover","register",transferStage,"observe"].includes(claim.stage)) throw new Error("Unexpected item job stage");
    const chosen = plan.attempts[plan.position];
    const saved = chosen && {
      key:chosen.release.id, infoHash:chosen.transfer.nativeId, position:plan.position,
      read() {
        if (claim.stage === transferStage) waits.resumeRegistration(chosen.transfer);
        return chosen;
      },
    };
    await acquire({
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
          if (!choice || choice.release.id !== rejection.key) throw new Error("Mismatched candidate rejection");
          plan.position++;
          decision(choice,rejection.reason,action);
          repo.operations.checkpoint(claim,state,"discover");
        },
      },
      async select(choice) {
        checkCurrent();
        const rejection = assess(choice);
        if (rejection) return rejection;
        repo.transaction(() => {
          store.attach({acquisitionId,...choice});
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
    });
    if (!commit) throw new Error("Missing lifecycle transition");
    return commit;
  },
};
