import { acquire } from "@podible/engine/acquisition";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import { ownedRegistration, retireRegistration, sameFiles } from "../media/transfer-controls";
import { withRegistrationLock } from "../media/torrent-use";
import { pastRequestGrace } from "@podible/engine/retention";
import { z } from "zod";
import { jobKey, type ItemJobs } from "../db/lifecycle/item-jobs";
import type { Transition } from "../db/operations";
import {
  familyFor, itemCommand, selection, type Coverage, type ItemCommand,
  type ItemServices, type Registration, type Selection,
} from "../media/item-family";
import type { WorkerContext } from "./context";
import { runJobOperation, type JobClaim } from "./job-operation";

const checkpoint = z.strictObject({ v:z.literal(1), choice:selection });
const publication = z.strictObject({
  v:z.literal(1), versionId:z.string(), sent:z.array(z.string()), pending:z.array(z.string()),
});

function complete(verified: string[], coverage: Coverage) {
  const ids = new Set(verified);
  return ids.size === verified.length && ids.size === coverage.length && coverage.every(c => ids.has(c.itemId));
}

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
    const removed = await retireRegistration(services,{
      transfer,operationId:id,pending:pending.length > 0,assertActive:active,
      seedOnly:() => store.seedOnly(transfer.id),
      files:() => jobs.registrationFiles(transfer.id),
      claim:() => pastRequestGrace(jobs.withdrawals(workId),Date.now()) &&
        store.claim(workId,transfer.id,id,new Date().toISOString()),
      finish:() => store.finish(workId,transfer.id,id,new Date().toISOString()),
    });
    if (!removed) deferred = true;
  }
  if (pending.length && !deferred) return {to:"ready",stage:"retire"};
  return deferred ? wait : {to:"done"};
}

export function advanceItems(ctx: WorkerContext, claim: JobClaim) {
  return runJobOperation(ctx.repo,claim,"item-lifecycle-failed",async (repo,job,active) => {
    const services = ctx.itemServices;
    const command = itemCommand.parse(JSON.parse(job.payload_json ?? "null"));
    if (!services || repo.jobDedupeKey(job.id) !== jobKey(command.id)) throw new Error("Unconfigured item job");
    const jobs = repo.itemJobs;
    jobs.assertJob(job.id,command);
    const family = familyFor(services.families,jobs.family(command.workId));
    if (command.action === "retire") return retire(jobs,command,services,active);
    const scope = jobs.scope(command);
    const items = scope.items.map(item => item.id);
    const store = jobs.store;
    const acquisitionId = command.id, versionId = "version:" + acquisitionId;
    const assertActive = () => {
      active();
      if (store.status(acquisitionId) !== "open") throw new Error("Acquisition closed");
    };
    if (claim.stage === "verify") {
      const receipt = claim.state_json === null ? {v:1,versionId,sent:[],pending:[]} as const
        : publication.parse(JSON.parse(claim.state_json));
      if (receipt.versionId !== versionId || [...receipt.sent,...receipt.pending].some(id => !items.includes(id)))
        throw new Error("Publication changed identity");
      const coverage = scope.items.filter(item => item.wanted)
        .map(({id:itemId}) => ({ itemId,files:jobs.files(versionId,itemId) }));
      if (coverage.some(row => !row.files.length || store.item(row.itemId).staged !== versionId))
        throw new Error("Incomplete staged publication");
      let verified = await services.verify(versionId,coverage);
      if (verified.some(id => !coverage.some(item => item.itemId === id))) throw new Error("Unexpected verified item");
      // A crash can split a batch. A visible sibling proves neither delivery
      // nor absence of another item still waiting for the index.
      const sent = new Set([...receipt.sent,...verified]);
      const uncertain = receipt.pending.filter(id => !sent.has(id));
      if (uncertain.length) {
        const accepted = await services.submitted(versionId,uncertain);
        assertActive();
        for (const id of accepted) {
          if (!uncertain.includes(id)) throw new Error("Unexpected submitted item");
          sent.add(id);
        }
        repo.operations.checkpoint(claim,{v:1,versionId,sent:[...sent],pending:[]});
      }
      const missing = coverage.filter(item => !sent.has(item.itemId));
      if (missing.length) {
        assertActive();
        const wanted = jobs.scope(command).items.filter(item => item.wanted).map(item => item.id);
        if (!complete(wanted,coverage)) throw new Error("Publication demand changed");
        const pending = missing.map(item => item.itemId);
        repo.operations.checkpoint(claim,{v:1,versionId,sent:[...sent],pending});
        await services.publish(versionId,missing);
        assertActive();
        repo.operations.checkpoint(claim,{v:1,versionId,sent:[...sent,...pending],pending:[]});
        verified = await services.verify(versionId,coverage);
      }
      if (!complete(verified,coverage)) throw new Error("Publication not verified");
      return () => {
        store.activate(versionId,verified);
        return {to:"done"};
      };
    }

    const seedOnly = scope.action === "reuse";
    const files = [...new Map(scope.items.flatMap(item => item.files).map(file => [file.id,file])).values()];
    let commit: (() => Transition) | undefined;
    const adapter = {
      items,assertActive,
      async attach(choice: Selection) {
        const {clientId,nativeId} = choice.transfer;
        await withRegistrationLock({clientId,infoHash:nativeId},async () => {
          assertActive();
          const prior = await services.observe(choice.transfer);
          if (prior) ownedRegistration(prior,choice.transfer,seedOnly);
          else {
            assertActive();
            await services.register(choice,seedOnly ? { key:acquisitionId,mode:"seed-only",files }
              : { key:acquisitionId,mode:"download" });
          }
        });
        assertActive();
        repo.operations.checkpoint(claim,{ v:1,choice },"observe");
        return choice;
      },
      async download(choice: Selection) {
        const row = await services.observe(choice.transfer);
        if (!row || !ownedRegistration(row,choice.transfer,seedOnly).complete) {
          commit = () => ({ to:"waiting",stage:"observe",deadline:Date.now()+5000,state:{v:1,choice} });
          return "done" as const;
        }
        if (seedOnly) {
          if (!sameFiles(row.files,files)) throw new Error("Reuse requires the exact active files");
          commit = () => {
            store.reuse(acquisitionId,choice.transfer.id,files.map(f => f.id));
            return {to:"done"};
          };
          return "done" as const;
        }
        return { ...row, releaseId: choice.release.id };
      },
      async inspect(row: Registration & { releaseId: string }) {
        const inventory = new Map(row.files.map(file => [file.id,file]));
        if (inventory.size !== row.files.length) throw new Error("Duplicate file identity");
        const coverage = family.coverage(scope,row.files).map(({itemId,fileIds}) => ({
          itemId,files:fileIds.map(id => {
            const file = inventory.get(id);
            if (!file) throw new Error("Unknown inspected file");
            return file;
          }),
        }));
        return { transferId:row.transfer.id,releaseId:row.releaseId,items:coverage };
      },
      async stageForPublication(evidence: {transferId:string;releaseId:string;items:Coverage}) {
        commit = () => {
          store.stage({acquisitionId,versionId,...evidence});
          return {to:"ready",stage:"verify"};
        };
        return "done" as const;
      },
    };
    await acquire({
      ...adapter,
      async restore() {
        if (claim.stage === "discover" && claim.state_json === null) return;
        const { choice } = checkpoint.parse(JSON.parse(claim.state_json ?? "null"));
        jobs.assertSelection(acquisitionId,choice);
        if (claim.stage === "register") return { stage:"register",release:choice,resumeAfter:null };
        if (claim.stage === "observe") return { stage:"observe",attachment:choice,resumeAfter:null };
        throw new Error("Unexpected item job stage");
      },
      async attempts() {
        const offers = selection.array().parse(await services.discover(scope));
        return resolveReleaseIndexes(offers,family.rank(scope,offers).map(offer => offers.indexOf(offer)));
      },
      async select(choice) {
        repo.transaction(() => {
          store.attach({acquisitionId,...choice});
          repo.operations.checkpoint(claim,{v:1,choice},"register");
        });
        return choice;
      },
      async exhausted() { throw new Error("No eligible release"); },
    });
    if (!commit) throw new Error("Missing lifecycle transition");
    return commit;
  });
}
