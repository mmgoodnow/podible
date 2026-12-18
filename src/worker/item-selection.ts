import { rankingId, rankings } from "../media/ranking";
import type { BooksRepo } from "../repo";
import { CandidateHistory, rankedGroups } from "@podible/engine/choices";
import { RejectedRelease, rejectionReasons } from "@podible/engine/acquisition";
import { selectionCheckpoint, selectionReceipt } from "./selection";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { choiceParts, orderedChoice, releaseChoice, selection, type ItemCommand, type ItemScope, type ItemServices, type ItemFamily,
  type ReleaseChoice } from "../media/item-family";

export const baseline = z.array(z.strictObject({
  id:z.string(), format:z.string(), policyKey:z.string(), active:z.string().nullable(),
}));
type Baseline = z.infer<typeof baseline>;
type Plan = {
  history:CandidateHistory; baseline:Baseline; attempts:ReleaseChoice[]; position:number;
  rankingId?:string; part?:number; ordered?:ReturnType<typeof orderedChoice>;
};

const reference = z.strictObject({v:z.literal(3),rankingId,part:z.number().int().positive().optional()});
const rejection = z.strictObject({
  choiceId:z.string(), part:z.number().int().nonnegative(),
  reason:z.enum(rejectionReasons), action:z.enum(["next","stop"]),
});
export type ItemRejection = z.infer<typeof rejection>;
const plans = rankings(releaseChoice,z.strictObject({baseline,choiceId:z.string().optional(),rejection:rejection.optional()}));

export function saveItemPlan(repo:BooksRepo, acquisitionId:string, plan:Plan, rejected?:ItemRejection) {
  const {history,baseline,position,attempts} = plan;
  const checkpoint = selectionCheckpoint(history,baseline);
  const id = plans.save(repo.rankings,{acquisitionId,baseline:checkpoint.baseline,first:0,position,attempts,
    context:{baseline,choiceId:rejected ? undefined : plan.ordered?.id,rejection:rejected}});
  const member = choiceParts(attempts[position]!)[rejected?.part ?? 0]!;
  const choice = selectionReceipt(checkpoint.baseline,position,member.release.id,id,id);
  if (!rejected) history.select(choice);
  const {key,...row} = choice;
  repo.itemJobs.store.decision(acquisitionId,{...row,releaseId:key,transferId:member.transfer.id,...rejected});
  return {v:3,rankingId:id};
}

export function incumbents(scope: ItemScope) {
  return scope.items.map(({id,format,policyKey,active}) => ({id,format,policyKey,active}));
}

export function checkBaseline(scope: ItemScope, expected: Baseline) {
  if (JSON.stringify(incumbents(scope)) !== JSON.stringify(expected) ||
      scope.items.some(item => (scope.action === "initial") !== (item.active === null)))
    throw new Error("Candidate comparison baseline changed");
}

type Checkpoint = {stage:string; state_json:string|null};

export async function selectionPlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, family: ItemFamily,
  services: ItemServices, claim: Checkpoint, jobId:number): Promise<Plan> {
  if (claim.stage !== "discover" || claim.state_json !== null || jobs.store.lastDecision(command.id))
    return restorePlan(repo,jobs,command,scope,claim,jobId);
  const offers = selection.array().parse(await services.discover(scope));
  const claimed = new Set<number>();
  const ranked = family.rank(scope,offers).map(entry => {
    const parts = "release" in entry ? [entry] : entry;
    const [head,...additional] = resolveReleaseIndexes(offers,parts.map(part => offers.indexOf(part)),claimed);
    if (!head) throw new Error("Empty release group");
    if (additional.length && scope.action === "reuse") throw new Error("Reuse requires one exact registration");
    return additional.length ? {...head,additional} : head;
  });
  const attempts = rankedGroups(ranked, choice => choiceParts(choice).map(({release,transfer}) =>
    ({key:release.id,id:transfer.id,transfer:JSON.stringify([transfer.clientId,transfer.nativeId.toLowerCase()])})));
  return { history:new CandidateHistory([]), baseline:incumbents(scope), attempts, position:0 };
}

export function restorePlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, claim: Checkpoint,
  jobId:number): Plan {
  const row = jobs.store.lastDecision(command.id);
  const discovering = claim.stage === "discover";
  const ref = reference.safeParse(JSON.parse(claim.state_json ?? "null")).data;
  if (!row || !ref || row.event !== (discovering ? "candidate-rejected" : "candidate-selected"))
    throw new Error("Mismatched selection checkpoint");
  const {rankingId:id,part} = ref;
  const last = JSON.parse(row.reference);
  const {context,current,attempts,position,first,baseline:rules} = plans.read(repo.rankings,id,command.id,
    {position:last.position,baseline:last.baseline});
  const parts = choiceParts(current);
  const ordered = orderedChoice(jobId,position);
  const group = !discovering && parts.length > 1 ? ordered : undefined;
  const rejected = context.rejection;
  const member = parts[rejected?.part ?? 0];
  if (first || !member || !parts[part ?? 0] || discovering !== !!rejected ||
      context.choiceId !== group?.id ||
      (rejected && (part !== undefined || rejected.choiceId !== ordered.id)) ||
      last.releaseId !== member.release.id || last.transferId !== member.transfer.id ||
      last.position !== position || last.rankingId !== id ||
      (["choiceId","reason","action","part"] as const).some(key => last[key] !== rejected?.[key]))
    throw new Error("Mismatched selection checkpoint");

  // The receipt names the deciding member, not necessarily the group head.
  const history = new CandidateHistory(rejected ? [{
    offer:new RejectedRelease(rejected.reason,last.releaseId),action:rejected.action,
  }] : [],{...last,key:last.releaseId});
  const checkpoint = selectionCheckpoint(history,context.baseline);
  const firstAttempt = position + Number(discovering);
  if (rules !== checkpoint.baseline || checkpoint.restoreChoice(firstAttempt,() => id,discovering) !== id)
    throw new Error("Mismatched selection checkpoint");
  if (!discovering) {
    const registering = claim.stage === "register" || claim.stage === "settle-add";
    jobs.assertPartPrefix(command.id,parts,registering ? part ?? 0 : parts.length - 1,group);
  }
  return {history,baseline:context.baseline,attempts,position:firstAttempt,rankingId:id,part,ordered:group};
}
