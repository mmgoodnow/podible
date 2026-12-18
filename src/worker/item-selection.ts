import { fingerprint, rankingId, rankings } from "../media/ranking";
import type { BooksRepo } from "../repo";
import { rankedGroups } from "@podible/engine/choices";
import { rejectionReasons } from "@podible/engine/acquisition";
import { selectionReceipt } from "./selection";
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
  baseline:Baseline; attempts:ReleaseChoice[]; position:number;
  rankingId?:string; part?:number; ordered?:ReturnType<typeof orderedChoice>;
};

const reference = z.strictObject({v:z.literal(3),rankingId,part:z.number().int().positive().optional()});
const rejection = z.strictObject({
  choiceId:z.string(), part:z.number().int().nonnegative(),
  reason:z.enum(rejectionReasons), action:z.enum(["next","stop"]),
});
export type ItemRejection = z.infer<typeof rejection>;
const plans = rankings(releaseChoice,z.strictObject({baseline,choiceId:z.string().optional(),rejection:rejection.optional()}));

function receipt(choice:ReleaseChoice, rules:string, position:number, id:string, rejected?:ItemRejection) {
  const member = choiceParts(choice)[rejected?.part ?? 0];
  if (!member) throw new Error("Mismatched selection checkpoint");
  const {key,...row} = selectionReceipt(rules,position,member.release.id,id,id);
  return {...row,releaseId:key,transferId:member.transfer.id,...rejected};
}

export function saveItemPlan(repo:BooksRepo, acquisitionId:string, plan:Plan, rejected?:ItemRejection) {
  const position = rejected ? plan.position - 1 : plan.position;
  const rules = fingerprint(plan.baseline);
  const id = plans.save(repo.rankings,{acquisitionId,baseline:rules,first:0,position,attempts:plan.attempts,
    context:{baseline:plan.baseline,choiceId:plan.ordered?.id,rejection:rejected}});
  repo.itemJobs.store.decision(acquisitionId,receipt(plan.attempts[position]!,rules,position,id,rejected));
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
  return { baseline:incumbents(scope), attempts, position:0 };
}

export function restorePlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, claim: Checkpoint,
  jobId:number): Plan {
  const row = jobs.store.lastDecision(command.id);
  const discovering = claim.stage === "discover";
  const raw = JSON.parse(claim.state_json ?? "null");
  const ref = reference.safeParse(raw).data;
  if (!row || !ref || row.event !== (discovering ? "candidate-rejected" : "candidate-selected"))
    throw new Error("Mismatched selection checkpoint");
  const {rankingId:id,part} = ref;
  const last = JSON.parse(row.reference);
  const {context,current,attempts,position,first,baseline:rules} = plans.read(repo.rankings,id,command.id,
    {position:last.position,baseline:last.baseline});
  const parts = choiceParts(current);
  const ordered = orderedChoice(jobId,position);
  const rejected = context.rejection;
  if (first || rules !== fingerprint(context.baseline) ||
      context.choiceId !== (!discovering && parts.length > 1 ? ordered.id : undefined) ||
      discovering !== !!rejected ||
      (discovering && (part !== undefined || rejected?.choiceId !== ordered.id || rejected.action !== "next")) ||
      !parts[part ?? 0])
    throw new Error("Mismatched selection checkpoint");
  const expected = receipt(current,rules,position,id,rejected);
  if (Object.entries(expected).some(([key,value]) => last[key] !== value) ||
      (!discovering && ["choiceId","reason","action","part"].some(key => key in last)))
    throw new Error("Mismatched selection checkpoint");
  const plan:Plan = {baseline:context.baseline,attempts,position,rankingId:id,part};
  if (discovering) plan.position++;
  else {
    if (parts.length > 1) plan.ordered = ordered;
    const registering = claim.stage === "register" || claim.stage === "settle-add";
    jobs.assertPartPrefix(command.id,parts,registering ? part ?? 0 : parts.length - 1,plan.ordered);
  }
  return plan;
}
