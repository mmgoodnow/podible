import { fingerprint, rankingId, rankings } from "../media/ranking";
import type { BooksRepo } from "../repo";
import { rankedGroups } from "@podible/engine/choices";
import { rejectionReasons } from "@podible/engine/acquisition";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { choiceParts, releaseChoice, selection, type ItemCommand, type ItemScope, type ItemServices, type ItemFamily,
  type ReleaseChoice } from "../media/item-family";

export const baseline = z.array(z.strictObject({
  id:z.string(), format:z.string(), policyKey:z.string(), active:z.string().nullable(),
}));
const cursor = z.strictObject({
  v:z.literal(2), baseline, attempts:selection.array(), position:z.number().int().nonnegative(),
});
export type Cursor = Omit<z.infer<typeof cursor>,"attempts"> & {attempts: ReleaseChoice[]};
const legacy = z.strictObject({ v:z.literal(1), choice:selection });
const reference = z.strictObject({v:z.literal(3),rankingId,part:z.number().int().positive().optional()});
const rejection = z.strictObject({
  choiceId:z.string(), part:z.number().int().nonnegative(),
  reason:z.enum(rejectionReasons), action:z.enum(["next","stop"]),
});
export type ItemRejection = z.infer<typeof rejection>;
const decision = z.object({
  releaseId:z.string(), transferId:z.string(), cursor:z.string(),
  rankingId:rankingId.optional(), position:z.number().int().nonnegative().optional(),
}).extend(rejection.partial().shape);
// Keep the ordered receipt in the hashed ranking, not the mutable part offset.
// Array-only contexts predate ordered slots and finish under the original checks.
const plans = rankings(releaseChoice,z.union([
  baseline,z.strictObject({baseline,choiceId:z.string()}),z.strictObject({baseline,rejection}),
]));

export function orderedChoice(writer:number, position:number) {
  return {id:"choice:"+writer+":"+position,writer};
}

export function saveItemPlan(repo:BooksRepo, acquisitionId:string, plan:Plan, rejected?:ItemRejection) {
  const context = rejected ? {baseline:plan.baseline,rejection:rejected} :
    plan.ordered ? {baseline:plan.baseline,choiceId:plan.ordered.id} : plan.baseline;
  const id = plans.save(repo,{acquisitionId,baseline:fingerprint(plan.baseline),first:0,
    position:plan.position,attempts:plan.attempts,context});
  return {v:3,rankingId:id};
}

export function incumbents(scope: ItemScope) {
  return scope.items.map(({id,format,policyKey,active}) => ({id,format,policyKey,active}));
}

export function checkBaseline(scope: ItemScope, expected: Cursor["baseline"]) {
  if (JSON.stringify(incumbents(scope)) !== JSON.stringify(expected) ||
      scope.items.some(item => (scope.action === "initial") !== (item.active === null)))
    throw new Error("Candidate comparison baseline changed");
}

type Checkpoint = {stage:string; state_json:string|null};
type Plan = Cursor & {rankingId?:string; part?:number; ordered?:ReturnType<typeof orderedChoice>};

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
  return { v:2, baseline:incumbents(scope), attempts, position:0 };
}

export function restorePlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, claim: Checkpoint,
  jobId:number): Plan {
  const row = jobs.store.lastDecision(command.id);
  const discovering = claim.stage === "discover";
  const raw = JSON.parse(claim.state_json ?? "null");
  // A pre-cutover job knows exactly one selection. Never invent alternatives
  // after an external registration may already have been submitted.
  if (!row && !discovering && raw?.v === 1) {
    const { choice } = legacy.parse(raw);
    jobs.assertSelection(command.id,choice,true);
    return { v:2, baseline:incumbents(scope), attempts:[choice], position:0 };
  }
  const last = row && decision.safeParse(JSON.parse(row.reference)).data;
  if (!last || row.event !== (discovering ? "candidate-rejected" : "candidate-selected") ||
      (discovering ? last.action !== "next" || !last.reason : last.action !== undefined || last.reason !== undefined))
    throw new Error("Mismatched selection checkpoint");
  let plan: Plan;
  let rejected: ItemRejection | undefined;
  if (raw?.v === 3) {
    const {rankingId:id,part} = reference.parse(raw);
    const saved = plans.read(repo,id,command.id);
    const baseline = Array.isArray(saved.context) ? saved.context : saved.context.baseline;
    if (last.cursor !== id || last.rankingId !== id || saved.first !== 0 || saved.baseline !== fingerprint(baseline))
      throw new Error("Mismatched selection checkpoint");
    plan = {v:2,baseline,position:saved.position,attempts:saved.attempts,rankingId:id,part};
    if ("rejection" in saved.context) {
      rejected = saved.context.rejection;
      if (!discovering || rejected.choiceId !== orderedChoice(jobId,plan.position - 1).id ||
          rejected.action !== last.action || rejected.reason !== last.reason)
        throw new Error("Mismatched selection checkpoint");
    } else if ("choiceId" in saved.context) {
      plan.ordered = orderedChoice(jobId,plan.position);
      if (discovering || saved.context.choiceId !== plan.ordered.id) throw new Error("Mismatched selection checkpoint");
    }
  } else {
    const parsed = cursor.safeParse(raw);
    if (!parsed.success || last.cursor !== fingerprint(parsed.data)) throw new Error("Mismatched selection checkpoint");
    plan = parsed.data;
  }
  // The next cursor seals the failed member of the preceding choice.
  // Older rankings only recorded the head, never a mutable part offset.
  const position = discovering ? plan.position - 1 : plan.position;
  const choice = plan.attempts[position];
  if (!choice || last.part !== rejected?.part || last.choiceId !== rejected?.choiceId ||
      ((plan.rankingId !== undefined || last.position !== undefined) && last.position !== position))
    throw new Error("Mismatched selection checkpoint");
  const parts = choiceParts(choice);
  const member = parts[rejected?.part ?? 0];
  if (!member || last.releaseId !== member.release.id || last.transferId !== member.transfer.id)
    throw new Error("Mismatched selection checkpoint");
  if (plan.part !== undefined && (discovering || !parts[plan.part])) throw new Error("Mismatched selection checkpoint");
  if (!discovering) {
    const registering = claim.stage === "register" || claim.stage === "settle-add";
    jobs.assertPartPrefix(command.id,parts,registering ? plan.part ?? 0 : parts.length - 1,plan.ordered);
  }
  return plan;
}
