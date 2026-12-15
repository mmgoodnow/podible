import { fingerprint, rankingId, rankings } from "./selection";
import type { BooksRepo } from "../repo";
import { rankedGroups } from "@podible/engine/choices";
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
const decision = z.object({
  releaseId:z.string(), transferId:z.string(), cursor:z.string(),
  rankingId:rankingId.optional(), position:z.number().int().nonnegative().optional(),
});
const plans = rankings(releaseChoice,baseline);

export function saveItemPlan(repo:BooksRepo, acquisitionId:string, plan:Cursor) {
  const id = plans.save(repo,{acquisitionId,baseline:fingerprint(plan.baseline),first:0,
    position:plan.position,attempts:plan.attempts,context:plan.baseline});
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
type Plan = Cursor & {rankingId?:string; part?:number};

export async function selectionPlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, family: ItemFamily,
  services: ItemServices, claim: Checkpoint): Promise<Plan> {
  if (claim.stage !== "discover" || claim.state_json !== null || jobs.store.lastDecision(command.id))
    return restorePlan(repo,jobs,command,scope,claim);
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

export function restorePlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, claim: Checkpoint): Plan {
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
  if (!last || row.event !== (discovering ? "candidate-rejected" : "candidate-selected"))
    throw new Error("Mismatched selection checkpoint");
  let plan: Plan;
  if (raw?.v === 3) {
    const {rankingId:id,part} = reference.parse(raw);
    const saved = plans.read(repo,id,command.id);
    if (last.cursor !== id || last.rankingId !== id || saved.first !== 0 || saved.baseline !== fingerprint(saved.context))
      throw new Error("Mismatched selection checkpoint");
    plan = {v:2,baseline:saved.context,position:saved.position,attempts:saved.attempts,rankingId:id,part};
  } else {
    const parsed = cursor.safeParse(raw);
    if (!parsed.success || last.cursor !== fingerprint(parsed.data)) throw new Error("Mismatched selection checkpoint");
    plan = parsed.data;
  }
  // Rejection saves the next cursor but records the pair just rejected.
  const position = discovering ? plan.position - 1 : plan.position;
  const choice = plan.attempts[position];
  if (!choice || last.releaseId !== choice.release.id || last.transferId !== choice.transfer.id ||
      ((plan.rankingId !== undefined || last.position !== undefined) && last.position !== position))
    throw new Error("Mismatched selection checkpoint");
  const parts = choiceParts(choice);
  if (plan.part !== undefined && (discovering || !parts[plan.part])) throw new Error("Mismatched selection checkpoint");
  if (!discovering) {
    const registering = claim.stage === "register" || claim.stage === "settle-add";
    jobs.assertPartPrefix(command.id,parts,registering ? plan.part ?? 0 : parts.length - 1);
  }
  return plan;
}
