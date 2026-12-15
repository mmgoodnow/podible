import { fingerprint, rankingId, rankings } from "./selection";
import type { BooksRepo } from "../repo";
import { rankedChoices } from "@podible/engine/choices";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { selection, type ItemCommand, type ItemScope, type ItemServices, type ItemFamily } from "../media/item-family";

export const baseline = z.array(z.strictObject({
  id:z.string(), format:z.string(), policyKey:z.string(), active:z.string().nullable(),
}));
const cursor = z.strictObject({
  v:z.literal(2), baseline, attempts:selection.array(), position:z.number().int().nonnegative(),
});
export type Cursor = z.infer<typeof cursor>;
const legacy = z.strictObject({ v:z.literal(1), choice:selection });
const reference = z.strictObject({v:z.literal(3),rankingId});
const plans = rankings(selection,baseline);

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
type Plan = Cursor & {rankingId?:string};

export async function selectionPlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, family: ItemFamily,
  services: ItemServices, claim: Checkpoint): Promise<Plan> {
  if (claim.stage !== "discover" || claim.state_json !== null || jobs.store.lastDecision(command.id))
    return restorePlan(repo,jobs,command,scope,claim);
  const offers = selection.array().parse(await services.discover(scope));
  const ranked = resolveReleaseIndexes(offers,family.rank(scope,offers).map(offer => offers.indexOf(offer)));
  const attempts = rankedChoices(ranked, ({release,transfer}) =>
    ({key:release.id, transfer:JSON.stringify([transfer.clientId,transfer.nativeId])}));
  return { v:2, baseline:incumbents(scope), attempts, position:0 };
}

export function restorePlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, claim: Checkpoint): Plan {
  const last = jobs.store.lastDecision(command.id);
  const discovering = claim.stage === "discover";
  const raw = JSON.parse(claim.state_json ?? "null");
  // A pre-cutover job knows exactly one selection. Never invent alternatives
  // after an external registration may already have been submitted.
  if (!last && !discovering && raw?.v === 1) {
    const { choice } = legacy.parse(raw);
    jobs.assertSelection(command.id,choice,true);
    return { v:2, baseline:incumbents(scope), attempts:[choice], position:0 };
  }
  if (raw?.v === 3) {
    const {rankingId:id} = reference.parse(raw);
    const saved = plans.read(repo,id,command.id);
    if (last?.cursor !== id || saved.first !== 0 || saved.baseline !== fingerprint(saved.context) ||
        last.event !== (discovering ? "candidate-rejected" : "candidate-selected"))
      throw new Error("Mismatched selection checkpoint");
    if (!discovering) {
      if (!saved.current) throw new Error("Missing selected release");
      jobs.assertSelection(command.id,saved.current);
    }
    return {v:2,baseline:saved.context,position:saved.position,attempts:saved.attempts,rankingId:id};
  }
  const parsed = cursor.safeParse(raw);
  if (!parsed.success || !last || last.event !== (discovering ? "candidate-rejected" : "candidate-selected") ||
      last.cursor !== fingerprint(parsed.data)) throw new Error("Mismatched selection checkpoint");
  const plan = parsed.data;
  if (!discovering) {
    const choice = plan.attempts[plan.position];
    if (!choice) throw new Error("Missing selected release");
    jobs.assertSelection(command.id,choice);
  }
  return plan;
}
