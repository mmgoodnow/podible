import { rankingId, rankings } from "../media/ranking";
import type { BooksRepo } from "../repo";
import { type CandidateHistory, rankedGroups } from "@podible/engine/choices";
import { type RejectedRelease, rejectionReasons } from "@podible/engine/acquisition";
import { selectionCheckpoint } from "./selection";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { orderedChoice, releaseChoice, selection, type ItemCommand, type ItemScope, type ItemServices, type ItemFamily,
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
const plans = rankings(releaseChoice,z.strictObject({baseline,choiceId:z.string().optional(),rejection:rejection.optional()}));

export function saveItemPlan(repo:BooksRepo, acquisitionId:string, plan:Plan, failure?:{
  offer:RejectedRelease; action:"next"|"stop"; choiceId:string; part:number;
}) {
  const rejected = failure && {choiceId:failure.choiceId,part:failure.part,reason:failure.offer.reason,action:failure.action};
  const {history,baseline,position,attempts} = plan;
  const checkpoint = selectionCheckpoint(history,baseline);
  const id = plans.save(repo.rankings,{acquisitionId,baseline:checkpoint.baseline,first:0,position,attempts,
    context:{baseline,choiceId:rejected ? undefined : plan.ordered?.id,rejection:rejected}});
  const member = attempts[position]!.parts[rejected?.part ?? 0]!;
  const binding = {position,key:member.release.id,rankingId:id,transferId:member.transfer.id};
  if (failure) checkpoint.reject({...binding,choiceId:failure.choiceId,part:failure.part},failure.offer,failure.action);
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

export function discoveryStage(command:ItemCommand) {
  return command.action === "reuse" ? "plan" : "discover";
}

export async function selectionPlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, family: ItemFamily,
  services: ItemServices, claim: Checkpoint, jobId:number): Promise<Plan> {
  const history = repo.candidateHistory(jobId,command.id);
  if (claim.stage !== discoveryStage(command) || claim.state_json !== null || history.checkpoint || history.entries.length)
    return restorePlan(repo,jobs,command,scope,claim,jobId,history);
  const attempts = await rankOffers(scope,family,services,history,0);
  return { history, baseline:incumbents(scope), attempts, position:0 };
}

export async function rankOffers(scope:ItemScope, family:ItemFamily, services:ItemServices, history:CandidateHistory,
  first:number, distinct?:(part:{key:string;hash:string})=>boolean) {
  const offers = selection.array().parse(await services.discover(scope))
    .filter(({release,transfer}) => !distinct || distinct({key:release.id,hash:transfer.nativeId}));
  if (!offers.length) return [];
  const claimed = new Set<number>();
  const listings = offers.map(({release}) => Object.freeze(release));
  const ranked = family.rank(scope,Object.freeze(listings)).map(indexes => {
    const parts = resolveReleaseIndexes(offers,indexes,claimed);
    if (scope.action === "reuse" && parts.length !== 1) throw new Error("Reuse requires one exact registration");
    return releaseChoice.parse({parts});
  });
  return rankedGroups(ranked, ({parts}) => parts.map(({release,transfer}) =>
    ({key:release.id,id:transfer.id,hash:transfer.nativeId,transfer:JSON.stringify([transfer.clientId,transfer.nativeId.toLowerCase()])})),first,history);
}

export function restorePlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, claim: Checkpoint,
  jobId:number, history = repo.candidateHistory(jobId,command.id)): Plan {
  const last = history.checkpoint;
  const discovering = claim.stage === discoveryStage(command);
  const ref = reference.safeParse(JSON.parse(claim.state_json ?? "null")).data;
  if (!last || !ref)
    throw new Error("Mismatched selection checkpoint");
  const {rankingId:id,part} = ref;
  const {context,current,attempts,position,first} = plans.read(repo.rankings,id,command.id,
    {position:last.position,baseline:last.baseline});
  const checkpoint = selectionCheckpoint(history,context.baseline);
  const cursor = checkpoint.cursor();
  if (cursor.kind === "fresh" || cursor.kind === "stop" || discovering !== (cursor.kind === "advance") ||
      cursor.choice.rankingId !== id)
    throw new Error("Mismatched selection checkpoint");
  const {parts} = current;
  const ordered = orderedChoice(jobId,position);
  const group = !discovering && parts.length > 1 ? ordered : undefined;
  const rejected = context.rejection;
  const member = parts[rejected?.part ?? 0];
  if (first || !member || !parts[part ?? 0] || discovering !== !!rejected ||
      context.choiceId !== group?.id ||
      (rejected && (part !== undefined || rejected.choiceId !== ordered.id)) ||
      last.key !== member.release.id || last.transferId !== member.transfer.id ||
      (rejected && (cursor.kind !== "advance" || cursor.rejection.reason !== rejected.reason || rejected.action !== "next")) ||
      last.choiceId !== rejected?.choiceId || last.part !== rejected?.part)
    throw new Error("Mismatched selection checkpoint");

  if (!discovering) {
    const registering = claim.stage === "register" || claim.stage === "settle-add";
    jobs.assertPartPrefix(command.id,parts,registering ? part ?? 0 : parts.length - 1,group,registering);
  }
  return {history,baseline:context.baseline,attempts,position:cursor.position,rankingId:id,part,ordered:group};
}
