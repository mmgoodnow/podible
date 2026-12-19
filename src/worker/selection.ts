import { candidatePolicy, inventory, rankedGroups, replacementAvailable, type CandidateHistory, type Choice, type Member as SourceMember } from "@podible/engine/choices";
import { discoverReleases, providerRetryDelay } from "./provider-step";
import { fingerprint, rankingId, rankings } from "../media/ranking";
import { rejectionReasons, type Admission, type RejectedRelease } from "@podible/engine/acquisition";
import type { BooksRepo } from "../repo";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { orderedChoice, releaseChoice, selection, type ItemCommand, type ItemScope, type ItemServices, type ItemFamily,
  type Selection, type ReleaseChoice } from "../media/item-family";

import type { WorkerContext } from "./context";

type RankingMember = {key:string; transferId?:string};

// Families supply the private codec and member layout. Worker cursors are
// offsets in that layout; persisted positions count whole attempts.
export function selectionRankings<T,C>(codec:ReturnType<typeof rankings<T,C>>,
  members:Parameters<typeof rankedGroups<T>>[1], partOf:(context:C)=>number = () => 0) {
  function validate(attempts:T[], offset:number, context:C, expected?:RankingMember) {
    const groups = attempts.map(members);
    const member = groups[offset]?.[partOf(context)];
    if (!member || groups.some(group => !group.length) ||
        (expected && (member.key !== expected.key || member.id !== expected.transferId)))
      throw new Error("Mismatched selection checkpoint");
    return {key:member.key,transferId:member.id};
  }
  function read(repo:BooksRepo, acquisitionId:string, id:string, expected:{
    position?:number; offset?:number; baseline?:string; member?:RankingMember;
  }) {
    const saved = codec.read(repo.rankings,id,acquisitionId,expected);
    const offset = saved.position - saved.first;
    return {...saved,member:validate(saved.attempts,offset,saved.context,expected.member),rankingId:id};
  }
  return {
    read,
    rank(attempts:T[], first:number, history?:CandidateHistory) {
      return rankedGroups(attempts,members,first,history);
    },
    save(repo:BooksRepo, acquisitionId:string, input:{
      baseline:string; attempts:T[]; context:C; first?:number; offset?:number;
    }, previous?:string) {
      const {baseline,attempts,context,first=0,offset=0} = input;
      const member = validate(attempts,offset,context);
      const plan = {acquisitionId,baseline,first,position:first+offset,attempts,context};
      // An approval-only update can reuse evidence, but not a missing or corrupt row.
      if (previous && fingerprint({v:1,...plan}) === previous)
        return read(repo,acquisitionId,previous,{offset,baseline});
      return {rankingId:codec.save(repo.rankings,plan),member};
    },
  };
}

export function admission(repo:BooksRepo): Admission {
  return {transaction:write => repo.transaction(write),
    blocked:part => repo.releaseHealth.isOfferBlocked({key:part.key,infoHash:part.infoHash ?? null})};
}

type Listing = {key:string;infoHash?:string|null;url?:string};
export function sourceMember({key,infoHash:hash,url}:Listing) {
  return {key,hash,url};
}

type Distinct = (member:SourceMember)=>boolean;
function distinctSource(offer:Listing, distinct?:Distinct) {
  return !distinct || distinct(sourceMember(offer));
}

// Apply the same exclusion to provider results and any extra listings
// discovered during review. Filtering must never manufacture a fresh singleton.
export function sourcePolicy(repo:BooksRepo, history:CandidateHistory, active:()=>void, maximumBytes?:number|null) {
  const policy = candidatePolicy(history,admission(repo).blocked,maximumBytes ?? undefined);
  return {
    ...policy,
    async review<T extends Listing,R>(rows:T[], input:{
      position:number; complete:boolean; distinct?:Distinct; accept?(row:NoInfer<T>):boolean;
    }, decide:(pool:ReturnType<typeof inventory<T>>, allowDecisions:boolean)=>Promise<R>) {
      active();
      const pool = inventory(rows,row => distinctSource(row,input.distinct) && policy.eligible(row) &&
        (!input.accept || input.accept(row)));
      const fresh = input.position === 0 && input.complete && !input.distinct && !history.recovering &&
        pool.offers.length === rows.length;
      const result = await decide(pool,fresh);
      active();
      return result;
    },
  };
}

type Member = Pick<Choice,"key"|"position"|"transferId"|"choiceId"|"part"> & {rankingId:string};

// The ranking ID already commits to every offer and its order. Bind the
// selected member and any later approval without serializing the offers again.
export function selectionCheckpoint(history: CandidateHistory, rules: unknown) {
  const baseline = fingerprint(rules);
  function receipt(member:Member, approval:unknown): Choice {
    const {position,key,rankingId,transferId,choiceId,part} = member;
    const cursor = fingerprint([baseline,position,key,rankingId,transferId,choiceId,part,approval]);
    return {...member,baseline,cursor};
  }
  return {
    baseline,
    save(member:Member, approval?:unknown) {
      history.select(receipt(member,approval));
    },
    receipt,
    cursor(approval?:unknown) {
      return history.cursor(baseline,choice => receipt(choice,approval).cursor === choice.cursor);
    },
  };
}

type Probe<T,I> = Parameters<typeof replacementAvailable<T,I>>[0];

// A new page can carry its own decision evidence. Don't publish it until
// the engine has screened every member against the still-owned download.
export async function probeReplacement<T,I=never>(input: Omit<Probe<T,I>,"search"> & {
  search(distinct:Distinct, first:number):Promise<{choices:T[]; retryInMs?:number; retain?(choices:T[]):void}>;
}) {
  let retain = input.retain;
  try {
    return await replacementAvailable({
      ...input,
      async search(distinct) {
        const page = await input.search(distinct,input.position+1);
        retain = page.retain ?? retain;
        return page;
      },
      retain:choices => retain?.(choices),
    });
  } catch (error) {
    const delay = providerRetryDelay(error);
    if (delay === undefined) throw error;
    return delay === null ? false : {retryInMs:delay};
  }
}

export const baseline = z.array(z.strictObject({
  id:z.string(), format:z.string(), policyKey:z.string(), active:z.string().nullable(),
}));
type Baseline = z.infer<typeof baseline>;
type Plan = {
  history:CandidateHistory; baseline:Baseline; attempts:ReleaseChoice[]; position:number;
  rankingId?:string; part?:number; confirmed?:number; ordered?:ReturnType<typeof orderedChoice>;
};

const reference = z.strictObject({v:z.literal(3),rankingId,part:z.number().int().positive().optional()});
const rejection = z.strictObject({
  choiceId:z.string(), part:z.number().int().nonnegative(),
  reason:z.enum(rejectionReasons), action:z.enum(["next","stop"]),
});
const itemCodec = rankings(releaseChoice,z.strictObject({baseline,choiceId:z.string().optional(),rejection:rejection.optional()}));

const itemRankings = selectionRankings(itemCodec, ({parts}) =>
  parts.map(({release,transfer}) => ({key:release.id,id:transfer.id,hash:transfer.nativeId,
    transfer:JSON.stringify([transfer.clientId,transfer.nativeId.toLowerCase()])})), context => context.rejection?.part ?? 0);

export function saveItemPlan(repo:BooksRepo, acquisitionId:string, plan:Plan, failure?:{
  offer:RejectedRelease; action:"next"|"stop"; choiceId:string; part:number;
}) {
  const rejected = failure && {choiceId:failure.choiceId,part:failure.part,reason:failure.offer.reason,action:failure.action};
  const {history,baseline,position,attempts} = plan;
  const checkpoint = selectionCheckpoint(history,baseline);
  const {rankingId:id,member} = itemRankings.save(repo,acquisitionId,{baseline:checkpoint.baseline,offset:position,attempts,
    context:{baseline,choiceId:rejected ? undefined : plan.ordered?.id,rejection:rejected}});
  const binding = {position,...member,rankingId:id};
  const choice = failure && checkpoint.receipt({...binding,choiceId:failure.choiceId,part:failure.part},null);
  return {receipt:{v:3,rankingId:id},choice};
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

export async function selectionPlan(ctx: WorkerContext, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, family: ItemFamily,
  services: ItemServices, claim: Checkpoint, jobId:number): Promise<Plan> {
  const {repo} = ctx;
  const history = repo.candidateHistory(jobId,command.id);
  if (claim.stage !== discoveryStage(command) || claim.state_json !== null || history.checkpoint || history.entries.length)
    return restorePlan(repo,jobs,command,scope,claim,jobId,history);
  const attempts = await discoverReleases(ctx,{
    search:async () => ({offers:await services.discover(scope)}),
    async review({offers}) {
      const result = rankOffers(scope,family,offers,history,0);
      return {result,picked:result.length>0};
    },
  });
  return { history, baseline:incumbents(scope), attempts, position:0 };
}

export function rankOffers(scope:ItemScope, family:Pick<ItemFamily,"rank">, listingsFromProvider:Selection[], history:CandidateHistory,
  first:number, distinct?:Distinct) {
  const offers = selection.array().parse(listingsFromProvider)
    .filter(({release,transfer}) => distinctSource({key:release.id,infoHash:transfer.nativeId},distinct));
  if (!offers.length) return [];
  const claimed = new Set<number>();
  const listings = offers.map(({release}) => Object.freeze(release));
  const ranked = family.rank(scope,Object.freeze(listings)).map(indexes => {
    const parts = resolveReleaseIndexes(offers,indexes,claimed);
    if (scope.action === "reuse" && parts.length !== 1) throw new Error("Reuse requires one exact registration");
    return releaseChoice.parse({parts});
  });
  return itemRankings.rank(ranked,first,history);
}

export function restorePlan(repo: BooksRepo, jobs: ItemJobs, command: ItemCommand, scope: ItemScope, claim: Checkpoint,
  jobId:number, history = repo.candidateHistory(jobId,command.id)): Plan {
  const last = history.checkpoint;
  const discovering = claim.stage === discoveryStage(command);
  const ref = reference.safeParse(JSON.parse(claim.state_json ?? "null")).data;
  if (!last || !ref)
    throw new Error("Mismatched selection checkpoint");
  const {rankingId:id,part} = ref;
  const {context,current,attempts,position,first} = itemRankings.read(repo,command.id,id,
    {position:last.position,baseline:last.baseline,member:last});
  const checkpoint = selectionCheckpoint(history,context.baseline);
  const cursor = checkpoint.cursor();
  if (cursor.kind === "fresh" || cursor.kind === "stop" || discovering !== (cursor.kind === "advance") ||
      cursor.choice.rankingId !== id)
    throw new Error("Mismatched selection checkpoint");
  const {parts} = current;
  const ordered = orderedChoice(jobId,position);
  const group = !discovering && parts.length > 1 ? ordered : undefined;
  const rejected = context.rejection;
  if (first || !parts[part ?? 0] || discovering !== !!rejected ||
      context.choiceId !== group?.id ||
      (rejected && (part !== undefined || rejected.choiceId !== ordered.id)) ||
      (rejected && (cursor.kind !== "advance" || cursor.rejection.reason !== rejected.reason || rejected.action !== "next")) ||
      last.choiceId !== rejected?.choiceId || last.part !== rejected?.part)
    throw new Error("Mismatched selection checkpoint");

  let confirmed;
  if (!discovering) {
    const registering = claim.stage === "register" || claim.stage === "settle-add";
    confirmed = jobs.assertPartPrefix(command.id,parts,registering ? part ?? 0 : parts.length - 1,group,registering);
  }
  return {history,baseline:context.baseline,attempts,position:cursor.position,rankingId:id,part,confirmed,ordered:group};
}
