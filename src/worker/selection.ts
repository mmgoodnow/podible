import { candidatePolicy, inventory, replacementAvailable, type CandidateHistory, type SearchInput, type Member as SourceMember } from "@podible/engine/choices";
import { discoverReleases, providerRetryDelay, type Deadline, type Ranking } from "./provider-step";
import { fingerprint, rankingId, rankings, type RankingMember } from "../media/ranking";
import { rejectionReasons, type Admission, reviewedChoices, type Cursor, RejectedRelease, type RecoveryAction } from "@podible/engine/acquisition";
import type { BooksRepo } from "../repo";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { orderedChoice, releaseChoice, selection, type ItemCommand, type ItemScope, type ItemServices, type ItemFamily,
  type Selection, type ReleaseChoice } from "../media/item-family";

import type { WorkerContext } from "./context";
import type { Scope } from "./acquisition-operation";
import { queueSelectedSeed } from "../media/seed-queue";
import { itemSeedEvidence, saveItemCopies } from "../media/reuse-items";

export function admission(repo:BooksRepo): Admission {
  return {transaction:write => repo.transaction(write),
    blocked:part => repo.releaseHealth.isOfferBlocked({key:part.key,infoHash:part.infoHash ?? null})};
}

type Listing = {key:string;infoHash?:string|null;url?:string};
export function sourceMember({key,infoHash:hash,url}:Listing) {
  return {key,hash,url};
}

type Source<O> = {kind:"search"} | {kind:"feed"|"feed-only"|"fixed"; offers:O[]};

// One ordered provider plan. Only a conclusive miss can widen the search;
// cooldowns and interrupted reviews retain the current source and approval.
export async function searchRanked<O, R extends Ranking>(ctx:WorkerContext, query:{
  sources?:readonly Source<O>[] | {inbox():O[]; history?:CandidateHistory};
  probe?:boolean;
  search(wave:number):Promise<{offers:O[]; deferred?:Deadline[]; warnings?:string[]}>;
  review(offers:O[], complete:boolean, limited:boolean):Promise<R>;
  starting?(source:SearchInput<O>["kind"]):void;
  waiting?(providers:string[], wave:number):void;
}) {
  const {probe} = query;
  const plan = query.sources;
  const sources:readonly Source<O>[] = plan && "inbox" in plan
    ? probe || plan.history?.recovering ? [{kind:"search"}] : [{kind:"feed",offers:plan.inbox()}]
    : plan ?? [{kind:"search"}];
  for (const [index,source] of sources.entries()) {
    ctx.assertOperationActive?.();
    query.starting?.(source.kind);
    const limited = source.kind !== "search";
    const result = await discoverReleases(ctx,{
      probe, waiting:probe ? undefined : query.waiting,
      search:async wave => limited ? {offers:source.offers,limited} : query.search(wave),
      review:({offers},complete) => query.review(offers,complete,limited),
    });
    ctx.assertOperationActive?.();
    if (result.selections.length || index === sources.length - 1) return result;
  }
  throw Error("Missing search scope");
}

type Distinct = (member:SourceMember)=>boolean;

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
      const pool = inventory(rows,row => (!input.distinct || input.distinct(sourceMember(row))) && policy.eligible(row) &&
        (!input.accept || input.accept(row)));
      const fresh = input.position === 0 && input.complete && !input.distinct && !history.recovering &&
        pool.offers.length === rows.length;
      const result = await decide(pool,fresh);
      active();
      return result;
    },
  };
}

// The ranking ID already commits to every offer and its order. Bind the
// selected member and any later approval without serializing the offers again.
export function selectionCheckpoint(history: CandidateHistory, rules: unknown) {
  const baseline = fingerprint(rules);
  function receipt(member:RankingMember, approval?:unknown) {
    const {position,key,rankingId,transferId,choiceId,part} = member;
    const cursor = fingerprint([baseline,position,key,rankingId,transferId,choiceId,part,approval]);
    return {...member,baseline,cursor};
  }
  return {
    baseline, history,
    save(member:RankingMember, approval?:unknown) { history.select(receipt(member,approval)); },
    receipt,
    cursor(approval?:unknown) {
      return history.cursor(baseline,choice => receipt(choice,approval).cursor === choice.cursor);
    },
  };
}

// Keep a provider outage on the current download, not a new search attempt.
export async function probeReplacement<T,I=never>(input:Parameters<typeof replacementAvailable<T,I>>[0]) {
  try {
    return await replacementAvailable(input);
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
const itemRankings = rankings(releaseChoice,z.strictObject({baseline,choiceId:z.string().optional(),rejection:rejection.optional()}),
  ({parts}) =>
  parts.map(({release,transfer}) => ({key:release.id,id:transfer.id,hash:transfer.nativeId,
    transfer:JSON.stringify([transfer.clientId,transfer.nativeId.toLowerCase()])})), context => context.rejection?.part ?? 0);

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

export function rankOffers(scope:ItemScope, family:Pick<ItemFamily,"rank">, listingsFromProvider:Selection[], history:CandidateHistory,
  first:number, distinct?:Distinct) {
  const offers = selection.array().parse(listingsFromProvider)
    .map(({release,transfer})=>({release,transfer}))
    .filter(({release,transfer}) => !distinct || distinct({key:release.id,hash:transfer.nativeId}));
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
  const discovering = claim.stage === discoveryStage(command);
  const ref = reference.safeParse(JSON.parse(claim.state_json ?? "null")).data;
  if (!ref) throw Error("Mismatched selection checkpoint");
  const {rankingId:id,part} = ref;
  const {context,current,attempts,position,first,cursor} = itemRankings.restore(repo.rankings,command.id,history,
    row=>selectionCheckpoint(history,row.baseline).cursor());
  const last = cursor.choice;
  if (discovering !== (cursor.kind === "advance") || last.rankingId !== id)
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

export async function orderedOffers(turn:Scope,command:ItemCommand,scope:ItemScope,family:ItemFamily,services:ItemServices,
  active:()=>void, assess:(choice:ReleaseChoice)=>RejectedRelease|undefined) {
  const {ctx,journal,job} = turn;
  const {repo} = ctx;
  const jobs = repo.itemJobs;
  const {id:acquisitionId} = command;
  const history = repo.candidateHistory(job.id,command.id);
  const retained = () => itemSeedEvidence(repo,acquisitionId,scope,services.client.id);
  const copies = new Map<string,Selection[]>();
  const search = (first:number,distinct?:Distinct) => searchRanked(ctx,{
    probe:!!distinct,
    search:async () => {
      const offers = retained()?.map(row=>row.offer) ?? await services.discover(scope);
      if (scope.action!=="reuse") for (const {release,transfer,matchingCopies} of selection.array().parse(offers))
        if (matchingCopies?.length) copies.set(fingerprint([release,transfer]),matchingCopies);
      return {offers};
    },
    review:async offers => ({selections:rankOffers(scope,family,offers,history,first,distinct)}),
  });
  const claim = journal.cursor;
  const plan:Plan = claim.stage !== discoveryStage(command) || claim.state_json !== null || history.checkpoint || history.entries.length
    ? restorePlan(repo,jobs,command,scope,claim,job.id,history)
    : {history,baseline:incumbents(scope),attempts:(await search(0)).selections,position:0};
  const {attempts,baseline} = plan;
  const checkpoint = selectionCheckpoint(history,baseline);
  const current = () => attempts[plan.position]!.parts;
  function guard() {
    active();
    checkBaseline(jobs.scope(command,"acquire",family.position),baseline);
  }
  guard();
  const reserve = itemRankings.reserve(repo.rankings,acquisitionId,checkpoint);
  const {discovery,canReplace,select} = reviewedChoices(attempts,{
    probe:probeReplacement,checkpoint,offset:plan.position,fixed:false,eligible:choice=>!assess(choice),members:itemRankings.members,
    async search(distinct,first) {
      const {selections:choices,retryInMs} = await search(first,distinct);
      guard();
      return {choices,retryInMs};
    },
    retain:choices=>{ attempts.splice(plan.position+1,attempts.length,...choices); },
  });
  return {
    plan,current,guard,discovery,canReplace:()=>canReplace(plan.position),
    async select(position:number,cursor:Cursor) {
      Object.assign(plan,{position,ordered:undefined,part:undefined,confirmed:undefined,rankingId:undefined});
      guard();
      const {choice:release,approve} = select(position,cursor);
      const parts = release.parts;
      const first = parts[0];
      return assess(release) ?? {
        release,parts:parts.map(({release,transfer})=>({key:release.id,infoHash:transfer.nativeId})),
        approval:approve({transferId:first.transfer.id,pin() {
          guard();
          if (parts.length > 1) plan.ordered = orderedChoice(job.id,position);
          jobs.reservePart(acquisitionId,parts,0,plan.ordered);
          plan.rankingId = reserve(position,attempts,{baseline,choiceId:plan.ordered?.id},0).rankingId;
          journal.registration({v:3,rankingId:plan.rankingId});
          if (scope.action === "reuse") queueSelectedSeed(repo,job.id,acquisitionId,plan.rankingId,first,retained());
          else if (copies.size) for (const attempt of attempts) for (const part of attempt.parts) {
            const group = copies.get(fingerprint([part.release,part.transfer]));
            if (group) saveItemCopies(repo,scope,acquisitionId,part,group);
          }
          return plan.rankingId;
        }}),
      };
    },
    rejection(offer:RejectedRelease,through=current().length-1) {
      return {offer,save(action:RecoveryAction) {
        const {position,ordered} = plan;
        const parts = current();
        const part = parts.findIndex(member=>member.release.id===offer.key);
        const member = parts[part];
        if (!member || offer.hash !== undefined && offer.hash !== member.transfer.nativeId)
          throw Error("Mismatched candidate rejection");
        if (ordered && through >= 0) jobs.assertPartPrefix(acquisitionId,parts,through,ordered);
        const choiceId = orderedChoice(job.id,position).id;
        const receipt = reserve(position,attempts,{baseline,rejection:{choiceId,part,reason:offer.reason,action}},0,choiceId);
        journal.selection({v:3,rankingId:receipt.rankingId});
        return receipt;
      }};
    },
  };
}
