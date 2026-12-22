import type { SyncTransactionCallback } from "../db-transaction";
import { candidatePolicy, inventory, type CandidateHistory, type SearchInput, type Member as SourceMember } from "@podible/engine/choices";
import { discoverReleases, type Deadline, type Ranking } from "./provider-step";
import { fingerprint, type RankingMember } from "../media/ranking";
import type { Admission } from "@podible/engine/acquisition";

export function admission(repo: {
  transaction<T>(action: SyncTransactionCallback<T>): T;
  releaseHealth:{isOfferBlocked(offer:{key:string;infoHash:string|null}):boolean};
}): Admission {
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
export async function searchRanked<O, R extends Ranking>(ctx: Parameters<typeof discoverReleases>[0], query:{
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

export type Distinct = (member:SourceMember)=>boolean;

// Apply the same exclusion to provider results and any extra listings
// discovered during review. Filtering must never manufacture a fresh singleton.
export function sourcePolicy(repo: Parameters<typeof admission>[0], history:CandidateHistory, active:()=>void, maximumBytes?:number|null) {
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
export function selectionCheckpoint(history: CandidateHistory, rules: unknown, assessment?:()=>unknown) {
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
    cursor(approval:unknown = assessment?.()) {
      return history.cursor(baseline,choice => receipt(choice,approval).cursor === choice.cursor);
    },
  };
}
