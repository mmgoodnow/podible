import type { SelectionGrant } from "./acquisition-types";
import type { RankingStore } from "@podible/lifecycle/rankings";
import type { CandidateHistory } from "@podible/engine/choices";
import { fingerprint, rankingId, rankings } from "../media/ranking";
import { rejectionReasons, type ReviewPolicy, RejectedRelease, type RecoveryAction } from "@podible/engine/acquisition";
import { z } from "zod";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import { orderedChoice, releaseChoice, selection, type Selection, type ReleaseChoice } from "@podible/application/item-command";
import { type ItemScope } from "@podible/engine/item";
import type { ItemFamily } from "../media/item-family";
import type { PolicyFor } from "./family-policy";
import { searchRanked, selectionCheckpoint, type Distinct } from "./selection";

export const baseline = z.array(z.strictObject({
  id:z.string(), format:z.string(), policyKey:z.string(), active:z.string().nullable(),
}));
type Baseline = z.infer<typeof baseline>;
type Plan = {
  history:CandidateHistory; baseline:Baseline; attempts:ReleaseChoice[]; first:number; position:number;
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
      scope.items.some(item => (scope.action !== "upgrade") !== (item.active === null)))
    throw new Error("Candidate comparison baseline changed");
}

type Checkpoint = {stage:string; state_json:string|null};

export function rankOffers(scope:ItemScope, family:Pick<PolicyFor<"ordered">,"rank"> & {sources:Pick<ItemFamily["sources"],"listings">}, listingsFromProvider:Selection[], history:CandidateHistory,
  first:number, distinct?:Distinct) {
  const offers = selection.array().parse(listingsFromProvider)
    .map(({release,transfer})=>({release,transfer}))
    .filter(({release,transfer}) => !distinct || distinct({key:release.id,hash:transfer.nativeId}));
  if (!offers.length) return [];
  const claimed = new Set<number>();
  const listings = offers.map(({release}) => Object.freeze(release));
  const ranked = family.rank(scope,Object.freeze(listings),family.sources.listings(listings)).map(indexes => {
    const parts = resolveReleaseIndexes(offers,indexes,claimed);
    return releaseChoice.parse({parts});
  });
  return itemRankings.rank(ranked,first,history);
}

type Group = ReturnType<typeof orderedChoice>;
type Prefix = (parts:Selection[],through:number,ordered?:Group,pending?:boolean)=>number;
export function restorePlan(rankings: Pick<RankingStore,"read">, assertPrefix:Prefix, acquisitionId:string,
  claim: Checkpoint, jobId:number, history:CandidateHistory): Plan {
  const discovering = claim.stage === "discover";
  const ref = reference.safeParse(JSON.parse(claim.state_json ?? "null")).data;
  if (!ref) throw Error("Mismatched selection checkpoint");
  const {rankingId:id,part} = ref;
  const {context,current,attempts,position,first,cursor} = itemRankings.restore(rankings,acquisitionId,history,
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
    confirmed = assertPrefix(parts,registering ? part ?? 0 : parts.length - 1,group,registering);
  }
  return {history,baseline:context.baseline,attempts,first,position:cursor.position,rankingId:id,part,confirmed,ordered:group};
}

export type Candidates = {
  writer:number;
  cursor:Checkpoint;
  assertPrefix:Prefix;
  reserve(parts:Selection[],index:number,group?:Group):void;
  registration(value:{v:3;rankingId:string;part?:number}):void;
  selection(value:{v:3;rankingId:string}):void;
  deferProvider(delay:number):never;
  source:{feed():Selection[]} | {
    discover(scope:ItemScope):Promise<Selection[]>;
    remember(scope:ItemScope,part:Selection,copies:Selection[]):void;
  };
};
export function orderedCandidates(deps: Candidates, selectionGrant: SelectionGrant, acquisitionId:string,scope:ItemScope,family:Parameters<typeof rankOffers>[1],
  active:()=>void, assess:(choice:ReleaseChoice)=>RejectedRelease|undefined) {
  const {writer,source,cursor:claim} = deps;
  const history = selectionGrant.history();
  const copies = new Map<string,Selection[]>();
  const search = (first:number,distinct?:Distinct) => searchRanked({assertOperationActive:active,deferProvider:deps.deferProvider},{
    probe:!!distinct,
    sources:"feed" in source ? [{kind:"feed-only",offers:source.feed()}] : undefined,
    search:async () => {
      if (!("discover" in source)) throw Error("Missing search permission");
      const offers = await source.discover(scope);
      for (const {release,transfer,matchingCopies} of selection.array().parse(offers))
        if (matchingCopies?.length) copies.set(fingerprint([release,transfer]),matchingCopies);
      return {offers};
    },
    review:async offers => ({selections:rankOffers(scope,family,offers,history,first,distinct)}),
  });
  let plan:Plan = claim.stage !== "discover" || claim.state_json !== null || history.checkpoint || history.entries.length
    ? restorePlan(selectionGrant.rankings,deps.assertPrefix,acquisitionId,claim,writer,history)
    : {history,baseline:incumbents(scope),attempts:[],first:0,position:0};
  const {baseline} = plan;
  const checkpoint = selectionCheckpoint(history,baseline);
  const current = () => plan.attempts[plan.position]!.parts;
  function guard() {
    active();
    checkBaseline(selectionGrant.scope(),baseline);
  }
  const reserve = itemRankings.reserve(selectionGrant.rankings,acquisitionId,checkpoint);
  const review:ReviewPolicy<ReleaseChoice,number,ReleaseChoice> = {
    initial:plan,discovery:{attempt:n=>n},position:n=>n,
    checkpoint,fixed:false,eligible:choice=>!assess(choice),members:itemRankings.members,
    // Each ranked group gets its own assessment and rejection receipt.
    accept:()=>true,
    read(cursor) {
      if (cursor.kind !== "resume") return;
      const {attempts,position} = plan;
      return {...plan,retain(tail) {
        // Called by history.record inside the stalled rejection transaction.
        plan = {...plan,attempts:[...attempts.slice(0,position+1),...tail]};
      }};
    },
    async search(first,distinct) {
      const {selections:choices,retryInMs} = await search(first,distinct);
      guard();
      return {choices,retryInMs};
    },
    async assess(release,_,origin,{first,position,attempts}) {
      guard();
      if (first) throw Error("Mismatched selection checkpoint");
      if (origin !== "approved") plan = {history,baseline,first,position,attempts};
      const {parts} = release;
      return assess(release) ?? {
        release,parts:parts.map(({release,transfer})=>({key:release.id,infoHash:transfer.nativeId})),
        transferId:parts[0].transfer.id,pin() {
          guard();
          const ordered = parts.length > 1 ? orderedChoice(writer,position) : undefined;
          deps.reserve(parts,0,ordered);
          const {rankingId} = reserve(position,attempts,{baseline,choiceId:ordered?.id},first);
          deps.registration({v:3,rankingId});
          if ("remember" in source && copies.size) for (const attempt of attempts) for (const part of attempt.parts) {
            const group = copies.get(fingerprint([part.release,part.transfer]));
            if (group) source.remember(scope,part,group);
          }
          plan = {...plan,ordered,rankingId};
          return rankingId;
        },
      };
    },
  };
  return {
    review,get plan() { return plan; },current,guard,
    rejection(offer:RejectedRelease,through=current().length-1) {
      return {offer,save(action:RecoveryAction) {
        const {position,ordered} = plan;
        const parts = current();
        const part = parts.findIndex(member=>member.release.id===offer.key);
        const member = parts[part];
        if (!member || offer.hash !== undefined && offer.hash !== member.transfer.nativeId)
          throw Error("Mismatched candidate rejection");
        if (ordered && through >= 0) deps.assertPrefix(parts,through,ordered);
        const choiceId = orderedChoice(writer,position).id;
        const receipt = reserve(position,plan.attempts,{baseline,rejection:{choiceId,part,reason:offer.reason,action}},0,choiceId);
        deps.selection({v:3,rankingId:receipt.rankingId});
        return receipt;
      }};
    },
  };
}
