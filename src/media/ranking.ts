import { fingerprint, rankingId, type RankingStore } from "@podible/lifecycle/rankings";
import { rankedGroups, rankedWindow, remainingPositions, type CandidateHistory } from "@podible/engine/choices";
import { z } from "zod";

export { fingerprint, rankingId };

// Worker evidence can contain private download URLs. Reference immutable
// rankings by digest from the operation, its children and the public decision.
export function rankings<T, C>(attempt: z.ZodType<T>, context: z.ZodType<C>,
  members:Parameters<typeof rankedGroups<T>>[1] = value => [{key:fingerprint(value)}],
  partOf:(context:C)=>number = () => 0) {
  const schema = z.strictObject({
    v:z.literal(1), acquisitionId:z.string().min(1), baseline:rankingId,
    first:z.number().int().nonnegative(), position:z.number().int().nonnegative(),
    attempts:z.array(attempt).min(1), context,
  });
  function decode(raw:unknown) {
    const plan = schema.parse(raw);
    const {current,remaining} = rankedWindow(plan);
    if (current === undefined || plan.attempts.length > remainingPositions(plan.first))
      throw new Error("Mismatched selection checkpoint");
    const groups = plan.attempts.map(members);
    const member = groups[plan.position-plan.first]?.[partOf(plan.context)];
    if (!member || groups.some(group => !group.length)) throw new Error("Mismatched selection checkpoint");
    return {plan,current,remaining,member};
  }
  return {
    rank(attempts:T[], first:number, history?:CandidateHistory) {
      return rankedGroups(attempts,members,first,history);
    },
    save(store:RankingStore, input:Omit<z.infer<typeof schema>,"v">, previous?:string) {
      const {plan} = decode({...input,v:1});
      // Approval-only updates still have to prove the original evidence exists.
      if (previous && fingerprint(plan) === previous) {
        this.read(store,previous,plan.acquisitionId,{position:plan.position,baseline:plan.baseline});
        return previous;
      }
      return store.save(plan);
    },
    read(store:RankingStore, id:string, acquisitionId:string,
      expected?: {position?:number; offset?:number; baseline?:string; member?:{key:string; transferId?:string}}) {
      const raw = store.read(id);
      if (!raw || fingerprint(raw) !== id) throw new Error("Mismatched selection checkpoint");
      const {plan,current,remaining,member} = decode(raw);
      if (plan.acquisitionId !== acquisitionId)
        throw new Error("Ranking belongs to a different acquisition");
      if ((expected?.position !== undefined && plan.position !== expected.position) ||
          (expected?.offset !== undefined && plan.position - plan.first !== expected.offset) ||
          (expected?.baseline !== undefined && plan.baseline !== expected.baseline) ||
          (expected?.member && (member.key !== expected.member.key || member.id !== expected.member.transferId)))
        throw new Error("Mismatched selection checkpoint");
      return {...plan,current,remaining};
    },
  };
}
