import { fingerprint, rankingId, type RankingStore } from "@podible/lifecycle/rankings";
import { rankedGroups, remainingPositions, type CandidateHistory, type Choice } from "@podible/engine/choices";
import { z } from "zod";

export { fingerprint, rankingId };

type Rankings = Pick<RankingStore, "read" | "save">;
export type RankingMember = Omit<Choice,"cursor"|"baseline"> & {rankingId:string};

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
    const index = plan.position - plan.first;
    const current = plan.attempts[index];
    if (current === undefined || plan.attempts.length > remainingPositions(plan.first))
      throw new Error("Mismatched selection checkpoint");
    const groups = plan.attempts.map(members);
    const member = groups[index]?.[partOf(plan.context)];
    if (!member || groups.some(group => !group.length)) throw new Error("Mismatched selection checkpoint");
    return {plan,current,remaining:plan.attempts.slice(index+1),member};
  }
  type Plan = Omit<z.infer<typeof schema>,"v">;
  function commit(store:Rankings,input:Plan,previous?:string) {
    const {plan,member} = decode({...input,v:1});
    // Legacy JSON can have a different property order. Verify the original
    // bytes before comparing schema-normalized evidence, never re-key a pin.
    if (previous) {
      const raw = store.read(previous);
      if (!raw || fingerprint(raw) !== previous) throw Error("Mismatched selection checkpoint");
      const prior = decode(raw).plan;
      if (prior.acquisitionId !== plan.acquisitionId) throw Error("Ranking belongs to a different acquisition");
      if (fingerprint(prior) === fingerprint(plan)) return {rankingId:previous,member};
    }
    return {rankingId:store.save(plan),member};
  }
  return {
    members,
    reserve(store:Rankings,acquisitionId:string,checkpoint:{baseline:string;receipt(row:RankingMember):Choice & {rankingId:string}}) {
      return (position:number,attempts:T[],context:C,first=position,choiceId?:string) => {
        const {rankingId,member} = commit(store,{acquisitionId,baseline:checkpoint.baseline,position,first,attempts,context});
        return checkpoint.receipt({position,rankingId,key:member.key,transferId:member.id,
          choiceId,part:choiceId ? partOf(context) : undefined});
      };
    },
    restore(store:Pick<Rankings,"read">, acquisitionId:string, history:CandidateHistory, resume:(context:C)=>ReturnType<CandidateHistory["cursor"]>) {
      const last = history.checkpoint;
      if (!last?.rankingId) throw Error("Mismatched selection checkpoint");
      const page = this.read(store,last.rankingId,acquisitionId,{...last,member:last});
      const cursor = resume(page.context);
      if (cursor.kind === "fresh" || cursor.kind === "stop" || cursor.choice.cursor !== last.cursor)
        throw Error("Mismatched selection checkpoint");
      return {...page,cursor};
    },
    rank(attempts:T[], first:number, history?:CandidateHistory) {
      return rankedGroups(attempts,members,first,history);
    },
    save(store:Rankings,input:Plan,previous?:string) {
      return commit(store,input,previous).rankingId;
    },
    read(store:Pick<Rankings,"read">, id:string, acquisitionId:string,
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
