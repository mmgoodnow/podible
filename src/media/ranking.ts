import { fingerprint, rankingId, type RankingStore } from "@podible/lifecycle/rankings";
import { rankedWindow, remainingPositions } from "@podible/engine/choices";
import { z } from "zod";

export { fingerprint, rankingId };

// Worker evidence can contain private download URLs. Reference immutable
// rankings by digest from the operation, its children and the public decision.
export function rankings<T, C>(attempt: z.ZodType<T>, context: z.ZodType<C>) {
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
    return {plan,current,remaining};
  }
  return {
    save(store:RankingStore, input:Omit<z.infer<typeof schema>,"v">) {
      return store.save(decode({...input,v:1}).plan);
    },
    read(store:RankingStore, id:string, acquisitionId?:string,
      expected?: {position?:number; offset?:number; baseline?:string}) {
      const raw = store.read(id);
      if (!raw || fingerprint(raw) !== id) throw new Error("Mismatched selection checkpoint");
      const {plan,current,remaining} = decode(raw);
      if (acquisitionId !== undefined && plan.acquisitionId !== acquisitionId)
        throw new Error("Ranking belongs to a different acquisition");
      if ((expected?.position !== undefined && plan.position !== expected.position) ||
          (expected?.offset !== undefined && plan.position - plan.first !== expected.offset) ||
          (expected?.baseline !== undefined && plan.baseline !== expected.baseline))
        throw new Error("Mismatched selection checkpoint");
      return {...plan,current,remaining};
    },
  };
}
