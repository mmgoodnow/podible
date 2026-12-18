import { fingerprint, rankingId, type RankingStore } from "@podible/lifecycle/rankings";
import { rankedWindow } from "@podible/engine/choices";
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
  function decode(raw:unknown, id:string, acquisitionId?:string) {
    if (!raw || fingerprint(raw) !== id) throw new Error("Mismatched selection checkpoint");
    const plan = schema.parse(raw);
    if (acquisitionId !== undefined && plan.acquisitionId !== acquisitionId)
      throw new Error("Ranking belongs to a different acquisition");
    return {...plan,...rankedWindow(plan)};
  }
  return {
    save(store:RankingStore, input:Omit<z.infer<typeof schema>,"v">) {
      const plan = schema.parse({...input,v:1});
      rankedWindow(plan);
      return store.save(plan);
    },
    read(store:RankingStore, id:string, acquisitionId?:string) {
      return decode(store.read(id),id,acquisitionId);
    },
  };
}
