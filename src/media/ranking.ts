import { createHash } from "node:crypto";
import { rankedWindow } from "@podible/engine/choices";
import { z } from "zod";

export function fingerprint(plan: unknown) {
  return createHash("sha256").update(JSON.stringify(plan)).digest("hex");
}

export const rankingId = z.string().regex(/^[0-9a-f]{64}$/);
type PrivateState = {
  getJsonState(key:string): unknown;
  setJsonState(key:string, value:unknown): void;
};

// Worker evidence can contain private download URLs. Reference immutable
// rankings by digest from the operation, its children and the public decision.
export function rankings<T, C>(attempt: z.ZodType<T>, context: z.ZodType<C>) {
  const schema = z.strictObject({
    v:z.literal(1), acquisitionId:z.string().min(1), baseline:rankingId,
    first:z.number().int().nonnegative(), position:z.number().int().nonnegative(),
    attempts:z.array(attempt).min(1), context,
  });
  const key = (id:string) => "acquisition:ranking:" + rankingId.parse(id);
  function decode(raw:unknown, id:string, acquisitionId?:string) {
    if (!raw || fingerprint(raw) !== id) throw new Error("Mismatched selection checkpoint");
    const plan = schema.parse(raw);
    if (acquisitionId !== undefined && plan.acquisitionId !== acquisitionId)
      throw new Error("Ranking belongs to a different acquisition");
    return {...plan,...rankedWindow(plan)};
  }
  return {
    decode,
    save(repo:PrivateState, input:Omit<z.infer<typeof schema>,"v">) {
      const plan = schema.parse({...input,v:1});
      rankedWindow(plan);
      const id = fingerprint(plan);
      const prior = repo.getJsonState(key(id));
      if (prior == null) repo.setJsonState(key(id),plan);
      else if (fingerprint(prior) !== id) throw new Error("Mismatched selection checkpoint");
      return id;
    },
    read(repo:PrivateState, id:string, acquisitionId?:string) {
      return decode(repo.getJsonState(key(id)),id,acquisitionId);
    },
    has(repo:PrivateState, id:string) { return repo.getJsonState(key(id)) != null; },
  };
}
