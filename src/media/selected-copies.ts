import type { SelectionStore } from "@podible/lifecycle/selections";
export { selectedCopyId } from "@podible/lifecycle/selections";
import { z } from "zod";
import { releaseOfferSchema as offerSchema, type ReleaseOffer } from "./release-offer";
import { crossSeedScopeSchema, type CrossSeedScope } from "./cross-seed-state";

const copySchema = z.object({
  scope: crossSeedScopeSchema, acquisitionId: z.union([z.number().int().positive(), z.string().min(1)]),
  selectedOfferKey: z.string(), offer: offerSchema,
});
type Reader<K extends keyof SelectionStore> = { selections: Pick<SelectionStore, K> };

export function selectedCopyOffer(repo: Reader<"copy">, scope: CrossSeedScope, id: string): ReleaseOffer {
  const copy = copySchema.parse(repo.selections.copy(z.string().uuid().parse(id)));
  if (copy.scope.media !== scope.media || copy.scope.targetId !== scope.targetId)
    throw new Error("Selected copy belongs to another target");
  return copy.offer;
}
