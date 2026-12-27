import type { SelectionStore } from "@podible/lifecycle/selections";
import type { ReleaseRow } from "../app-types";
export { selectedCopyId } from "@podible/lifecycle/selections";
import { z } from "zod";
import { releaseOfferSchema as offerSchema, type ReleaseOffer } from "./release-offer";
import { crossSeedScopeSchema, isBookCrossSeedScope, type CrossSeedScope } from "./cross-seed-state";

const copySchema = z.object({
  scope: crossSeedScopeSchema, acquisitionId: z.union([z.number().int().positive(), z.string().min(1)]),
  selectedOfferKey: z.string(), offer: offerSchema,
});
const groupSchema = z.object({
  selected: offerSchema,
  review: z.json().optional(),
  copies: z.array(z.object({ id: z.string().uuid(), ...copySchema.shape })).max(2000),
});

type Reader<K extends keyof SelectionStore> = { selections: Pick<SelectionStore, K> };

/** Server-owned search evidence, captured before downloading, independent of RSS retention. */
export function rememberSelectedCopies(repo: Reader<"remember"> & {
  bookReleases: { get(id: number): Pick<ReleaseRow, "book_id" | "media_type"> | null };
}, scope: CrossSeedScope, acquisitionId: number,
  selected: ReleaseOffer, alternatives: ReleaseOffer[] = [], review?: unknown) {
  scope = crossSeedScopeSchema.parse(scope);
  z.number().int().positive().parse(acquisitionId);
  if (isBookCrossSeedScope(scope)) {
    const release = repo.bookReleases.get(acquisitionId);
    if (!release || release.book_id !== scope.targetId || release.media_type !== scope.media)
      throw new Error("Selected copies require the book's matching-format release association");
  }
  return groupSchema.parse(repo.selections.remember(scope, acquisitionId, offerSchema.parse(selected),
    offerSchema.array().parse(alternatives), z.json().optional().parse(review)));
}

export function readSelection(repo: Reader<"get">, scope: CrossSeedScope, acquisitionId: number, key: string) {
  return groupSchema.parse(repo.selections.get(scope.media, acquisitionId, key));
}

export function selectedCopyOffer(repo: Reader<"copy">, scope: CrossSeedScope, id: string): ReleaseOffer {
  const copy = copySchema.parse(repo.selections.copy(z.string().uuid().parse(id)));
  if (copy.scope.media !== scope.media || copy.scope.targetId !== scope.targetId)
    throw new Error("Selected copy belongs to another target");
  return copy.offer;
}

export function selectedCopies(repo: Reader<"forSource">, scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  return groupSchema.shape.copies.element.array().parse(repo.selections.forSource(scope, acquisitionId, selectedKey));
}
