import { isExecutionInterruption } from "../runtime/execution-control";
import type { IndependentWork, OperationStore } from "../db/operations";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import { releaseOfferSchema as offerSchema, type ReleaseOffer } from "./release-offer";
import { crossSeedScopeSchema, isBookCrossSeedScope, type CrossSeedScope } from "./cross-seed-state";

const copySchema = z.object({
  scope: crossSeedScopeSchema, acquisitionId: z.number().int().positive(),
  selectedOfferKey: z.string(), offer: offerSchema,
});
const groupSchema = z.object({
  selected: offerSchema,
  review: z.json().optional(),
  copies: z.array(z.object({ id: z.string().uuid(), ...copySchema.shape })).max(2000),
});
const copyKey = (id: string) => `cross-seed:selected-copy:${z.string().uuid().parse(id)}`;
const groupKey = (scope: CrossSeedScope, acquisitionId: number, selectedKey: string) =>
  `release-selection:${scope.media}:${acquisitionId}:${createHash("sha256").update(selectedKey).digest("hex")}`;
const sourceKey = (scope: CrossSeedScope, selectedKey: string) =>
  `release-selection:source:${scope.media}:${scope.targetId}:${createHash("sha256").update(selectedKey).digest("hex")}`;

export function selectedCopyId(value: string): string {
  const hash = createHash("sha256").update(value).digest("hex");
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-4${hash.slice(13, 16)}-8${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

/** Server-owned search evidence, captured before downloading, independent of RSS retention. */
export function rememberSelectedCopies(repo: Pick<BooksRepo, "bookReleases" | "transaction" | "getJsonState" | "setJsonState">, scope: CrossSeedScope, acquisitionId: number,
  selected: ReleaseOffer, alternatives: ReleaseOffer[] = [], review?: unknown) {
  crossSeedScopeSchema.parse(scope);
  z.number().int().positive().parse(acquisitionId);
  if (isBookCrossSeedScope(scope)) {
    const release = repo.bookReleases.get(acquisitionId);
    if (!release || release.book_id !== scope.targetId || release.media_type !== scope.media)
      throw new Error("Selected copies require the book's matching-format release association");
  }
  const key = groupKey(scope, acquisitionId, selected.key);
  return repo.transaction(() => {
    const previous = groupSchema.nullish().parse(repo.getJsonState(key));
    if (previous) {
      if (previous.selected.key !== selected.key || previous.selected.provider !== selected.provider ||
          previous.selected.infoHash !== selected.infoHash || previous.copies.some(copy =>
            copy.acquisitionId !== acquisitionId || copy.scope.targetId !== scope.targetId ||
            copy.scope.media !== scope.media || copy.selectedOfferKey !== selected.key))
        throw new Error("Selection identity changed");
    }
    // Later searches may prove additional matches. Never overwrite a copy a
    // worker is already using, or promote a match into the download ranking.
    const known = new Map(previous?.copies.map(copy => [copy.offer.key, copy]));
    const originalCount = known.size;
    for (const offer of alternatives) {
      if (offer.key === selected.key) continue;
      const existing = known.get(offer.key);
      if (existing) {
        if (existing.offer.provider !== offer.provider || existing.offer.infoHash !== offer.infoHash)
          throw new Error("Copy identity changed");
        continue;
      }
      const copy = { id: selectedCopyId(JSON.stringify([scope, acquisitionId, selected.key, offer.key])),
        scope, acquisitionId, selectedOfferKey: selected.key, offer };
      known.set(offer.key, copy);
    }
    if (previous && known.size === originalCount && review === undefined) return previous;
    const group = groupSchema.parse({ selected: previous && review === undefined ? previous.selected : selected,
      review: review === undefined ? previous?.review : review, copies: [...known.values()] });
    for (const copy of group.copies.slice(originalCount)) repo.setJsonState(copyKey(copy.id), copy);
    repo.setJsonState(key, group);
    const source = sourceKey(scope, selected.key);
    const ids = z.array(z.string().uuid()).parse(repo.getJsonState(source) ?? []);
    repo.setJsonState(source, [...new Set([...ids, ...group.copies.map(copy => copy.id)])]);
    return group;
  });
}

export function readSelection(repo: Pick<BooksRepo,"getJsonState">, scope: CrossSeedScope, acquisitionId: number, key: string) {
  const group = groupSchema.parse(repo.getJsonState(groupKey(scope,acquisitionId,key)));
  if (group.selected.key !== key) throw new Error("Selection identity changed");
  return group;
}

export function selectedCopyOffer(repo: Pick<BooksRepo, "getJsonState">, scope: CrossSeedScope, id: string): ReleaseOffer {
  const copy = copySchema.parse(repo.getJsonState(copyKey(id)));
  if (copy.scope.media !== scope.media || copy.scope.targetId !== scope.targetId)
    throw new Error("Selected copy belongs to another target");
  return copy.offer;
}

export function selectedCopies(repo: Pick<BooksRepo, "getJsonState">, scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  const raw = repo.getJsonState<unknown>(groupKey(scope, acquisitionId, selectedKey));
  // A retained pack may be imported by several acquisitions; search evidence belongs to its source too.
  const ids = z.array(z.string().uuid()).parse(repo.getJsonState(sourceKey(scope, selectedKey)) ?? []);
  const copies = [...(raw ? groupSchema.parse(raw).copies : []), ...ids.map(id => ({
    id, ...copySchema.parse(repo.getJsonState(copyKey(id))),
  }))];
  if (copies.some(copy => copy.scope.media !== scope.media || copy.scope.targetId !== scope.targetId || copy.selectedOfferKey !== selectedKey))
    throw new Error("Selected copies do not belong to this source and target");
  return [...new Map(copies.map(copy => [copy.offer.key, copy])).values()];
}

// Enqueue every matching copy and settle the independent follow-up in one
// transaction. An adapter supplies selection evidence, never a retry policy.
export function dispatchCopies<T>(operations: Pick<OperationStore, "claimIndependent" | "advance">,
  dispatch: IndependentWork & { limit: number },
  parse: (input: unknown) => T, keys: (selection: T) => readonly string[],
  enqueue: (selection: T, key: string) => void, id?: string, now = Date.now) {
  const claim = operations.claimIndependent(dispatch, id);
  if (!claim) return false;
  try {
    operations.advance(claim, () => {
      const selection = parse(JSON.parse(claim.input_json));
      for (const key of new Set(keys(selection))) enqueue(selection, key);
      return { to: "done" };
    });
  } catch (error) {
    if (isExecutionInterruption(error)) throw error;
    // The failed transaction rolled back all receipts. The fenced retry must
    // itself succeed; cancellation or loss of ownership still propagates.
    const reason = error instanceof z.ZodError ? "invalid-copy-evidence" : "reuse-enqueue-failed";
    const delay = Math.min(3_600_000, 30_000 * 2 ** claim.failures);
    operations.advance(claim, () => ({ to: "retry", reason, at: now() + delay, limit: dispatch.limit }));
    console.warn(`[reuse] ${reason} operation=${claim.id} attempt=${claim.failures + 1}/${dispatch.limit}`);
  }
  return true;
}
