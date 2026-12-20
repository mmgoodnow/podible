import type { Access } from "../runtime/store-ports";
import { isExecutionInterruption } from "../runtime/execution-control";
import { copyId, copyInput as input, dispatch, type publicationCopies } from "@podible/application/reuse-command";
import { admitItemCopies } from "./reuse-items";
import { z } from "zod";
import type { ReleaseRow } from "../app-types";
import { isBookCrossSeedScope, type CrossSeedScope } from "./cross-seed-state";
import { rememberSelectedCopies } from "./selected-copies";
import type { ReleaseOffer } from "./release-offer";
import { queueSelectedCrossSeeds, type ReuseQueue } from "./cross-seed";

type DispatchRepo = ReuseQueue & Parameters<typeof admitItemCopies>[0] & Access<"operations" | "bookReleases"> &
  {assets:Pick<Access<"assets">["assets"],"listAssetsByBook">};

export const copyDispatchId = z.string().regex(/^dispatch-selected-copies:[a-f0-9]{64}$/);

export function failedCopyDispatches(repo: Pick<DispatchRepo, "operations">) {
  return repo.operations.failed(dispatch.kind).map(row => {
    let scope: CrossSeedScope | undefined;
    let invalid = row.failure==="invalid-copy-evidence";
    try {
      const parsed = input.parse(JSON.parse(row.input_json));
      if ("scope" in parsed) scope = parsed.scope;
    } catch { invalid = true; }
    return { id: copyDispatchId.parse(row.id), scope, attempts: row.failures,
      invalid };
  });
}

export function retryCopyDispatch(repo: Pick<DispatchRepo, "operations">, id: string) {
  return repo.operations.retryFailed(dispatch.kind, id);
}

type Approval = z.infer<typeof input>;
type Promotion = {
  rankingId():string|undefined;
  readRanking(key:string,id:string):{offer:ReleaseOffer;review:{matchingOffers?:ReleaseOffer[]}};
};

// Persist alongside approval. The returned kick is only an optimization;
// a lost acknowledgement is recovered by the independent dispatch worker.
export function approvedCopies(repo:DispatchRepo, payload:Approval, promotion?:Promotion) {
  const {selectedKey} = payload;
  const rankingId = promotion?.rankingId();
  if (promotion && rankingId) {
    if (!selectedKey || !("scope" in payload)) throw Error("Missing promotion offer");
    const {scope} = payload;
    const {offer,review} = promotion.readRanking(selectedKey,rankingId);
    if (offer.key !== selectedKey) throw Error("Changed promotion offer");
    rememberSelectedCopies(repo,scope,payload.acquisitionId,offer,review.matchingOffers);
  }
  const id = copyId(JSON.stringify(payload));
  repo.operations.enqueue(id, dispatch.kind, dispatch.stage, payload, { repeatCompleted: true });
  return {id,dispatch:()=>runCopyDispatch(repo,id)};
}

export function scheduleBookCopies(repo: DispatchRepo, release: Pick<ReleaseRow, "media_type" | "book_id" | "id">) {
  return approvedCopies(repo,{scope:{media:release.media_type,targetId:release.book_id},acquisitionId:release.id}).id;
}

function selectedKeys(repo: DispatchRepo, { scope, acquisitionId, selectedKey }: z.infer<typeof publicationCopies>) {
  if (!isBookCrossSeedScope(scope)) return [z.string().min(1).parse(selectedKey)];
  if (!repo.assets.listAssetsByBook(scope.targetId).some(asset => asset.source_release_id === acquisitionId)) return [];
  return repo.selections.keys(scope.media,acquisitionId);
}

export function runCopyDispatch(repo: DispatchRepo, id?: string, services?:import("./item-family").ItemServices) {
  const { operations } = repo;
  const claim = operations.claimIndependent(dispatch, id);
  if (!claim) return false;
  try {
    operations.advance(claim, () => {
      const selection = input.parse(JSON.parse(claim.input_json));
      if ("workId" in selection) admitItemCopies(repo,selection,services);
      else for (const key of new Set(selectedKeys(repo, selection))) {
        queueSelectedCrossSeeds(repo, selection.scope, selection.acquisitionId, key);
      }
      return { to: "done" };
    });
  } catch (error) {
    if (isExecutionInterruption(error)) throw error;
    // The failed transaction rolled back all receipts. The fenced retry must
    // itself succeed; cancellation or loss of ownership still propagates.
    const reason = error instanceof z.ZodError ? "invalid-copy-evidence" : "reuse-enqueue-failed";
    const delay = Math.min(3_600_000, 30_000 * 2 ** claim.failures);
    operations.advance(claim, () => ({ to: "retry", reason, at: Date.now() + delay, limit: dispatch.limit }));
    console.warn(`[reuse] ${reason} operation=${claim.id} attempt=${claim.failures + 1}/${dispatch.limit}`);
  }
  return true;
}
