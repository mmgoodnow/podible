import type { OperationStore } from "../db/operations";
import { isExecutionInterruption } from "../runtime/execution-control";
import { copyId, copyInput as input, dispatch, type publicationCopies } from "@podible/application/reuse-command";
import { admitItemCopies } from "./reuse-items";
import { z } from "zod";
import type { ReleaseRow } from "../app-types";
import { isBookCrossSeedScope, type CrossSeedScope } from "./cross-seed-state";
import { rememberSelectedCopies } from "./selected-copies";
import type { ReleaseOffer } from "./release-offer";
import { queueSelectedCrossSeeds } from "./cross-seed";
import type { SelectionStore } from "@podible/lifecycle/selections";
import type { ItemServices } from "./item-family";

type IntentWriter = {
  operations: Pick<OperationStore, "enqueue">;
};
type ApprovalWriter = IntentWriter & Parameters<typeof rememberSelectedCopies>[0];
type DispatchRepo = Parameters<typeof queueSelectedCrossSeeds>[0] & Parameters<typeof admitItemCopies>[0] & {
  operations: Pick<OperationStore, "claimIndependent" | "advance">;
  selections:Pick<SelectionStore,"keys">;
  assets: { listAssetsByBook(id: number): {source_release_id: number | null}[] };
};

export const copyDispatchId = z.string().regex(/^dispatch-selected-copies:[a-f0-9]{64}$/);

export function failedCopyDispatches(repo: { operations: Pick<OperationStore, "failed"> }) {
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

export function retryCopyDispatch(repo: { operations: Pick<OperationStore, "retryFailed"> }, id: string) {
  return repo.operations.retryFailed(dispatch.kind, id);
}

type Approval = z.infer<typeof input>;
type Promotion = {
  rankingId():string|undefined;
  readRanking(key:string,id:string):{offer:ReleaseOffer;review:{matchingOffers?:ReleaseOffer[]}};
};

// Only the independent clock may claim this intent. A post-commit kick
// needs its durable identity, not a closure over the queue.
export function approvedCopies(repo:IntentWriter, payload:Approval):{id:string};
export function approvedCopies(repo:ApprovalWriter, payload:Approval, promotion?:Promotion):{id:string};
export function approvedCopies(repo:IntentWriter | ApprovalWriter, payload:Approval, promotion?:Promotion) {
  const {selectedKey} = payload;
  const rankingId = promotion?.rankingId();
  if (promotion && rankingId) {
    if (!selectedKey || !("scope" in payload) || !("selections" in repo)) throw Error("Missing promotion offer");
    const {scope} = payload;
    const {offer,review} = promotion.readRanking(selectedKey,rankingId);
    if (offer.key !== selectedKey) throw Error("Changed promotion offer");
    rememberSelectedCopies(repo,scope,payload.acquisitionId,offer,review.matchingOffers);
  }
  const id = copyId(JSON.stringify(payload));
  repo.operations.enqueue(id, dispatch.kind, dispatch.stage, payload, { repeatCompleted: true });
  return {id};
}

export function scheduleBookCopies(repo: IntentWriter, release: Pick<ReleaseRow, "media_type" | "book_id" | "id">) {
  return approvedCopies(repo,{scope:{media:release.media_type,targetId:release.book_id},acquisitionId:release.id}).id;
}

function selectedKeys(repo: DispatchRepo, { scope, acquisitionId, selectedKey }: z.infer<typeof publicationCopies>) {
  if (!isBookCrossSeedScope(scope)) return [z.string().min(1).parse(selectedKey)];
  if (!repo.assets.listAssetsByBook(scope.targetId).some(asset => asset.source_release_id === acquisitionId)) return [];
  return repo.selections.keys(scope.media,acquisitionId);
}

function enqueueCopies(repo:DispatchRepo, selection:Approval, services?:ItemServices) {
  const {crossSeed,selections} = repo;
  const attempts = {
    attemptsForOffer:crossSeed.attemptsForOffer.bind(crossSeed),
    optimisticRegistration:crossSeed.optimisticRegistration.bind(crossSeed),
    hasRegistration:crossSeed.hasRegistration.bind(crossSeed),
    saveReceipt:crossSeed.saveReceipt.bind(crossSeed),
  };
  const queue = {
    getJobStatus:(id:number)=>repo.getJobStatus(id),
    createJob:({payload,idempotencyKey,maxAttempts}:Parameters<DispatchRepo["createJob"]>[0])=>{
      const {id} = repo.createJob({type:"torrent_reuse",payload,idempotencyKey,maxAttempts});
      return {id};
    },
  };
  if ("workId" in selection) {
    const {itemJobs} = repo;
    return admitItemCopies({
      ...queue,
      itemJobs:{
        family:itemJobs.family.bind(itemJobs),owned:itemJobs.owned.bind(itemJobs),seedScope:itemJobs.seedScope.bind(itemJobs),
      },
      crossSeed:{
        ...attempts,reuseOwner:crossSeed.reuseOwner.bind(crossSeed),seedReceipt:crossSeed.seedReceipt.bind(crossSeed),
      },
      selections:{get:selections.get.bind(selections)},
    },selection,services && {
      client:{id:services.client.id},
      families:services.families.map(family=>({
        family:family.family,position:family.position?.bind(family),rank:family.rank.bind(family),
        sources:{listings:family.sources.listings.bind(family.sources)},
      })),
    });
  }
  for (const key of new Set(selectedKeys(repo,selection))) {
    queueSelectedCrossSeeds({
      ...queue,transaction:action=>repo.transaction(action),
      selections:{copy:selections.copy.bind(selections),forSource:selections.forSource.bind(selections)},
      crossSeed:{
        ...attempts,contentRevision:crossSeed.contentRevision.bind(crossSeed),
        receipt:crossSeed.receipt.bind(crossSeed),hasFiles:crossSeed.hasFiles.bind(crossSeed),
      },
      catalog:{getBookRow:id=>repo.catalog.getBookRow(id)},retention:{get:key=>repo.retention.get(key)},
      movies:{target:id=>repo.movies.target(id)},tv:{target:id=>repo.tv.target(id)},
      releaseInbox:{entries:ids=>repo.releaseInbox.entries(ids)},
    },selection.scope,selection.acquisitionId,key);
  }
}

export function runCopyDispatch(repo: DispatchRepo, id?: string, services?:ItemServices) {
  const { operations } = repo;
  const claim = operations.claimIndependent(dispatch, id);
  if (!claim) return false;
  try {
    operations.advance(claim, () => {
      const selection = input.parse(JSON.parse(claim.input_json));
      enqueueCopies(repo,selection,services);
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
