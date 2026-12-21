import type { OperationStore } from "../db/operations";
import { isExecutionInterruption } from "../runtime/execution-control";
import { copyId, copyInput as input, dispatch } from "@podible/application/reuse-command";
import { seedListings, selectedItemEvidence } from "./reuse-items";
import { z } from "zod";
import type { ReleaseRow } from "../app-types";
import type { CrossSeedScope } from "./cross-seed-state";
import { rememberSelectedCopies } from "./selected-copies";
import type { ReleaseOffer } from "./release-offer";
import { selectedSeedEvidence } from "./cross-seed";
import { admitSeeds, scopeRegistration, type SeedAdmission, type SeedBatch } from "./seed-queue";
import { bindFamily, familyByStorage } from "./formats";
import type { SelectionStore } from "@podible/lifecycle/selections";
import { familyFor, type ItemServices } from "./item-family";

type IntentWriter = {
  operations: Pick<OperationStore, "enqueue">;
};
type ApprovalWriter = IntentWriter & Parameters<typeof rememberSelectedCopies>[0];
type DispatchRepo = SeedAdmission & Parameters<typeof selectedSeedEvidence>[0] & Parameters<typeof selectedItemEvidence>[0] & {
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

function copyEvidence(repo: DispatchRepo, selection: Approval, services?: ItemServices) {
  const binding = "scope" in selection
    ? scopeRegistration(selection.scope, services?.registrations)
    : familyByStorage(repo.itemJobs.family(selection.workId), services?.registrations);
  const video = () => {
    if (!("scope" in selection)) throw Error("Missing publication scope");
    return selectedSeedEvidence(repo, binding, selection.scope, selection.acquisitionId,
      [z.string().min(1).parse(selection.selectedKey)]);
  };
  return bindFamily<SeedBatch | null>(binding, {
    book: () => {
      if (!("scope" in selection) || selection.selectedKey !== undefined) throw Error("Invalid edition source");
      const { scope, acquisitionId } = selection;
      if (!repo.assets.listAssetsByBook(scope.targetId).some(asset => asset.source_release_id === acquisitionId))
        return null;
      return selectedSeedEvidence(repo, binding, scope, acquisitionId, repo.selections.keys(scope.media, acquisitionId));
    },
    movie: video,
    tv: video,
    ordered: registration => {
      if (!services || !("workId" in selection)) throw Error("Missing registered family");
      const provider = familyFor(services.families, registration.family);
      if (provider.sources.family !== registration.family) throw Error("Mismatched catalog binding");
      return selectedItemEvidence(repo, selection, {
        registrations: [registration], client: { id: services.client.id },
        sources: seedListings(provider.sources),
      });
    },
  });
}

export function runCopyDispatch(repo: DispatchRepo, id?: string, services?:ItemServices) {
  const { operations } = repo;
  const claim = operations.claimIndependent(dispatch, id);
  if (!claim) return false;
  try {
    operations.advance(claim, () => {
      const selection = input.parse(JSON.parse(claim.input_json));
      admitSeeds(repo, copyEvidence(repo, selection, services));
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
