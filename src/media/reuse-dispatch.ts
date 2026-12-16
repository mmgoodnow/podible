import { isExecutionInterruption } from "../runtime/execution-control";
import { copyId, copyInput as input, dispatch } from "./reuse-command";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { ReleaseRow } from "../app-types";
import { isBookCrossSeedScope, type CrossSeedScope } from "./cross-seed-state";
import { queueSelectedCrossSeeds, type ReuseQueue } from "./cross-seed";

type DispatchRepo = ReuseQueue & Pick<BooksRepo, "operations"> & { assets: Pick<BooksRepo["assets"], "listAssetsByBook"> };
export const bookSelectionKey = (releaseId: number) => `book-release-selection:${releaseId}`;

export const copyDispatchId = z.string().regex(/^dispatch-selected-copies:[a-f0-9]{64}$/);

export function failedCopyDispatches(repo: Pick<DispatchRepo, "operations">) {
  return repo.operations.failed(dispatch.kind).map(row => {
    let scope: CrossSeedScope | undefined;
    try { scope = input.parse(JSON.parse(row.input_json)).scope; } catch { /* Do not expose malformed inputs. */ }
    return { id: copyDispatchId.parse(row.id), scope, attempts: row.failures,
      invalid: !scope || row.failure === "invalid-copy-evidence" };
  });
}

export function retryCopyDispatch(repo: Pick<DispatchRepo, "operations">, id: string) {
  return repo.operations.retryFailed(dispatch.kind, id);
}

function schedule(repo: DispatchRepo, scope: CrossSeedScope, acquisitionId: number, selectedKey?: string) {
  const payload = { scope, acquisitionId, selectedKey };
  const id = copyId(JSON.stringify(payload));
  // A later import can make more files available for the same selected release.
  // Each actual reuse receipt remains keyed by copy and content revision.
  repo.operations.enqueue(id, dispatch.kind, dispatch.stage, payload, { repeatCompleted: true });
  return id;
}

export function scheduleBookCopies(repo: DispatchRepo, release: Pick<ReleaseRow, "media_type" | "book_id" | "id">) {
  return schedule(repo, { media: release.media_type, targetId: release.book_id }, release.id);
}

export function scheduleVideoCopies(repo: DispatchRepo, scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  if (isBookCrossSeedScope(scope)) throw new Error("Expected a video scope");
  return schedule(repo, scope, acquisitionId, selectedKey);
}

export function dispatchVideoCopies(repo: DispatchRepo, scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  runCopyDispatch(repo, scheduleVideoCopies(repo, scope, acquisitionId, selectedKey));
}

function selectedKeys(repo: DispatchRepo, { scope, acquisitionId, selectedKey }: z.infer<typeof input>) {
  if (!isBookCrossSeedScope(scope)) return [z.string().min(1).parse(selectedKey)];
  if (!repo.assets.listAssetsByBook(scope.targetId).some(asset => asset.source_release_id === acquisitionId)) return [];
  return z.array(z.string().min(1)).parse(repo.getJsonState(bookSelectionKey(acquisitionId)) ?? []);
}

export function runCopyDispatch(repo: DispatchRepo, id?: string) {
  const { operations } = repo;
  const claim = operations.claimIndependent(dispatch, id);
  if (!claim) return false;
  try {
    operations.advance(claim, () => {
      const selection = input.parse(JSON.parse(claim.input_json));
      for (const key of new Set(selectedKeys(repo, selection))) {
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
