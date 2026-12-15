import { dispatchCopies } from "./selected-copies";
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

export function runCopyDispatch(repo: DispatchRepo, id?: string) {
  return dispatchCopies(repo.operations, dispatch, raw => input.parse(raw),
    ({scope, acquisitionId, selectedKey}) => {
      if (!isBookCrossSeedScope(scope)) return [z.string().min(1).parse(selectedKey)];
      if (!repo.assets.listAssetsByBook(scope.targetId).some(asset => asset.source_release_id === acquisitionId)) return [];
      return z.array(z.string().min(1)).parse(repo.getJsonState(bookSelectionKey(acquisitionId)) ?? []);
    },
    ({scope, acquisitionId}, key) => queueSelectedCrossSeeds(repo, scope, acquisitionId, key), id);
}
