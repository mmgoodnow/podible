import { isExecutionInterruption } from "../runtime/execution-control";
import { scanLibraryRoot, type LibraryScan } from "../library/scanner";
import { reconcileBookStorage, type StorageAdoption } from "../library/book-publication";
import { reconcileBookView, type BookStorageRepo } from "../library/book-storage";

type Reconcile = { libraryRoot: string; active(): void } & (
  | { view: BookStorageRepo }
  | { observeFiles?():Promise<void>; storage: StorageAdoption; downloadedWithoutAssets(): { enqueueIfEligible(): void }[] }
);

export async function processReconcileJob(ctx: Reconcile, _input: undefined): Promise<"done"> {
  ctx.active();
  if ("view" in ctx) {
    await reconcileBookView(ctx.view, ctx.libraryRoot, ctx.active);
    return "done";
  }
  await ctx.observeFiles?.();
  const storage = await reconcileBookStorage(ctx.storage, ctx.libraryRoot, ctx.active);
  ctx.active();
  if (storage.failures.length) throw new Error(`Book storage adoption failed: ${JSON.stringify(storage.failures)}`);
  const errors: unknown[] = [];
  for (const candidate of ctx.downloadedWithoutAssets()) {
    ctx.active();
    try { candidate.enqueueIfEligible(); }
    catch (error) {
      if (isExecutionInterruption(error)) throw error;
      ctx.active();
      errors.push(error);
    }
  }
  if (errors.length) throw new AggregateError(errors, "Could not reconcile all downloaded files");
  return "done";
}

type Refresh = { scan: LibraryScan; coverCandidates(): { enqueueIfMissing(): void }[] };

export async function processFullLibraryRefreshJob(ctx: Refresh, _input: undefined): Promise<"done"> {
  await scanLibraryRoot(ctx.scan);
  ctx.scan.active();
  for (const book of ctx.coverCandidates()) {
    ctx.scan.active();
    book.enqueueIfMissing();
  }
  return "done";
}
