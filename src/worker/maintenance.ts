import { queueMissingCoverGeneration } from "../library/cover-generation";
import { scanLibraryRoot } from "../library/scanner";
import { reconcileBookStorage } from "../library/book-publication";
import { reconcileBookView } from "../library/book-storage";
import type { JobRow } from "../app-types";
import { assertWorkerActive, durableStep, type WorkerContext } from "./context";

export async function processReconcileJob(ctx: WorkerContext, job: JobRow): Promise<"done"> {
  if (JSON.parse(job.payload_json ?? "null")?.bookViewOnly === true) {
    await durableStep(ctx, "reconcile-book-view", () => reconcileBookView(ctx.repo, ctx.getSettings().libraryRoot, () => assertWorkerActive(ctx)));
    return "done";
  }
  const storage = await reconcileBookStorage(ctx.repo, ctx.getSettings().libraryRoot, () => assertWorkerActive(ctx));
  if (storage.failures.length) throw new Error(`Book storage adoption failed: ${JSON.stringify(storage.failures)}`);
  const releases = await durableStep(ctx, "reconcile-targets", () => ctx.repo.bookReleases.downloadedWithoutAssets());
  for (const release of releases) {
    await durableStep(ctx, `reconcile-import:${release.id}`, () => ctx.repo.transaction(() => {
      assertWorkerActive(ctx);
      const current = ctx.repo.bookReleases.importCandidate(release.id);
      if (!current) return;
      const statuses = ctx.repo.getJobStatuses(current.jobIds);
      if ([...statuses.values()].some(status => status === "queued" || status === "running")) return;
      ctx.repo.createJob({
        type: "import",
        releaseId: release.id,
        bookId: current.bookId,
        payload: { reason: "reconcile" },
      });
    }));
  }
  return "done";
}

export async function processFullLibraryRefreshJob(ctx: WorkerContext, job: JobRow): Promise<"done"> {
  const settings = ctx.getSettings();
  await scanLibraryRoot(ctx.repo, settings.libraryRoot, ctx);
  const books = await durableStep(ctx, "refresh-cover-targets", () => ctx.repo.catalog.listAllBooks().map((book) => book.id));
  for (const bookId of books) {
    await durableStep(ctx, `refresh-cover:${bookId}`, () => ctx.repo.transaction(() => {
      assertWorkerActive(ctx);
      queueMissingCoverGeneration(ctx.repo, bookId);
    }));
  }
  return "done";
}
