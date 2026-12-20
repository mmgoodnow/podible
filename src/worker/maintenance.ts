import { queueMissingCoverGeneration } from "../library/cover-generation";
import { scanLibraryRoot } from "../library/scanner";
import { reconcileBookStorage } from "../library/book-publication";
import { reconcileBookView } from "../library/book-storage";
import type { JobRow } from "../app-types";
import { assertActive, type Lease } from "@podible/application/capabilities";
import { type Stores, type Settings } from "../runtime/capabilities";

export async function processReconcileJob(ctx: Stores<"bookReleases" | "transaction" | "createJob" | "catalog" | "assets"> & Lease & Settings<"libraryRoot">, job: JobRow): Promise<"done"> {
  assertActive(ctx);
  if (JSON.parse(job.payload_json ?? "null")?.bookViewOnly === true) {
    await reconcileBookView(ctx.repo, ctx.getSettings().libraryRoot, () => assertActive(ctx));
    return "done";
  }
  const storage = await reconcileBookStorage(ctx.repo, ctx.getSettings().libraryRoot, () => assertActive(ctx));
  if (storage.failures.length) throw new Error(`Book storage adoption failed: ${JSON.stringify(storage.failures)}`);
  const releases = ctx.repo.bookReleases.downloadedWithoutAssets();
  for (const release of releases) {
    ctx.repo.transaction(() => {
      assertActive(ctx);
      const current = ctx.repo.bookReleases.importCandidate(release.id);
      if (!current) return;
      ctx.repo.createJob({
        type: "import",
        releaseId: release.id,
        bookId: current.bookId,
        payload: { reason: "reconcile" },
      });
    });
  }
  return "done";
}

export async function processFullLibraryRefreshJob(ctx: { repo: Parameters<typeof scanLibraryRoot>[0] } & Lease & Settings<"libraryRoot">, job: JobRow): Promise<"done"> {
  assertActive(ctx);
  const settings = ctx.getSettings();
  await scanLibraryRoot(ctx.repo, settings.libraryRoot, ctx);
  const books = ctx.repo.catalog.listAllBooks().map((book) => book.id);
  for (const bookId of books) {
    ctx.repo.transaction(() => {
      assertActive(ctx);
      queueMissingCoverGeneration(ctx.repo, bookId);
    });
  }
  return "done";
}
