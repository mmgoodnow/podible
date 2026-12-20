import type { Access } from "../runtime/store-ports";
import type { JobRow } from "../app-types";
import { isExecutionInterruption } from "../runtime/execution-control";
import {
  CURRENT_OPENLIBRARY_METADATA_VERSION,
  hydrateBookFromOpenLibrary,
} from "../library/hydration";

import { assertActive, type Lease, log, type LogSink } from "@podible/application/capabilities";

export function queueStaleMetadataHydration(repo: Access<"catalog" | "listJobsByType" | "createJob">): JobRow | null {
  const stale = repo.catalog.listBooksWithStaleOpenLibraryMetadata(CURRENT_OPENLIBRARY_METADATA_VERSION);
  if (stale.length === 0) return null;

  const existing = repo
    .listJobsByType("metadata_hydration")
    .find((job) => job.status === "queued" || job.status === "running");
  if (existing) return existing;

  return repo.createJob({
    type: "metadata_hydration",
    payload: { targetVersion: CURRENT_OPENLIBRARY_METADATA_VERSION },
    maxAttempts: 20,
  });
}

export async function processMetadataHydrationJob<C extends { repo: Parameters<typeof hydrateBookFromOpenLibrary>[0] } & Lease & LogSink>(ctx: C, job: JobRow): Promise<"done"> {
  assertActive(ctx);
  const stale = ctx.repo.catalog.listBooksWithStaleOpenLibraryMetadata(CURRENT_OPENLIBRARY_METADATA_VERSION);
  const failed: number[] = [];

  for (const row of stale) {
    const book = ctx.repo.catalog.getBook(row.id);
    if (!book) continue;
    try {
      if (!(await hydrateBookFromOpenLibrary(ctx.repo, book, ctx))) {
        failed.push(row.id);
        continue;
      }
    } catch (error) {
      if (isExecutionInterruption(error)) throw error;
      assertActive(ctx);
      failed.push(row.id);
      log(ctx, `[metadata-hydration] book=${row.id} hydrated=0`);
      continue;
    }
    log(ctx, `[metadata-hydration] book=${row.id} version=${CURRENT_OPENLIBRARY_METADATA_VERSION} hydrated=1`);
  }

  if (failed.length > 0) {
    throw new Error(`Open Library metadata hydration failed for book ids: ${failed.join(", ")}`);
  }

  log(ctx, `[metadata-hydration] job=${job.id} hydrated=${stale.length}`);
  return "done";
}
