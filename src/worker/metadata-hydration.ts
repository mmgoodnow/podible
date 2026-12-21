import type { JobRow } from "../app-types";
import { isExecutionInterruption } from "../runtime/execution-control";
import { CURRENT_OPENLIBRARY_METADATA_VERSION } from "../library/hydration";

import { log, type LogSink } from "@podible/application/capabilities";

type HydrationQueue = {
  catalog: { listBooksWithStaleOpenLibraryMetadata(version: number): readonly { id: number }[] };
  listJobsByType(type: "metadata_hydration"): JobRow[];
  createJob(input: { type: "metadata_hydration"; payload: { targetVersion: number }; maxAttempts: number }): JobRow;
};

export function queueStaleMetadataHydration(repo: HydrationQueue): JobRow | null {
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

type MetadataRefresh = LogSink & {
  active(): void;
  stale(): { id: number; hydrate(): Promise<boolean | null> }[];
};

export async function processMetadataHydrationJob(ctx: MetadataRefresh, jobId: number): Promise<"done"> {
  ctx.active();
  const stale = ctx.stale();
  const failed: number[] = [];

  for (const row of stale) {
    ctx.active();
    try {
      const hydrated = await row.hydrate();
      ctx.active();
      if (hydrated === null) continue;
      if (!hydrated) {
        failed.push(row.id);
        continue;
      }
    } catch (error) {
      if (isExecutionInterruption(error)) throw error;
      ctx.active();
      failed.push(row.id);
      log(ctx, `[metadata-hydration] book=${row.id} hydrated=0`);
      continue;
    }
    log(ctx, `[metadata-hydration] book=${row.id} version=${CURRENT_OPENLIBRARY_METADATA_VERSION} hydrated=1`);
  }

  if (failed.length > 0) {
    throw new Error(`Open Library metadata hydration failed for book ids: ${failed.join(", ")}`);
  }

  log(ctx, `[metadata-hydration] job=${jobId} hydrated=${stale.length}`);
  return "done";
}
