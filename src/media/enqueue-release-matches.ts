import type { Access } from "../runtime/store-ports";
import { formatJobs } from "@podible/application/formats";
import type { IndexerMedia } from "./indexer-gateway";

/** Call in the same transaction that inserts the releases. */
export function enqueueReleaseMatches(repo: Access<"createJob">, sourceId: string, media: IndexerMedia, ids: number[]) {
  for (let start = 0; start < ids.length; start += 100) {
    const releaseIds = ids.slice(start, start + 100);
    const key = sourceId + ":" + releaseIds.join(",");
    repo.createJob({
      type: formatJobs[media].feed,
      payload: { releaseIds, shareIdentity: 1 },
      idempotencyKey: "rss-match:" + key, maxAttempts: 3,
    });
  }
}
