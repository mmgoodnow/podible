import type { BooksRepo } from "../repo";
import type { IndexerMedia } from "./indexer-gateway";

/** Call in the same transaction that inserts the releases. */
export function enqueueReleaseMatches(repo: Pick<BooksRepo, "createJob">, sourceId: string, media: IndexerMedia, ids: number[]) {
  for (let start = 0; start < ids.length; start += 100) {
    const releaseIds = ids.slice(start, start + 100);
    const key = sourceId + ":" + releaseIds.join(",");
    repo.createJob({
      type: media === "movie" ? "movie_feed_match" : media === "tv" ? "tv_feed_match" : "book_feed_match",
      payload: { releaseIds, shareIdentity: 1 },
      idempotencyKey: "rss-match:" + key, maxAttempts: 3,
    });
  }
}
