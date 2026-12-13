import type { LibraryFormat } from "@podible/engine/item";
import type { JobType } from "../app-types";

// These names are persisted. Both book formats can be acquired in one job.
export const bookJobs = {
  feed: "book_feed_match", acquire: "acquire", download: "download", import: "import",
} as const satisfies Record<string, JobType>;

export const formatJobs = {
  movie: { feed: "movie_feed_match", acquire: "movie_acquire" },
  tv: { feed: "tv_feed_match", acquire: "tv_acquire" },
  audio: bookJobs,
  ebook: bookJobs,
} as const satisfies Record<LibraryFormat, { feed: JobType; acquire: JobType }>;
