import type { JobType } from "../app-types";

// Keep the feed iteration order stable for workers resuming an existing sync.
export const screenFormats = ["movie", "tv"] as const;
export const bookFormats = ["audio", "ebook"] as const;
export const libraryFormats = [...screenFormats, ...bookFormats] as const;

export type BookFormat = (typeof bookFormats)[number];
export type ScreenFormat = (typeof screenFormats)[number];
export type LibraryFormat = (typeof libraryFormats)[number];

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
