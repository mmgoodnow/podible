export const bookFormats = ["audio", "ebook"] as const;
export type BookFormat = typeof bookFormats[number];

// These names are persisted. Both book formats can be acquired in one job.
export const bookJobs = {
  feed: "book_feed_match", acquire: "acquire", import: "import",
  rootId: "books",
} as const;

// Declaration order is persisted in the feed worker's resume sequence.
export const formatJobs = {
  movie: { feed: "movie_feed_match", acquire: "movie_acquire", rootId: "movies" },
  tv: { feed: "tv_feed_match", acquire: "tv_acquire", rootId: "tv" },
  audio: bookJobs,
  ebook: bookJobs,
} as const;

export type LibraryFormat = keyof typeof formatJobs;
export const libraryFormats = Object.freeze(Object.keys(formatJobs) as LibraryFormat[]);
