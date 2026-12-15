import type { BooksRepo } from "../repo";
import type { BookFormat, LibraryFormat } from "./formats";
import type { CrossSeedScope } from "./cross-seed-state";

export type ReuseDemand = {
  catalog: Pick<BooksRepo["catalog"], "getBookRow">;
  movies: Pick<BooksRepo["movies"], "target">;
  tv: Pick<BooksRepo["tv"], "target">;
  retention: Pick<BooksRepo["retention"], "get">;
};

export function canReuse(repo: { crossSeed: Pick<BooksRepo["crossSeed"], "hasFiles"> } & ReuseDemand, scope: CrossSeedScope) {
  return repo.crossSeed.hasFiles(scope) && reusePolicy[scope.media].demandProblem(repo, scope.targetId) === null;
}

type ReusePolicy = {
  demandProblem(repo: ReuseDemand, id: number): string | null;
  lockKey(id: number): string;
};

export function bookLockKey(media: BookFormat, id: number) {
  return `book:${id}:media:${media}`;
}

export function videoLockKey(media: "movie" | "tv", id: number) {
  return `${media}-target:${id}`;
}

function book(media: BookFormat): ReusePolicy {
  return {
    demandProblem: (repo, id) => repo.catalog.getBookRow(id) ? null : "Reuse book is missing",
    lockKey: id => bookLockKey(media, id),
  };
}

function video(media: "movie" | "tv"): ReusePolicy {
  return {
    demandProblem(repo, id) {
      const intent = repo.retention.get({ namespace: `${media}-target`, id: String(id) });
      const catalog = media === "movie" ? repo.movies : repo.tv;
      return catalog.target(id) && intent?.desiredPresence !== "evicted"
        ? null : "Reuse target is missing or intentionally evicted";
    },
    lockKey: id => media === "tv" ? "reuse:tv:" + id : videoLockKey(media, id),
  };
}

// Only TV serializes add/bind by hash. Other formats must share the
// acquisition lane until they can safely check reuse alongside a download.
export const reusePolicy = {
  audio: book("audio"),
  ebook: book("ebook"),
  movie: video("movie"),
  tv: video("tv"),
} satisfies Record<LibraryFormat, ReusePolicy>;
