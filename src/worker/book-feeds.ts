import type { Stores } from "../runtime/capabilities";
import type { Access } from "../runtime/store-ports";
import type { WorkerTask } from "./context";
import { bookCandidates, bookFeedScope, bookFeedTarget } from "@podible/books/feed";
import { bookFormats, bookJobs } from "@podible/application/formats";
import { createHash } from "node:crypto";
import { matchFeedItems, readFeed } from "./feed-matching";
import type { JobRow, LibraryBook, MediaType } from "../app-types";
import {
  bookIdentity,
  createBookFeedMatcher,
  type BookFeedMatcher,
  type BookFeedTarget,
} from "../library/feed-matcher";
import type { TorznabResult } from "../media/indexer-gateway";
import { bookDemand } from "./book-demand";

type BookReview = WorkerTask<"catalog" | "assets" | "bookReleases" | "retention" | "getJsonState">;
export type BookFeedContext = BookReview & Parameters<typeof matchFeedItems>[0] & Stores<"bookReservations"> & {
  bookFeedMatcher?: BookFeedMatcher;
};

/** Missing slots plus compatible RSS upgrades; no recurring per-title searches. */
export function hasWantedBookMedia(repo: Access<"getSettings" | "catalog"> & Parameters<typeof bookDemand>[0]): boolean {
  const canReview = !!repo.getSettings().agents.apiKey.trim();
  return repo.catalog.listAllBooks().some(book =>
    bookFormats.some(media => bookDemand(repo, book, media, canReview)));
}

function bookScope(ctx: BookReview, book: LibraryBook, media: MediaType) {
  const bookId = book.id;
  const agents = ctx.getSettings().agents;
  const demand = bookDemand(ctx.repo, book, media, !!ctx.modelProvider || !!agents.apiKey.trim());
  if (!demand) return null;
  const releases = ctx.repo.bookReleases.forBook(bookId).filter(row => row.media_type === media);
  const facts = bookFeedScope(book, media, agents.editionPreference, releases, ctx.repo.assets.listManifestationsByBook(bookId));
  const revision = createHash("sha256").update(JSON.stringify(facts)).digest("hex");
  return { bookId, media, book, revision, releases, upgrade: demand.purpose === "replacement" };
}

export function bookFeedRevision(ctx: BookReview, bookId: number, media: MediaType): string | null {
  const book = ctx.repo.catalog.getBook(bookId);
  return book ? bookScope(ctx, book, media)?.revision ?? null : null;
}

export async function matchBookFeed(ctx: BookFeedContext, job: JobRow): Promise<"done"> {
  const feed = readFeed(ctx, job, bookFormats, "book");
  const releases = feed.entries.map(entry => entry.result as TorznabResult);
  const formats = [...new Set(releases.map(release => release.mediaType))];
  const kind = (item: Pick<BookFeedTarget, "media">) => "book:" + item.media;
  return matchFeedItems(ctx, {
    ...feed, decisionScope: "book-rss:match:", adapter: bookIdentity, kind,
    inventory: ctx.repo.catalog.listAllBooks().flatMap(book => formats.map(media => ({ book, media }))),
    lookup({ bookId, media }) {
      const book = ctx.repo.catalog.getBook(bookId);
      return book && { book, media };
    },
    evaluate: ({ book, media }) => bookScope(ctx, book, media),
    project: bookFeedTarget,
    match: batch => (ctx.bookFeedMatcher ?? createBookFeedMatcher(ctx.getSettings(), ctx.modelProvider))({
      targets: batch, releases: structuredClone(releases),
    }),
    batches: current => [current],
    busy: ({ bookId, media }) => ctx.repo.bookReservations(bookId, [media]).length > 0,
    job(target, ids, reasons) {
      const { bookId, media } = target;
      const prior = ctx.repo.releaseInbox.consideredEntries(kind(target), bookId);
      return {
        type: bookJobs.acquire, bookId,
        payload: {
          bookId, media: [media], ...bookCandidates(ids, prior, target.releases),
          feedRoutingNote: reasons.join("\n").slice(0, 4000),
          considerUpgrade: target.upgrade,
          forceAgent: true,
        },
        idempotencyKey: `rss-book-acquire:${job.id}:${bookId}:${media}`,
      };
    },
  });
}
