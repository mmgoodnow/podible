import { type bookFeedScope, bookFeedTarget } from "@podible/books/feed";
import { bookFormats } from "@podible/application/formats";
import { createHash } from "node:crypto";
import { matchFeedItems, type FeedDispatch } from "./feed-matching";
import type { LibraryBook, MediaType } from "../app-types";
import { bookIdentity, type BookFeedMatcher, type BookFeedTarget } from "../library/feed-identity";
import type { Listing } from "../media/feed-routing";

type Book = Pick<LibraryBook, "id" | "title" | "author" | "language" | "identifiers" | "addedAt" | "audioStatus" | "ebookStatus">;
type Review = {
  books(): Book[];
  book(bookId: number): Book | null;
  demand(book: Book, media: MediaType): { purpose: string } | null;
  facts(book: Book, media: MediaType): ReturnType<typeof bookFeedScope>;
};

export function hasWantedBookMedia(review: Pick<Review, "books" | "demand">): boolean {
  return review.books().some(book => bookFormats.some(media => review.demand(book, media)));
}

function bookScope(review: Review, book: Book, media: MediaType) {
  const bookId = book.id;
  const demand = review.demand(book, media);
  if (!demand) return null;
  const facts = review.facts(book, media);
  const revision = createHash("sha256").update(JSON.stringify(facts)).digest("hex");
  return { bookId, media, book, revision, upgrade: demand.purpose === "replacement" };
}

export function bookFeedRevision(review: Review, bookId: number, media: MediaType): string | null {
  const book = review.book(bookId);
  return book ? bookScope(review, book, media)?.revision ?? null : null;
}

export function matchBookFeed(ctx: FeedDispatch & {
  review: Review;
  match: BookFeedMatcher;
  busy(bookId: number, media: MediaType): boolean;
  acquire(bookId: number, media: MediaType, ids: number[], note: string, upgrade: boolean): number;
}, entries: Listing[]) {
  const { review } = ctx;
  const releases = entries.map(({ result }) => {
    const mediaType = result.mediaType;
    if (mediaType !== "audio" && mediaType !== "ebook") throw new Error("Not a book feed batch");
    return { ...result, mediaType };
  });
  const formats = [...new Set(releases.map(release => release.mediaType))];
  return matchFeedItems(ctx, {
    entries, decisionScope: "book-rss:match:", adapter: bookIdentity,
    kind: (item: Pick<BookFeedTarget, "media">) => "book:" + item.media,
    inventory: review.books().flatMap(book => formats.map(media => ({ book, media }))),
    lookup({ bookId, media }) {
      const book = review.book(bookId);
      return book && { book, media };
    },
    evaluate: ({ book, media }) => bookScope(review, book, media),
    project: bookFeedTarget,
    match: targets => ctx.match({ targets, releases: structuredClone(releases) }),
    batches: current => [current],
    busy: ({ bookId, media }) => ctx.busy(bookId, media),
    acquire: ({ bookId, media, upgrade }, ids, reasons) =>
      ctx.acquire(bookId, media, ids, reasons.join("\n").slice(0, 4000), upgrade),
  });
}
