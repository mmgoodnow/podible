import { bookFormats, bookJobs } from "../media/formats";
import { createHash } from "node:crypto";
import { matchFeedItems, readFeed } from "./feed-matching";
import type { JobRow, MediaType } from "../app-types";
import type { BooksRepo } from "../repo";
import {
  bookIdentity,
  createBookFeedMatcher,
  type BookFeedMatcher,
  type BookFeedTarget,
} from "../library/feed-matcher";
import type { TorznabResult } from "../library/torznab";
import { durableStep, type WorkerContext } from "./context";
import { bookDemand } from "./book-demand";
import { retainedRegistration } from "../library/book-releases";

export type BookFeedContext = WorkerContext & {
  bookFeedMatcher?: BookFeedMatcher;
};

/** Missing slots plus compatible RSS upgrades; no recurring per-title searches. */
export function hasWantedBookMedia(repo: BooksRepo): boolean {
  const canReview = !!repo.getSettings().agents.apiKey.trim();
  return repo
    .catalog.listAllBooks()
    .some(
      (book) =>
        bookFormats.some(media => bookDemand(repo, book, media, canReview)),
    );
}

export function bookFeedRevision(
  ctx: WorkerContext,
  bookId: number,
  media: MediaType,
): string | null {
  const book = ctx.repo.catalog.getBook(bookId);
  if (!book || !bookDemand(ctx.repo, book, media, !!ctx.modelProvider || !!ctx.getSettings().agents.apiKey.trim()))
    return null;
  return createHash("sha256")
    .update(
      JSON.stringify({
        title: book.title,
        author: book.author,
        language: book.language,
        identifiers: book.identifiers,
        media,
        editionPreference: ctx.getSettings().agents.editionPreference,
        releases: ctx.repo
          .bookReleases.forBook(bookId)
          .filter((release) => release.media_type === media)
          .map((release) => [release.id, release.status, release.info_hash]),
        manifestations: ctx.repo
          .assets.listManifestationsByBook(bookId)
          .filter((manifestation) => manifestation.kind === media)
          .map((manifestation) => [
            manifestation.id,
            manifestation.preferred_score,
            manifestation.language,
          ]),
      }),
    )
    .digest("hex");
}

/** Match shared inbox evidence, then atomically dispatch missing-media acquisition and its receipts. */
export async function matchBookFeed(
  ctx: BookFeedContext,
  job: JobRow,
): Promise<"done"> {
  const feed = readFeed(ctx, job, bookFormats, "book");
  const releases = feed.entries.map((entry) => entry.result as TorznabResult);
  const media = new Set(releases.map((release) => release.mediaType));
  const targets = await durableStep(ctx, "book-rss:targets", () =>
    ctx.repo.catalog.listAllBooks().flatMap((book) =>
      [...media].flatMap((kind): BookFeedTarget[] =>
        !bookDemand(ctx.repo, book, kind, !!ctx.modelProvider || !!ctx.getSettings().agents.apiKey.trim())
          ? []
          : [
              {
                bookId: book.id,
                media: kind,
                title: book.title,
                author: book.author,
                language: book.language,
              },
            ],
      ),
    ),
  );
  const kind = (item: BookFeedTarget) => "book:" + item.media;
  return matchFeedItems(ctx, {
    ...feed, prefix: "book-rss", step: "book-rss:match:", items: targets, adapter: bookIdentity, kind,
    match: batch => (ctx.bookFeedMatcher ?? createBookFeedMatcher(ctx.getSettings(), ctx.modelProvider))({
      targets: batch, releases: structuredClone(releases),
    }),
    current(target) {
      const revision = bookFeedRevision(ctx, target.bookId, target.media);
      return revision === null ? null : { target, revision };
    },
    plan({ target }, indexes, reasons) {
      const { bookId, media } = target;
      return { batches: [{
        indexes, busy: ctx.repo.bookReservations(bookId, [media]).length > 0,
        enqueue() {
          // A prior poll may have seen only some parts of this edition.
          const pool = new Set(indexes.map(index => feed.entries[index]!.id));
          for (const entry of ctx.repo.releaseInbox.consideredEntries(kind(target), bookId)) pool.add(entry.id);
          const rejected = ctx.repo.bookReleases.forBook(bookId).filter(release =>
            release.media_type === media && release.status === "failed" && !retainedRegistration(release));
          const book = ctx.repo.catalog.getBook(bookId)!;
          return ctx.repo.createJob({
            type: bookJobs.acquire, bookId,
            payload: {
              bookId, media: [media], feedCandidateIds: [...pool].slice(0, 1000),
              feedRoutingNote: reasons.join("\n").slice(0, 4000),
              considerUpgrade: (media === "audio" ? book.audioStatus : book.ebookStatus) === "imported",
              forceAgent: true,
              rejectedUrls: rejected.map(release => release.url),
              rejectedGuids: rejected.flatMap(release => release.provider_guid ? [release.provider_guid] : []),
              rejectedInfoHashes: rejected.map(release => release.info_hash),
            },
            idempotencyKey: `rss-book-acquire:${job.id}:${bookId}:${media}`,
          }).id;
        },
      }] };
    },
  });
}
