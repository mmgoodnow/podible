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
import type { WorkerContext } from "./context";
import { bookDemand } from "./book-demand";
import { retainedRegistration } from "../library/book-releases";

export type BookFeedContext = WorkerContext & {
  bookFeedMatcher?: BookFeedMatcher;
};

/** Missing slots plus compatible RSS upgrades; no recurring per-title searches. */
export function hasWantedBookMedia(repo: BooksRepo): boolean {
  const canReview = !!repo.getSettings().agents.apiKey.trim();
  return repo.catalog.listAllBooks().some(book =>
    bookFormats.some(media => bookDemand(repo, book, media, canReview)));
}

function bookScope(ctx: WorkerContext, bookId: number, media: MediaType) {
  const book = ctx.repo.catalog.getBook(bookId);
  const agents = ctx.getSettings().agents;
  const demand = book && bookDemand(ctx.repo, book, media, !!ctx.modelProvider || !!agents.apiKey.trim());
  if (!book || !demand) return null;
  const releases = ctx.repo.bookReleases.forBook(bookId).filter(row => row.media_type === media);
  const revision = createHash("sha256").update(JSON.stringify({
    title: book.title, author: book.author, language: book.language, identifiers: book.identifiers,
    media, editionPreference: agents.editionPreference,
    releases: releases.map(row => [row.id, row.status, row.info_hash]),
    manifestations: ctx.repo.assets.listManifestationsByBook(bookId)
      .filter(row => row.kind === media).map(row => [row.id, row.preferred_score, row.language]),
  })).digest("hex");
  return { bookId, media, revision, releases, upgrade: demand.purpose === "replacement" };
}

export function bookFeedRevision(ctx: WorkerContext, bookId: number, media: MediaType): string | null {
  return bookScope(ctx, bookId, media)?.revision ?? null;
}

export async function matchBookFeed(ctx: BookFeedContext, job: JobRow): Promise<"done"> {
  const feed = readFeed(ctx, job, bookFormats, "book");
  const releases = feed.entries.map(entry => entry.result as TorznabResult);
  const formats = [...new Set(releases.map(release => release.mediaType))];
  const canReview = !!ctx.modelProvider || !!ctx.getSettings().agents.apiKey.trim();
  const targets = ctx.repo.catalog.listAllBooks().flatMap(book =>
    formats.filter(media => bookDemand(ctx.repo, book, media, canReview))
      .map(media => ({ bookId: book.id, media, title: book.title, author: book.author, language: book.language })));
  const kind = (item: Pick<BookFeedTarget, "media">) => "book:" + item.media;
  return matchFeedItems(ctx, {
    ...feed, decisionScope: "book-rss:match:", items: targets, adapter: bookIdentity, kind,
    match: batch => (ctx.bookFeedMatcher ?? createBookFeedMatcher(ctx.getSettings(), ctx.modelProvider))({
      targets: batch, releases: structuredClone(releases),
    }),
    current: target => bookScope(ctx, target.bookId, target.media),
    batches: current => [current],
    busy: ({ bookId, media }) => ctx.repo.bookReservations(bookId, [media]).length > 0,
    job(target, ids, reasons) {
      const { bookId, media } = target;
      // A prior poll may have seen only some parts of this edition.
      const prior = ctx.repo.releaseInbox.consideredEntries(kind(target), bookId);
      const pool = new Set([...ids, ...prior.map(entry => entry.id)]);
      const rejected = target.releases.filter(row => row.status === "failed" && !retainedRegistration(row));
      return {
        type: bookJobs.acquire, bookId,
        payload: {
          bookId, media: [media], feedCandidateIds: [...pool].slice(0, 1000),
          feedRoutingNote: reasons.join("\n").slice(0, 4000),
          considerUpgrade: target.upgrade,
          forceAgent: true,
          rejectedUrls: rejected.map(release => release.url),
          rejectedGuids: rejected.flatMap(release => release.provider_guid ? [release.provider_guid] : []),
          rejectedInfoHashes: rejected.map(release => release.info_hash),
        },
        idempotencyKey: `rss-book-acquire:${job.id}:${bookId}:${media}`,
      };
    },
  });
}
