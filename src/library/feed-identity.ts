import type { MediaType } from "../app-types";
import type { FeedEntry, IdentityAdapter } from "../media/feed-identity";
import { modelEvidenceText } from "../media/model-evidence";

export type BookFeedTarget = {
  bookId: number;
  media: MediaType;
  title: string;
  author: string;
  language: string | null;
};
export type BookFeedMatch = {
  bookId: number;
  media: MediaType;
  releaseIndexes: number[];
  reason: string;
};
export type BookFeedMatcher = (input: {
  targets: BookFeedTarget[];
  releases: (FeedEntry["result"] & { mediaType: MediaType })[];
}) => Promise<BookFeedMatch[]>;

export const bookIdentity = {
  reference: ({ bookId, media }) => ({ media, id: bookId }),
  fields: target => ({
    title: modelEvidenceText(target.title),
    author: modelEvidenceText(target.author),
    language: target.language ? modelEvidenceText(target.language, 80) : null,
    media: target.media,
  }),
  restore: ({ bookId, media }, releaseIndexes) => ({ bookId, media, releaseIndexes, reason: "Shared book identity" }),
} satisfies IdentityAdapter<BookFeedTarget, BookFeedMatch>;
