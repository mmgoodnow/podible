import type { FeedOffer } from "../media/feed-routing";
import { filmFields } from "@podible/movies/identity";
import type { IdentityAdapter } from "../media/feed-identity";
import { modelEvidenceText } from "../media/model-evidence";
import type { Movie } from "./types";

type MovieFeedTarget = { targetId: number; movie: Movie };
type MovieFeedMatch = { targetId: number; releaseIndexes: number[]; reason: string };
export type MovieFeedMatcher = (input: {
  targets: MovieFeedTarget[];
  offers: Pick<FeedOffer, "title" | "provider" | "attributes">[];
}) => Promise<MovieFeedMatch[]>;

export const filmIdentity = {
  reference: ({ targetId }) => ({ media: "movie", id: targetId }),
  fields: ({ movie }) => filmFields({
    ...movie,
    title: modelEvidenceText(movie.title),
    originalTitle: modelEvidenceText(movie.originalTitle),
  }),
  restore: ({ targetId }, releaseIndexes) => ({ targetId, releaseIndexes, reason: "Shared film identity" }),
} satisfies IdentityAdapter<MovieFeedTarget, MovieFeedMatch>;
