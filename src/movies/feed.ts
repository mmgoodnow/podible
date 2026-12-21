import { movieFeedFacts } from "@podible/movies/feed";
import { createHash } from "node:crypto";
import type { FeedOffer, MatchVideoFeed, VideoFeed } from "../media/feed-routing";
import type { ItemDemand } from "@podible/engine/demand";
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

type Target = { id: number; movie_id: number; policy_json: string; revision: number; active_version_id: number | null };
type FilmInventory = {
  targets(): Target[];
  target(id: number): Target | null;
  demand(target: Target): ItemDemand;
  movie(id: number): Movie | null;
  repairSource(targetId: number): number | undefined;
  busy(targetId: number): boolean;
};

type Scope = {targetId:number;movieId:number;revision:string;upgrade:boolean};

export function routeMovieFeed(films: FilmInventory, feed:VideoFeed,
  matcher:MovieFeedMatcher, matchFeedItems:MatchVideoFeed<Scope>) {
  return matchFeedItems({
    decisionScope: "rss:match:", adapter: filmIdentity,
    match: batch => matcher({ targets: batch, offers: structuredClone(feed.offers) }),
    inventory: films.targets(),
    lookup: ({ targetId }) => films.target(targetId),
    demand: target => [{
      demand: films.demand(target), available: target.active_version_id !== null, replacementEligible: true,
    }],
    evaluateAdmitted(target, admitted) {
      const { revision, repair } = movieFeedFacts(createHash("sha256").update(target.policy_json).digest("hex"),
        target.revision, films.repairSource(target.id));
      return { targetId: target.id, movieId: target.movie_id, revision, upgrade: admitted.replacement.size > 0 && !repair };
    },
    project: ({ targetId, movieId }) => ({ targetId, movie: films.movie(movieId)! }),
    batches: current => [current],
    busy: ({ targetId }) => films.busy(targetId),
    upgrade: batch => batch.upgrade,
  });
}
