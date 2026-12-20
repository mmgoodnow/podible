import { movieFeedFacts } from "@podible/movies/feed";
import { createHash } from "node:crypto";
import type { MatchVideoFeed, VideoFeed } from "../media/feed-routing";
import type { Access } from "../runtime/store-ports";
import { filmIdentity, type MovieFeedMatcher } from "./agents";

type Scope = {targetId:number;movieId:number;revision:string;upgrade:boolean};

export function routeMovieFeed(repo:Access<"movies"|"releaseHealth">, feed:VideoFeed,
  matcher:MovieFeedMatcher, matchFeedItems:MatchVideoFeed<Scope>) {
  return matchFeedItems({
    decisionScope: "rss:match:", adapter: filmIdentity,
    match: batch => matcher({ targets: batch, offers: structuredClone(feed.offers) }),
    inventory: repo.movies.targets(),
    lookup: ({ targetId }) => repo.movies.target(targetId),
    demand: target => [{
      demand: repo.movies.demand(target), available: target.active_version_id !== null, replacementEligible: true,
    }],
    evaluateAdmitted(target, admitted) {
      const { revision, repair } = movieFeedFacts(createHash("sha256").update(target.policy_json).digest("hex"),
        target.revision, repo.releaseHealth.currentMovieNuke(target.id)?.evidence.source.id);
      return { targetId: target.id, movieId: target.movie_id, revision, upgrade: admitted.replacement.size > 0 && !repair };
    },
    project: ({ targetId, movieId }) => ({ targetId, movie: repo.movies.movie(movieId)! }),
    batches: current => [current],
    busy: ({ targetId }) => !!repo.movies.currentAcquisition(targetId),
    upgrade: batch => batch.upgrade,
  });
}
