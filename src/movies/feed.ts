import { movieFeedFacts } from "@podible/movies/feed";
import { createHash } from "node:crypto";
import { matchFeedItems, readVideoFeed } from "../worker/feed-matching";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "../worker/context";
import { createMovieFeedMatcher, filmIdentity } from "./agents";
import { queueMovieAcquisition } from "./service";

/** RSS is candidate intake, not authority to replace a movie or bypass the existing agent/policy. */
export async function matchMovieFeed(
  ctx: WorkerContext,
  job: JobRow,
): Promise<"done"> {
  const feed = readVideoFeed(ctx, job, "movie");
  const matcher = ctx.movieFeedMatcher ?? createMovieFeedMatcher(ctx.getSettings(), ctx.modelProvider);
  return matchFeedItems(ctx, {
    ...feed, decisionScope: "rss:match:", adapter: filmIdentity, kind: () => "movie",
    match: batch => matcher({ targets: batch, offers: structuredClone(feed.offers) }),
    inventory: ctx.repo.movies.targets(),
    lookup: ({ targetId }) => ctx.repo.movies.target(targetId),
    demand: target => [{
      demand: ctx.repo.movies.demand(target), available: target.active_version_id !== null, replacementEligible: true,
    }],
    evaluateAdmitted(target, admitted) {
      const { revision, repair } = movieFeedFacts(createHash("sha256").update(target.policy_json).digest("hex"),
        target.revision, ctx.repo.releaseHealth.currentMovieNuke(target.id)?.evidence.source.id);
      return { targetId: target.id, movieId: target.movie_id, revision, upgrade: admitted.replacement.size > 0 && !repair };
    },
    project: ({ targetId, movieId }) => ({ targetId, movie: ctx.repo.movies.movie(movieId)! }),
    batches: current => [current],
    busy: ({ targetId }) => !!ctx.repo.movies.currentAcquisition(targetId),
    store: ctx.repo.movies,
    upgrade: batch => batch.upgrade,
    queue: ({ targetId }, reason) => queueMovieAcquisition(ctx.repo, targetId, reason),
  });
}
