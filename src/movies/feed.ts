import { admitItem } from "@podible/engine/rules";
import { createHash } from "node:crypto";
import { matchFeedItems, readVideoFeed } from "../worker/feed-matching";
import type { JobRow } from "../app-types";
import type { WorkerContext } from "../worker/context";
import { createMovieFeedMatcher, filmIdentity } from "./agents";
import { queueMovieAcquisition } from "./service";

function revision(policy: string, version: number, nukedSourceId?: number) {
  return createHash("sha256").update(policy).digest("hex") + ":" + version +
    (nukedSourceId === undefined ? "" : `:nuke:${nukedSourceId}`);
}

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
    evaluate(target) {
      const admitted = admitItem(ctx.repo.movies.demand(target), {
        available: target.active_version_id !== null, allowReplacement: () => true,
      });
      if (!admitted) return null;
      const targetId = target.id;
      const nuke = ctx.repo.releaseHealth.currentMovieNuke(targetId);
      return { targetId, movieId: target.movie_id, revision: revision(target.policy_json, target.revision, nuke?.evidence.source.id),
        upgrade: admitted.purpose === "replacement" && !nuke };
    },
    project: ({ targetId, movieId }) => ({ targetId, movie: ctx.repo.movies.movie(movieId)! }),
    batches: current => [current],
    busy: ({ targetId }) => !!ctx.repo.movies.currentAcquisition(targetId),
    store: ctx.repo.movies,
    upgrade: batch => batch.upgrade,
    queue: ({ targetId }, reason) => queueMovieAcquisition(ctx.repo, targetId, reason),
  });
}
