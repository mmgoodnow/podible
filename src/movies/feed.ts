import { admitItem } from "@podible/engine/rules";
import { createHash } from "node:crypto";
import { matchFeedItems, readFeed } from "../worker/feed-matching";
import type { JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import { createMovieFeedMatcher, filmIdentity } from "./agents";
import { releaseOfferFromResult } from "../media/offers";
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
  const feed = readFeed(ctx, job, ["movie"], "movie");
  const offers = feed.entries.map(entry => ({ ...releaseOfferFromResult(entry.result), inboxId: entry.id }));
  const demand = (row: { id: number; movie_id: number; active_version_id: number | null }) =>
    admitItem(ctx.repo.movies.demand(row), {
      available: row.active_version_id !== null, allowReplacement: () => true,
    });
  const targets = await durableStep(ctx, "rss:targets", () =>
    ctx.repo.movies
      .targets()
      .filter(demand)
      .map((target) => ({
        targetId: target.id,
        movie: ctx.repo.movies.movie(target.movie_id)!,
      })),
  );
  const matcher = ctx.movieFeedMatcher ?? createMovieFeedMatcher(ctx.getSettings(), ctx.modelProvider);
  return matchFeedItems(ctx, {
    ...feed, prefix: "rss", step: "rss:match:", items: targets, adapter: filmIdentity, kind: () => "movie",
    match: batch => matcher({ targets: batch, offers: structuredClone(offers) }),
    current({ targetId }) {
      const target = ctx.repo.movies.target(targetId);
      const admitted = target && demand(target);
      if (!target || !admitted) return null;
      const nuke = ctx.repo.releaseHealth.currentMovieNuke(targetId);
      return { targetId, revision: revision(target.policy_json, target.revision, nuke?.evidence.source.id),
        upgrade: admitted.purpose === "replacement" && !nuke };
    },
    plan({ targetId, upgrade }, indexes) {
      return { batches: [{
        indexes, busy: !!ctx.repo.movies.currentAcquisition(targetId),
        enqueue() {
          const queued = queueMovieAcquisition(ctx.repo, targetId, upgrade ? "upgrade" : "recovery",
            undefined, indexes.map(index => offers[index]!));
          if (queued.shared) throw new Error("Movie acquisition became active before RSS dispatch");
          return queued.acquisition.job_id!;
        },
      }] };
    },
  });
}
