import { createHash } from "node:crypto";
import { feedBatch } from "../media/feed-identity";
import { matchFeedItems } from "../worker/feed-matching";
import type { JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import { createMovieFeedMatcher, filmIdentity } from "./agents";
import { movieOfferFromResult } from "./offers";
import { queueMovieAcquisition } from "./service";
import type { SearchResult } from "../media/indexer-gateway";

function revision(policy: string, version: number, nukedSourceId?: number) {
  return createHash("sha256").update(policy).digest("hex") + ":" + version +
    (nukedSourceId === undefined ? "" : `:nuke:${nukedSourceId}`);
}

/** RSS is candidate intake, not authority to replace a movie or bypass the existing agent/policy. */
export async function matchMovieFeed(
  ctx: WorkerContext,
  job: JobRow,
): Promise<"done"> {
  const { releaseIds, shareIdentity } = feedBatch.parse(
    JSON.parse(job.payload_json ?? "{}"),
  );
  const entries = ctx.repo.releaseInbox.entries(releaseIds);
  if (entries.length !== new Set(releaseIds).size)
    throw new Error("RSS inbox entries are missing");
  if (entries.some((entry) => entry.result.mediaType !== "movie"))
    throw new Error("Not a movie feed batch");
  const offers = entries.map((entry) => ({
    ...movieOfferFromResult(entry.result as SearchResult<"movie">),
    inboxId: entry.id,
  }));
  const targets = await durableStep(ctx, "rss:targets", () =>
    ctx.repo.movies
      .targets()
      .filter(
        (target) =>
          ctx.repo.movies.activeRequestCount(target.id) > 0 &&
          ctx.repo.retention.get({ namespace: "movie-target", id: String(target.id) })?.desiredPresence !== "evicted",
      )
      .map((target) => ({
        targetId: target.id,
        movie: ctx.repo.movies.movie(target.movie_id)!,
      })),
  );
  const matcher = ctx.movieFeedMatcher ?? createMovieFeedMatcher(ctx.getSettings(), ctx.modelProvider);
  const matches = await matchFeedItems(ctx, {
    jobId: job.id, shareIdentity, step: "rss:match:", entries, items: targets, adapter: filmIdentity,
    match: batch => matcher({ targets: batch, offers }),
  });
  let pending = [...new Set(matches.map((match) => match.targetId))];
  for (let wave = 0; pending.length; wave++) {
    const busy: number[] = [];
    for (const targetId of pending) {
      ctx.execution?.assertActive();
      const target = ctx.repo.movies.target(targetId);
      const nuke = ctx.repo.releaseHealth.currentMovieNuke(targetId);
      if (
        !target ||
        !ctx.repo.movies.activeRequestCount(targetId) ||
        ctx.repo.retention.get({ namespace: "movie-target", id: String(targetId) })?.desiredPresence === "evicted"
      )
        continue;
      const unfinished = ctx.repo.movies
        .acquisitions(targetId)
        .some(
          (a) =>
            !a.finished_at &&
            a.job_id &&
            ["queued", "running"].includes(
              ctx.repo.getJob(a.job_id)?.status ?? "",
            ),
        );
      if (unfinished) {
        busy.push(targetId);
        continue;
      }
      // Only the affected source's repair invalidates its prior quality-only consideration.
      const targetRevision = revision(target.policy_json, target.revision, nuke?.evidence.source.id);
      const matching = matches.filter((match) => match.targetId === targetId);
      const indexes = [
        ...new Set(matching.flatMap((match) => match.releaseIndexes)),
      ];
      const considered = (index: number) =>
        ctx.repo.releaseInbox.considered(
          entries[index].id,
          "movie",
          targetId,
          targetRevision,
        ) ||
        ctx.repo.releaseInbox.consideredForDispatch(
          entries[index].id,
          "movie",
          targetId,
          job.id,
        );
      const unseen = indexes.filter((index) => !considered(index));
      if (!unseen.length) continue;
      await durableStep(ctx, "rss:dispatch:" + targetId, () =>
        ctx.repo.transaction(() => {
          ctx.execution?.assertActive();
          const current = ctx.repo.movies.target(targetId);
          const currentNuke = ctx.repo.releaseHealth.currentMovieNuke(targetId);
          if (ctx.repo.retention.get({ namespace: "movie-target", id: String(targetId) })?.desiredPresence === "evicted") return;
          if (!ctx.repo.movies.activeRequestCount(targetId)) return;
          if (
            !current ||
            revision(current.policy_json, current.revision, currentNuke?.evidence.source.id) !== targetRevision
          )
            throw new Error(
              "Movie target changed while dispatching RSS candidates",
            );
          const stillUnseen = unseen.filter((index) => !considered(index));
          if (!stillUnseen.length) return;
          const queued = queueMovieAcquisition(
            ctx.repo,
            targetId,
            current.active_version_id && !currentNuke ? "upgrade" : "recovery",
            undefined,
            stillUnseen.map((index) => offers[index]),
          );
          if (queued.shared)
            throw new Error(
              "Movie acquisition became active before RSS dispatch",
            );
          const note = matching
            .map((match) => match.reason)
            .join("\n")
            .slice(0, 4000);
          for (const index of stillUnseen)
            ctx.repo.releaseInbox.consider(
              entries[index].id,
              "movie",
              targetId,
              targetRevision,
              queued.acquisition.job_id!,
              note,
              job.id,
            );
        }),
      );
    }
    if (!busy.length) break;
    if (!ctx.execution)
      throw new Error(
        "Waiting for an active movie acquisition requires durable execution",
      );
    await ctx.execution.sleep("rss:wait-for-targets:" + wave, 60_000);
    pending = busy;
  }
  return "done";
}
