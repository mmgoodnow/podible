import type { Stores } from "../runtime/capabilities";
import type { Access } from "../runtime/store-ports";
import type { WorkerTask, WorkerServices } from "./context";
import { z } from "zod";
import { APIConnectionError, APIError, APIUserAbortError } from "openai";
import { isExecutionInterruption } from "../runtime/execution-control";
import { admitFeed, discoverFeed } from "@podible/engine/feed";
import { refreshFeedOffers } from "../media/feed-offers";
import { releaseOfferFromResult } from "../media/release-offer";
import type { JobRow } from "../app-types";
import { assertActive } from "@podible/application/capabilities";
import {
  feedBatch, feedEvidence, identityByItem, identityReceipt, type FeedEntry, type FeedMatch,
} from "../media/feed-identity";
import { rememberFeedMatch } from "../media/feed-decisions";
import type { FeedRouting, VideoFeed, VideoRouting } from "../media/feed-routing";
import { routeMovieFeed } from "../movies/feed";
import { createMovieFeedMatcher } from "../movies/agents";
import { queueMovieAcquisition } from "../movies/service";
import { routeTvFeed, type TvFeedMatcher } from "../tv/feed";
import { createTvFeedMatcher } from "../tv/feed-agent";
import { queueTvAcquisition } from "../tv/acquisition-input";
import { routeRetainedFeed } from "../media/cross-seed-feed";
import { admitItemCopies, itemFeed, retryItemFeed } from "../media/reuse-items";
import { familyFor } from "../media/item-family";

function transientMatcherFailure(error: unknown): boolean {
  return error instanceof APIConnectionError || error instanceof APIUserAbortError ||
    error instanceof APIError && (error.status === 408 || error.status === 409 || error.status === 429 ||
      error.status !== undefined && error.status >= 500) ||
    error instanceof DOMException && (error.name === "AbortError" || error.name === "TimeoutError");
}

function deferBusyFeed(ctx:Pick<WorkerServices,"assertOperationActive"|"deferProvider">):never {
  assertActive(ctx);
  ctx.deferProvider?.(60_000);
  throw new Error("Active acquisition requires a scheduled retry");
}

async function matchWithRetry<T>(ctx: Pick<WorkerServices, "assertOperationActive" | "deferProvider">, match: () => Promise<T[]>): Promise<T[]> {
  assertActive(ctx);
  try {
    const result = await match();
    assertActive(ctx);
    return result;
  } catch (error) {
    if (isExecutionInterruption(error)) throw error;
    assertActive(ctx);
    if (transientMatcherFailure(error)) ctx.deferProvider?.(60_000);
    throw error;
  }
}

function inboxEntries(ctx: Stores<"releaseInbox">, releaseIds: number[]) {
  const entries = ctx.repo.releaseInbox.entries(releaseIds);
  const wanted = new Set(releaseIds);
  if (entries.length !== wanted.size || entries.some(e => !wanted.delete(e.id)))
    throw new Error("RSS inbox entries are missing");
  return entries;
}

export function readFeed(ctx: Stores<"releaseInbox">, job: JobRow, formats: readonly string[], label: string) {
  const { releaseIds, shareIdentity } = feedBatch.parse(JSON.parse(job.payload_json ?? "{}"));
  const entries = inboxEntries(ctx, releaseIds);
  if (entries.some(e => !formats.includes(e.result.mediaType))) throw new Error(`Not a ${label} feed batch`);
  if (shareIdentity && entries.some(e => e.result.mediaType !== entries[0]!.result.mediaType))
    throw new Error("Mixed feed identity batch");
  return { entries, shareIdentity, jobId: job.id };
}

function readVideoFeed(ctx: Stores<"releaseInbox">, job: JobRow, media: "movie" | "tv") {
  const feed = readFeed(ctx, job, [media], media === "tv" ? "TV" : media);
  const offers = feed.entries.map(entry => ({ ...releaseOfferFromResult(entry.result), inboxId: entry.id }));
  return { ...feed, media, offers };
}

type Repo = Access<"createJob" | "movies">;
type FeedTask = WorkerTask<"releaseInbox" | "createJob" | "transaction">;
type Intake<R, S, B> = {
  evaluate(row: R): S | null;
  job(batch: B, ids: number[], reasons: string[]): Parameters<Repo["createJob"]>[0];
} | (VideoFeed & VideoRouting<R,S,B> & {
  media:"movie"|"tv";
  store: Pick<Repo["movies"], "decision">;
  queue(batch: B, reason: "upgrade" | "recovery"): {
    shared: boolean;
    acquisition: { id: number; job_id: number | null; decision_json: string | null };
  };
});

export async function matchFeedItems<R, T, M extends FeedMatch, S extends { revision: string }, B>(
  ctx: FeedTask,
  input: FeedRouting<R,T,M,S,B> & Intake<R, S, B> & {
    jobId: number;
    kind: (item: T) => string;
    shareIdentity?: 1;
    entries: FeedEntry[];
  },
) {
  const { entries, shareIdentity, adapter } = input;
  const { releaseInbox } = ctx.repo, { reference } = adapter;
  function considered(item: T, revision: string, index: number) {
    const release = entries[index]!.id, kind = input.kind(item), { id } = reference(item);
    return !!(releaseInbox.considered(release, kind, id, revision) ||
      releaseInbox.consideredForDispatch(release, kind, id, input.jobId));
  }
  const evidence = shareIdentity && feedEvidence(entries);
  assertActive(ctx);
  return discoverFeed<T, M, R, S, B>({
    ...input, reference, considered,
    evaluate(row) {
      if ("job" in input) return input.evaluate(row);
      const admitted = admitFeed(input.demand(row));
      return admitted && input.evaluateAdmitted(row, admitted);
    },
    match: (batch, joint, revision) =>
      rememberFeedMatch(ctx.feedDecisions, input.decisionScope + (joint ? "joint" : "match"), entries, batch, adapter,
        pending => matchWithRetry(ctx, () => input.match(structuredClone(pending), joint)), revision),
    share: evidence ? (items, matches) => {
      assertActive(ctx);
      const byTarget = identityByItem(adapter, items, entries, matches);
      ctx.repo.createJob({
        type: "torrent_reuse_feed",
        idempotencyKey: "rss-identity-reuse:" + input.jobId,
        payload: { releaseIds: entries.map(entry => entry.id), identity: { evidence, byTarget } },
        maxAttempts: 3,
      });
    } : undefined,
    transaction: commit => ctx.repo.transaction(() => { assertActive(ctx); return commit(); }),
    enqueue(batch, current, indexes, reasons) {
      if ("job" in input)
        return ctx.repo.createJob(input.job(batch, indexes.map(i => entries[i]!.id), reasons)).id;
      const feedOffers = refreshFeedOffers(ctx.repo, input.media, indexes.map(i => input.offers[i]!));
      const { shared, acquisition } = input.queue(batch, input.upgrade(batch) ? "upgrade" : "recovery");
      if (shared || acquisition.job_id === null) throw new Error("Acquisition became active before RSS dispatch");
      input.store.decision(acquisition.id, {
        ...(acquisition.decision_json ? JSON.parse(acquisition.decision_json) : {}),
        ...input.evidence?.(batch, current, indexes, reasons), feedOffers,
      });
      return acquisition.job_id;
    },
    record(item, revision, index, job, note) {
      releaseInbox.consider(entries[index]!.id, input.kind(item), reference(item).id, revision, job, note, input.jobId);
    },
    defer:()=>deferBusyFeed(ctx),
  });
}

export async function matchMovieFeed(ctx: FeedTask & Stores<"movies" | "admit" | "releaseHealth">, job: JobRow) {
  const feed = readVideoFeed(ctx, job, "movie");
  const matcher = ctx.movieFeedMatcher ?? createMovieFeedMatcher(ctx.getSettings(),ctx.modelProvider);
  return routeMovieFeed(ctx.repo,feed,matcher,routing=>matchFeedItems(ctx,{
    ...feed, ...routing, kind:()=>"movie", store:ctx.repo.movies,
    queue:({targetId},reason)=>queueMovieAcquisition(ctx.repo,targetId,reason),
  }));
}

export async function matchTvFeed(ctx: FeedTask & Stores<"tv" | "admit" | "retention" | "getJsonState">, job: JobRow, injectedMatcher?:TvFeedMatcher) {
  const feed = readVideoFeed(ctx, job, "tv");
  const injected = injectedMatcher ?? ctx.tvFeedMatcher;
  const matcher = injected ?? createTvFeedMatcher(ctx.getSettings(),ctx.modelProvider);
  const joint = feed.shareIdentity && (injected ?? createTvFeedMatcher(ctx.getSettings(),ctx.modelProvider,"joint"));
  return routeTvFeed(ctx.repo,feed,matcher,joint,routing=>matchFeedItems(ctx,{
    ...feed, ...routing, kind:()=>"tv", store:ctx.repo.tv,
    queue:(batch,reason)=>queueTvAcquisition(ctx.repo,batch.requestId,reason,batch.ids),
  }));
}

const retainedBatch = feedBatch.pick({ releaseIds: true }).extend({ identity: identityReceipt.optional() });
type CrossSeedTask = Parameters<typeof routeRetainedFeed>[0] & WorkerTask<"releaseInbox"> & {
  repo: Parameters<typeof retryItemFeed>[0] & Parameters<typeof admitItemCopies>[0];
};
export async function discoverCrossSeeds(ctx: CrossSeedTask, job: JobRow): Promise<"done"> {
  const raw = JSON.parse(job.payload_json ?? "{}");
  if (raw?.workId !== undefined) {
    if (raw.pending!==undefined) {
      assertActive(ctx);
      if (!ctx.itemServices) throw Error("Missing registered family");
      if (retryItemFeed(ctx.repo,ctx.itemServices,job.id,raw)) deferBusyFeed(ctx);
      return "done";
    }
    const batch = itemFeed.parse(raw);
    familyFor(ctx.itemServices?.families,batch.family);
    assertActive(ctx);
    admitItemCopies(ctx.repo,batch,ctx.itemServices);
    return "done";
  }
  const input = retainedBatch.parse(raw);
  const entries = inboxEntries(ctx, input.releaseIds);
  return routeRetainedFeed(ctx,entries,input.identity,run=>matchWithRetry(ctx,run));
}
