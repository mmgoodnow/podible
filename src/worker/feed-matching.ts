import { routeRetainedFeed, type ReuseFeed } from "../media/cross-seed-feed";
import type { Listing } from "../media/feed-routing";
import { APIConnectionError, APIError, APIUserAbortError } from "openai";
import { isExecutionInterruption } from "../runtime/execution-control";
import { admitFeed, discoverFeed } from "@podible/engine/feed";
import { feedEvidence, identityByItem, type FeedEntry, type FeedMatch, type IdentityReceipt } from "../media/feed-identity";
import { rememberFeedMatch, type FeedDecisions } from "../media/feed-decisions";
import type { FeedRouting, VideoFeed, VideoRouting } from "../media/feed-routing";
import { routeMovieFeed, type MovieFeedMatcher } from "../movies/feed";
import { routeTvFeed, type TvFeedMatcher } from "../tv/feed";

function transientMatcherFailure(error: unknown): boolean {
  return error instanceof APIConnectionError || error instanceof APIUserAbortError ||
    error instanceof APIError && (error.status === 408 || error.status === 409 || error.status === 429 ||
      error.status !== undefined && error.status >= 500) ||
    error instanceof DOMException && (error.name === "AbortError" || error.name === "TimeoutError");
}

type Retry = { retry(): never };

export async function matchWithRetry<T>(ctx: Retry, match: () => Promise<T[]>): Promise<T[]> {
  try {
    return await match();
  } catch (error) {
    if (isExecutionInterruption(error)) throw error;
    if (transientMatcherFailure(error)) ctx.retry();
    throw error;
  }
}

export type FeedDispatch = Retry & {
  decisions: FeedDecisions;
  considered(releaseId: number, kind: string, targetId: number, revision: string): boolean;
  consider(releaseId: number, kind: string, targetId: number, revision: string, jobId: number, note: string): void;
  commit(commit: () => boolean): boolean;
  share?(identity: IdentityReceipt): void;
};

type Intake<R, S, B> = {
  evaluate(row: R): S | null;
  acquire(batch: B, ids: number[], reasons: string[]): number;
} | (VideoRouting<R,S,B> & {
  queue(batch: B, reason: "upgrade" | "recovery", indexes: number[], evidence?: object): number;
});

export async function matchFeedItems<R, T, M extends FeedMatch, S extends { revision: string }, B>(
  ctx: FeedDispatch,
  input: FeedRouting<R,T,M,S,B> & Intake<R, S, B> & {
    kind: (item: T) => string;
    receiptTargets?(item: T, revision: string): {id: number; revision: string}[];
    entries: FeedEntry[];
  },
) {
  const { entries, adapter } = input;
  const { reference } = adapter;
  // A grouped match can cover several independently reserved members.
  // Read and commit the same receipt identities under the dispatcher lock.
  function targets(item: T, revision: string) {
    const rows = input.receiptTargets?.(item, revision) ?? [{id: reference(item).id, revision}];
    if (!rows.length) throw Error("Missing feed consideration target");
    return rows;
  }
  function considered(item: T, revision: string, index: number) {
    const release = entries[index]!.id, kind = input.kind(item);
    return targets(item, revision).every(row => ctx.considered(release, kind, row.id, row.revision));
  }
  return discoverFeed<T, M, R, S, B>({
    ...input, reference, considered,
    evaluate(row) {
      if ("acquire" in input) return input.evaluate(row);
      const admitted = admitFeed(input.demand(row));
      return admitted && input.evaluateAdmitted(row, admitted);
    },
    match: (batch, joint, revision) =>
      rememberFeedMatch(ctx.decisions, input.decisionScope + (joint ? "joint" : "match"), entries, batch, adapter,
        pending => matchWithRetry(ctx, () => input.match(structuredClone(pending), joint)), revision),
    share: ctx.share ? (items, matches) => {
      const byTarget = identityByItem(adapter, items, entries, matches);
      ctx.share!({ evidence: feedEvidence(entries), byTarget });
    } : undefined,
    transaction: commit => ctx.commit(commit),
    enqueue(batch, current, indexes, reasons) {
      if ("acquire" in input)
        return input.acquire(batch, indexes.map(i => entries[i]!.id), reasons);
      return input.queue(batch, input.upgrade(batch) ? "upgrade" : "recovery", indexes,
        input.evidence?.(batch, current, indexes, reasons));
    },
    record(item, revision, index, job, note) {
      for (const row of targets(item, revision))
        ctx.consider(entries[index]!.id, input.kind(item), row.id, row.revision, job, note);
    },
    defer: () => ctx.retry(),
  });
}

type Queue = (id: number, reason: "upgrade" | "recovery", indexes: number[]) => number;

export function matchMovieFeed(ctx: FeedDispatch & {
  films: Parameters<typeof routeMovieFeed>[0];
  match: MovieFeedMatcher;
  queue: Queue;
}, feed: VideoFeed) {
  return routeMovieFeed(ctx.films, feed, ctx.match, routing => matchFeedItems(ctx, {
    ...routing, entries: feed.entries, kind: () => "movie",
    queue: ({targetId}, reason, indexes) => ctx.queue(targetId, reason, indexes),
  }));
}

export function matchTvFeed(ctx: FeedDispatch & {
  series: Parameters<typeof routeTvFeed>[0];
  match: TvFeedMatcher;
  joint?: TvFeedMatcher;
  queue(requestId: number, ids: number[], reason: "upgrade" | "recovery", indexes: number[], evidence?: object): number;
}, feed: VideoFeed) {
  return routeTvFeed(ctx.series, feed, ctx.match, ctx.joint, routing => matchFeedItems(ctx, {
    ...routing, entries: feed.entries, kind: () => "tv",
    queue: (batch, reason, indexes, evidence) => ctx.queue(batch.requestId, batch.ids, reason, indexes, evidence),
  }));
}

export async function discoverCrossSeeds(ctx: ReuseFeed, input: { entries: Listing[]; identity?: IdentityReceipt } | undefined) {
  if ("copies" in ctx) {
    ctx.copies();
    return "done" as const;
  }
  if (!input) throw new Error("Missing retained feed batch");
  return routeRetainedFeed(ctx, input.entries, input.identity, run => matchWithRetry(ctx, run));
}
