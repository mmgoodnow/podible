import { APIConnectionError, APIError, APIUserAbortError } from "openai";
import { isExecutionInterruption } from "../runtime/execution-control";
import { durableStep, type WorkerContext } from "./context";
import {
  feedEvidence, identityByItem, validateMatches,
  type FeedEntry, type FeedMatch, type IdentityAdapter,
} from "../media/feed-identity";

function transientMatcherFailure(error: unknown): boolean {
  return error instanceof APIConnectionError || error instanceof APIUserAbortError ||
    error instanceof APIError && (error.status === 408 || error.status === 409 || error.status === 429 ||
      error.status !== undefined && error.status >= 500) ||
    error instanceof DOMException && (error.name === "AbortError" || error.name === "TimeoutError");
}

export async function matchWithRetry<T>(ctx: Pick<WorkerContext, "execution">, name: string, match: () => Promise<T[]>): Promise<T[]> {
  for (let retry = 0; ; retry++) {
    const result = await durableStep<T[] | { retry: true }>(ctx, retry ? `${name}:retry:${retry}` : name, async () => {
      try {
        return await match();
      } catch (error) {
        if (isExecutionInterruption(error)) throw error;
        ctx.execution?.assertActive();
        if (!ctx.execution || !transientMatcherFailure(error)) throw error;
        // A transient outage is not no-match. Persist only intent, never a provider error/body.
        return { retry: true };
      }
    });
    // Keep successful array checkpoints from before durable cooldowns replayable.
    if (Array.isArray(result)) return result;
    if (!ctx.execution) throw new Error("Feed retry requires durable execution");
    await ctx.execution.sleep(`${name}:retry-wait:${retry}`, Math.min(30 * 60_000, 60_000 * 2 ** Math.min(retry, 5)));
  }
}

/** Legacy jobs have a separately enqueued reuse sibling and must replay their original steps. */
export async function matchFeedItems<T, M extends FeedMatch>(
  ctx: Pick<WorkerContext, "execution"> & { repo: Pick<WorkerContext["repo"], "createJob"> },
  input: {
    jobId: number;
    shareIdentity?: 1;
    step: string;
    entries: FeedEntry[];
    items: T[];
    adapter: IdentityAdapter<T, M>;
    match: (batch: T[]) => Promise<M[]>;
  },
) {
  const { items, entries, shareIdentity } = input;
  const matches: M[] = [];
  const evidence = shareIdentity && await durableStep(ctx, "identity:evidence", () => feedEvidence(entries));
  for (let start = 0; start < items.length; start += 100) {
    const batch = items.slice(start, start + 100);
    const name = input.step + start;
    const result = shareIdentity
      ? await matchWithRetry(ctx, name, () => input.match(batch))
      : await durableStep(ctx, name, () => input.match(batch));
    validateMatches(input.adapter, batch, entries, result);
    matches.push(...result);
  }
  if (evidence) {
    // Persist the independent consumer before waiting on busy acquisition items.
    await durableStep(ctx, "identity:reuse", () => {
      ctx.execution?.assertActive();
      const byTarget = identityByItem(input.adapter, items, entries, matches);
      ctx.repo.createJob({
        type: "torrent_reuse_feed",
        idempotencyKey: "rss-identity-reuse:" + input.jobId,
        payload: { releaseIds: entries.map(entry => entry.id), identity: { evidence, byTarget } },
        maxAttempts: 3,
      });
    });
  }
  return matches;
}
