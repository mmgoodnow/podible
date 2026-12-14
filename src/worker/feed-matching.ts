import { createHash } from "node:crypto";
import { z } from "zod";
import { itemKey } from "@podible/engine/item";
import { APIConnectionError, APIError, APIUserAbortError } from "openai";
import { isExecutionInterruption } from "../runtime/execution-control";
import { durableStep, type WorkerContext } from "./context";
import {
  feedEvidence, identityByItem, validateMatches,
  type FeedEntry, type FeedMatch, type IdentityAdapter,
} from "../media/feed-identity";

// Cache only typed routing decisions. Identity-only receipts intentionally omit
// reuseOnly, so they cannot authorize a download after a busy-item wait.
const route = z.object({ item: z.number().int().nonnegative(), reason: z.string(),
  releaseIndexes: z.array(z.number().int().nonnegative()), reuseOnly: z.boolean().optional() }).strict();
const savedRoutes = z.record(z.string(), z.array(route));
export function feedDecisions(input: unknown, save: (next: z.infer<typeof savedRoutes>) => void) {
  const rows = savedRoutes.parse(input);
  return {
    read: (id: string) => rows[id],
    write(id: string, decisions: z.infer<typeof route>[]) {
      rows[id] = z.array(route).parse(decisions);
      save(rows);
    },
  };
}
export type FeedDecisions = ReturnType<typeof feedDecisions>;

function transientMatcherFailure(error: unknown): boolean {
  return error instanceof APIConnectionError || error instanceof APIUserAbortError ||
    error instanceof APIError && (error.status === 408 || error.status === 409 || error.status === 429 ||
      error.status !== undefined && error.status >= 500) ||
    error instanceof DOMException && (error.name === "AbortError" || error.name === "TimeoutError");
}

export async function matchWithRetry<T>(ctx: Pick<WorkerContext, "execution" | "deferProvider" | "feedDecisions">, name: string, match: () => Promise<T[]>): Promise<T[]> {
  for (let retry = 0; ; retry++) {
    const result = await durableStep<T[] | { retry: true }>(ctx, retry ? `${name}:retry:${retry}` : name, async () => {
      try {
        return await match();
      } catch (error) {
        if (isExecutionInterruption(error)) throw error;
        ctx.execution?.assertActive();
        if (!transientMatcherFailure(error)) throw error;
        ctx.deferProvider?.(60_000);
        if (!ctx.execution) throw error;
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

export async function rememberFeedMatch<T, M extends FeedMatch>(
  decisions: FeedDecisions | undefined, name: string, entries: FeedEntry[], batch: T[],
  adapter: IdentityAdapter<T, M>, matchBatch: () => Promise<M[]>,
): Promise<M[]> {
  const key = decisions && createHash("sha256")
    .update(JSON.stringify([name, feedEvidence(entries), batch])).digest("hex");
  const saved = key ? decisions?.read(key) : undefined;
  const result = saved ? saved.map(({ item, releaseIndexes, reason, reuseOnly }) => {
    if (!batch[item]) throw new Error("Feed decision outside its batch");
    return { ...adapter.restore(batch[item], releaseIndexes), reason, ...(reuseOnly === undefined ? {} : { reuseOnly }) };
  }) : await matchBatch();
  validateMatches(adapter, batch, entries, result);
  if (!saved && key) {
    const ids = batch.map(item => itemKey(adapter.reference(item)));
    decisions!.write(key, result.map(match => ({
      item: ids.indexOf(itemKey(adapter.reference(match))), releaseIndexes: match.releaseIndexes,
      reason: match.reason, ...("reuseOnly" in match && typeof match.reuseOnly === "boolean" ? { reuseOnly: match.reuseOnly } : {}),
    })));
  }
  return result;
}

/** Legacy jobs have a separately enqueued reuse sibling and must replay their original steps. */
export async function matchFeedItems<T, M extends FeedMatch>(
  ctx: Pick<WorkerContext, "execution" | "deferProvider" | "feedDecisions"> & { repo: Pick<WorkerContext["repo"], "createJob"> },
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
    const result = await rememberFeedMatch(ctx.feedDecisions, name, entries, batch, input.adapter, () =>
      shareIdentity ? matchWithRetry(ctx, name, () => input.match(batch))
        : durableStep(ctx, name, () => input.match(batch)));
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
