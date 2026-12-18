import { createHash } from "node:crypto";
import { z } from "zod";
import { itemKey } from "@podible/engine/item";
import { APIConnectionError, APIError, APIUserAbortError } from "openai";
import { isExecutionInterruption } from "../runtime/execution-control";
import { dispatchFeed, type FeedCoverage } from "@podible/engine/feed";
import { refreshFeedOffers } from "../media/feed-offers";
import { releaseOfferFromResult } from "../media/release-offer";
import type { JobRow } from "../app-types";
import { assertWorkerActive, type WorkerContext } from "./context";
import {
  feedBatch, feedEvidence, identityByItem, validateMatches,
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

export async function matchWithRetry<T>(ctx: Pick<WorkerContext, "assertOperationActive" | "deferProvider">, match: () => Promise<T[]>): Promise<T[]> {
  assertWorkerActive(ctx);
  try {
    const result = await match();
    assertWorkerActive(ctx);
    return result;
  } catch (error) {
    if (isExecutionInterruption(error)) throw error;
    assertWorkerActive(ctx);
    if (transientMatcherFailure(error)) ctx.deferProvider?.(60_000);
    throw error;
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

export function readFeed(ctx: WorkerContext, job: JobRow, formats: readonly string[], label: string) {
  const { releaseIds, shareIdentity } = feedBatch.parse(JSON.parse(job.payload_json ?? "{}"));
  const entries = ctx.repo.releaseInbox.entries(releaseIds);
  const wanted = new Set(releaseIds);
  if (entries.length !== wanted.size || entries.some(e => !wanted.has(e.id))) throw new Error("RSS inbox entries are missing");
  if (entries.some(e => !formats.includes(e.result.mediaType))) throw new Error(`Not a ${label} feed batch`);
  if (shareIdentity && entries.some(e => e.result.mediaType !== entries[0]!.result.mediaType))
    throw new Error("Mixed feed identity batch");
  return { entries, shareIdentity, jobId: job.id };
}

export function readVideoFeed(ctx: WorkerContext, job: JobRow, media: "movie" | "tv") {
  const feed = readFeed(ctx, job, [media], media === "tv" ? "TV" : media);
  const offers = feed.entries.map(entry => ({ ...releaseOfferFromResult(entry.result), inboxId: entry.id }));
  return { ...feed, media, offers };
}

type Repo = WorkerContext["repo"];
type Intake<S, B> = {
  job(batch: B, ids: number[], reasons: string[]): Parameters<Repo["createJob"]>[0];
} | (ReturnType<typeof readVideoFeed> & {
  store: Pick<Repo["movies"], "decision">;
  upgrade(batch: B): boolean;
  queue(batch: B, reason: "upgrade" | "recovery"): {
    shared: boolean;
    acquisition: { id: number; job_id: number | null; decision_json: string | null };
  };
  evidence?(batch: B, current: S, indexes: number[], reasons: string[]): object;
});

export async function matchFeedItems<T, M extends FeedMatch, S extends { revision: string }, B>(
  ctx: WorkerContext,
  input: FeedCoverage<S, B> & Intake<S, B> & {
    jobId: number;
    kind: (item: T) => string;
    current(item: T): S | null | undefined;
    snapshot?(item: T): string;
    retarget?(current: S): T;
    shareIdentity?: 1;
    decisionScope: string;
    entries: FeedEntry[];
    items: T[];
    adapter: IdentityAdapter<T, M>;
    match: (batch: T[], joint: boolean) => Promise<M[]>;
  },
) {
  const { entries, shareIdentity, adapter, snapshot, retarget } = input;
  const { releaseInbox } = ctx.repo, { reference } = adapter;
  function considered(item: T, revision: string, index: number) {
    const release = entries[index]!.id, kind = input.kind(item), { id } = reference(item);
    return !!(releaseInbox.considered(release, kind, id, revision) ||
      releaseInbox.consideredForDispatch(release, kind, id, input.jobId));
  }
  const items = snapshot ? input.items.filter(item =>
    entries.some((_, i) => !considered(item, snapshot(item), i))) : input.items;
  const routeBatch = (batch: T[], name: string, joint: boolean) =>
    rememberFeedMatch(ctx.feedDecisions, name, entries, batch, adapter, () =>
      matchWithRetry(ctx, () => input.match(structuredClone(batch), joint)));
  const matches: M[] = [];
  const evidence = shareIdentity && feedEvidence(entries);
  for (let start = 0; start < items.length; start += 100) {
    const batch = items.slice(start, start + 100);
    matches.push(...await routeBatch(batch, input.decisionScope + start, !!shareIdentity));
  }
  if (evidence) {
    // Persist the independent consumer before waiting on busy acquisition items.
    assertWorkerActive(ctx);
    const byTarget = identityByItem(input.adapter, items, entries, matches);
    ctx.repo.createJob({
      type: "torrent_reuse_feed",
      idempotencyKey: "rss-identity-reuse:" + input.jobId,
      payload: { releaseIds: entries.map(entry => entry.id), identity: { evidence, byTarget } },
      maxAttempts: 3,
    });
  }
  assertWorkerActive(ctx);
  return dispatchFeed<T, S, M, B>({
    ...input, items, matches, reference, considered,
    refresh: snapshot && retarget ? async (item, current) => {
      if (current.revision !== snapshot(item))
        return routeBatch([retarget(current)], input.decisionScope + "refresh", false);
    } : undefined,
    transaction: commit => ctx.repo.transaction(() => { assertWorkerActive(ctx); return commit(); }),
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
    defer() {
      assertWorkerActive(ctx);
      ctx.deferProvider?.(60_000);
      throw new Error("Active acquisition requires a scheduled retry");
    },
  });
}
