import { createHash } from "node:crypto";
import { z } from "zod";
import { itemKey } from "@podible/engine/item";
import { APIConnectionError, APIError, APIUserAbortError } from "openai";
import { isExecutionInterruption } from "../runtime/execution-control";
import { admitFeed, discoverFeed, type FeedCoverage, type FeedDemand } from "@podible/engine/feed";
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
    write(decisions: z.infer<typeof savedRoutes>) {
      Object.assign(rows, savedRoutes.parse(decisions));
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

export function deferBusyFeed(ctx:Pick<WorkerContext,"assertOperationActive"|"deferProvider">):never {
  assertWorkerActive(ctx);
  ctx.deferProvider?.(60_000);
  throw new Error("Active acquisition requires a scheduled retry");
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
  adapter: IdentityAdapter<T, M>, matchBatch: (pending: T[]) => Promise<M[]>,
  revision?: (item: T) => string,
): Promise<M[]> {
  if (!decisions) {
    const matches = await matchBatch(batch);
    validateMatches(adapter, batch, entries, matches);
    return matches;
  }
  // Acquisition retries can lose already dispatched siblings or move across
  // batch boundaries. Keep one receipt per scope, but checkpoint once per call.
  // Retained-work consumers still evaluate their entire batch as a unit.
  const evidence = feedEvidence(entries);
  const groups = revision ? batch.map(item => [item]) : [batch];
  const pending: T[] = [], known: M[] = [];
  const writes: z.infer<typeof savedRoutes> = {};
  const destinations = new Map<string, { key: string; item: number }>();
  for (const group of groups) {
    const key = createHash("sha256").update(JSON.stringify(revision
      ? [name, evidence, group[0], revision(group[0]!)] : [name, evidence, group])).digest("hex");
    const saved = decisions.read(key);
    if (!saved) {
      writes[key] = [];
      pending.push(...group);
      group.forEach((target, item) => destinations.set(itemKey(adapter.reference(target)), { key, item }));
      continue;
    }
    for (const { item, releaseIndexes, reason, reuseOnly } of saved) {
      if (!group[item]) throw new Error("Feed decision outside its batch");
      known.push({ ...adapter.restore(group[item], releaseIndexes), reason,
        ...(reuseOnly === undefined ? {} : { reuseOnly }) });
    }
  }
  validateMatches(adapter, batch, entries, known);
  if (!pending.length) return known;
  const fresh = await matchBatch(pending);
  validateMatches(adapter, pending, entries, fresh);
  for (const match of fresh) {
    const { key, item } = destinations.get(itemKey(adapter.reference(match)))!;
    writes[key]!.push({ item, releaseIndexes: match.releaseIndexes, reason: match.reason,
      ...(match.reuseOnly === undefined ? {} : { reuseOnly: match.reuseOnly }) });
  }
  decisions.write(writes);
  return [...known, ...fresh];
}

export function inboxEntries(ctx: Pick<WorkerContext, "repo">, releaseIds: number[]) {
  const entries = ctx.repo.releaseInbox.entries(releaseIds);
  const wanted = new Set(releaseIds);
  if (entries.length !== wanted.size || entries.some(e => !wanted.delete(e.id)))
    throw new Error("RSS inbox entries are missing");
  return entries;
}

export function readFeed(ctx: WorkerContext, job: JobRow, formats: readonly string[], label: string) {
  const { releaseIds, shareIdentity } = feedBatch.parse(JSON.parse(job.payload_json ?? "{}"));
  const entries = inboxEntries(ctx, releaseIds);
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
type Intake<R, S, B> = {
  evaluate(row: R): S | null;
  job(batch: B, ids: number[], reasons: string[]): Parameters<Repo["createJob"]>[0];
} | (ReturnType<typeof readVideoFeed> & {
  demand(row: R): Iterable<FeedDemand>;
  evaluateAdmitted(row: R, admitted: NonNullable<ReturnType<typeof admitFeed>>): S | null;
  store: Pick<Repo["movies"], "decision">;
  upgrade(batch: B): boolean;
  queue(batch: B, reason: "upgrade" | "recovery"): {
    shared: boolean;
    acquisition: { id: number; job_id: number | null; decision_json: string | null };
  };
  evidence?(batch: B, current: S, indexes: number[], reasons: string[]): object;
});

export async function matchFeedItems<R, T, M extends FeedMatch, S extends { revision: string }, B>(
  ctx: WorkerContext,
  input: FeedCoverage<S, B> & Intake<R, S, B> & {
    jobId: number;
    kind: (item: T) => string;
    inventory: Iterable<R>;
    lookup(item: T): R | null | undefined;
    project(scope: S): T;
    shareIdentity?: 1;
    decisionScope: string;
    entries: FeedEntry[];
    adapter: IdentityAdapter<T, M>;
    match: (batch: T[], joint: boolean) => Promise<M[]>;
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
  assertWorkerActive(ctx);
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
      assertWorkerActive(ctx);
      const byTarget = identityByItem(adapter, items, entries, matches);
      ctx.repo.createJob({
        type: "torrent_reuse_feed",
        idempotencyKey: "rss-identity-reuse:" + input.jobId,
        payload: { releaseIds: entries.map(entry => entry.id), identity: { evidence, byTarget } },
        maxAttempts: 3,
      });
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
    defer:()=>deferBusyFeed(ctx),
  });
}
