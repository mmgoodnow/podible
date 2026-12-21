import { IndexerError, indexerFailure, type IndexerFailure } from "@podible/application/providers";
import type { LibraryFormat } from "@podible/application/formats";
import { isExecutionInterruption } from "../runtime/execution-control";
import { matchRetainedItem, type ReuseMatching } from "../media/reuse-matching";
import type { Listing } from "../media/feed-routing";
import { providerCursor, type Snapshot, type Target, type TargetProgress } from "../media/backfill-progress";

type Count = { queued: number; skipped: number };
type Routing = {
  matching: ReuseMatching;
  eligible(scope: Target["scope"]): boolean;
  receipt(step: string): Count | null;
  record(step: string, scope: Target["scope"], ids: number[], considered: number): Count;
  progress(index: number): TargetProgress;
  update(index: number, change: (target: TargetProgress) => void, marker?: string): void;
};
type Inventory = Routing & {
  inventory(): Snapshot;
  retained(media: LibraryFormat, afterId: number, throughId: number): Listing[];
};
type Provider = { key: string; provider: string };
type Attempt = { generation: number; round: number; failure: IndexerFailure | null };
export type Discovery = Attempt & { sources: Provider[] };
export type Search = Attempt & { entries: Listing[] };
type Providers = Routing & {
  sources(media: LibraryFormat): Discovery | null;
  rememberSources(media: LibraryFormat, discovery: Discovery): void;
  discover(media: LibraryFormat): Promise<Pick<Discovery, "sources" | "failure">>;
  lookup(target: Target, provider: Provider): {
    cached(): Search | null;
    search(): Promise<() => Search>;
    failed(failure: IndexerFailure): Search;
  };
  finishRound(waiting: boolean): () => { errors: number; scanned: number; total: number };
};
type Round = { generation: number; round: number; inventory: Snapshot };

async function route(ctx: Routing, scope: Target["scope"], entries: Listing[], step: string) {
  const saved = ctx.receipt(step);
  if (saved) return saved;
  const indexes = ctx.eligible(scope) ? await matchRetainedItem(ctx.matching, scope, entries) : [];
  return ctx.record(step, scope, indexes.map(index => entries[index]!.id), entries.length);
}

async function prepareBackfill(ctx: Inventory) {
  const inventory = ctx.inventory();
  // Retained routing never waits on discovery or a provider outage in another format.
  for (const [index, target] of inventory.targets.entries()) {
    if (ctx.progress(index).retainedDone) continue;
    let queued = 0, skipped = 0, afterId = 0;
    for (;;) {
      const entries = ctx.retained(target.scope.media, afterId, inventory.throughId);
      if (!entries.length) break;
      afterId = entries[entries.length - 1]!.id;
      const result = await route(ctx, target.scope, entries, `backfill:retained:${index}:${afterId}`);
      queued += result.queued; skipped += result.skipped;
    }
    ctx.update(index, progress => {
      progress.retainedDone = true;
      progress.retainedQueued = queued;
      progress.retainedSkipped = skipped;
    });
  }
}

function reuseAttempt(cached: Attempt, generation: number, round: number) {
  if (!cached.failure) return true;
  return cached.failure.retryAt !== null ? cached.failure.retryAt > Date.now()
    : cached.generation === generation && cached.round >= round;
}

function unavailable(error: unknown, name: string) {
  if (isExecutionInterruption(error)) throw error;
  return error instanceof IndexerError ? error.failure : indexerFailure(name, null, Date.now() + 60_000);
}

async function discover(ctx: Providers, media: LibraryFormat, generation: number, round: number) {
  const cached = ctx.sources(media);
  if (cached && (cached.failure || cached.sources.length) && reuseAttempt(cached, generation, round)) return cached;
  let result: Discovery;
  try {
    const { sources, failure } = await ctx.discover(media);
    result = { generation, round, sources, failure: failure ??
      (sources.length ? null : indexerFailure(`No configured ${media} indexers`, 400, null)) };
  } catch (error) {
    result = { generation, round, sources: [], failure: unavailable(error, "Indexer discovery") };
  }
  ctx.rememberSources(media, result);
  return result;
}

async function search(ctx: Providers, target: Target, provider: Provider, generation: number, round: number) {
  const lookup = ctx.lookup(target, provider);
  const cached = lookup.cached();
  if (cached && reuseAttempt(cached, generation, round)) return cached;
  let retain;
  try {
    retain = await lookup.search();
  } catch (error) {
    return lookup.failed(unavailable(error, provider.provider));
  }
  // A persistence failure is not a provider failure. Retention and the search
  // receipt commit together, outside the provider error boundary.
  return retain();
}

async function providerRound(ctx: Providers, { inventory, generation, round }: Round) {
  const waits: number[] = [];
  const providers = new Map<LibraryFormat, Provider[]>();
  for (const media of new Set(inventory.targets.map(target => target.scope.media))) {
    const step = `backfill:sources:${media}:g${generation}:${round}`;
    const discovered = await discover(ctx, media, generation, round);
    providers.set(media, discovered.sources);
    if (discovered.failure?.retryAt != null) waits.push(discovered.failure.retryAt);
    for (const [index, target] of inventory.targets.entries()) if (target.scope.media === media) ctx.update(index, progress => {
      progress.providers = progress.providers.filter(p => !p.key.startsWith("discovery:"));
      for (const provider of discovered.sources) {
        if (!progress.providers.some(p => p.key === provider.key))
          progress.providers.push({ ...provider, status: "pending", queued: 0, skipped: 0, error: null, retryAt: null });
      }
      if (discovered.failure) progress.providers.push({ key: `discovery:${media}`, provider: discovered.failure.provider,
        status: discovered.failure.retryAt === null ? "error" : "waiting", queued: 0, skipped: 0,
        error: discovered.failure.message, retryAt: discovered.failure.retryAt });
    }, step + ":record");
  }
  for (const [index, target] of inventory.targets.entries()) for (const provider of providers.get(target.scope.media) ?? []) {
    const step = `backfill:search:${index}:${provider.key}:g${generation}:${round}`;
    const progress = ctx.progress(index).providers.find(p => p.key === provider.key)!;
    if (progress.status === "completed") continue;
    if (progress.status === "waiting" && progress.retryAt !== null && progress.retryAt > Date.now()) {
      waits.push(progress.retryAt);
      continue;
    }
    const attempt = await search(ctx, target, provider, generation, round);
    let queued = 0, skipped = 0;
    for (let offset = 0; offset < attempt.entries.length; offset += 25) {
      const result = await route(ctx, target.scope, attempt.entries.slice(offset, offset + 25), step + ":batch:" + offset);
      queued += result.queued; skipped += result.skipped;
    }
    ctx.update(index, progress => {
      const current = progress.providers.find(p => p.key === provider.key)!;
      current.queued += queued; current.skipped += skipped;
      current.status = attempt.failure ? attempt.failure.retryAt === null ? "error" : "waiting" : "completed";
      current.error = attempt.failure?.message ?? null; current.retryAt = attempt.failure?.retryAt ?? null;
    }, step + ":record");
    if (attempt.failure?.retryAt != null) waits.push(attempt.failure.retryAt);
  }
  return waits;
}

export async function advanceBackfill(ctx: Inventory | Providers, input: Round | undefined) {
  if ("inventory" in ctx) {
    await prepareBackfill(ctx);
    return { to: "ready", stage: "providers", state: { v: 1, round: 1 } } as const;
  }
  if (!input) throw new Error("Missing backfill round");
  const waits = await providerRound(ctx, input);
  const cursor = providerCursor.parse({ v: 1, round: input.round + 1 });
  const finish = ctx.finishRound(waits.length > 0);
  return () => {
    const next = finish();
    if (waits.length) return { to: "waiting", stage: "providers", deadline: Math.min(...waits), state: cursor } as const;
    if (next.errors) return { to: "retry", reason: "provider-error", at: Date.now(), limit: 1 } as const;
    if (next.scanned !== next.total) throw new Error("Backfill has outstanding work");
    return { to: "done" } as const;
  };
}
