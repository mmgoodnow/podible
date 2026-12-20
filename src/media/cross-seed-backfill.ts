import type { Access } from "../runtime/store-ports";
import { createHash } from "node:crypto";
import { isExecutionInterruption } from "../runtime/execution-control";
import { z } from "zod";
import { matchRetainedItem, type ReuseMatching } from "./reuse-matching";
import { canReuse } from "./reuse-policy";
import { sourceInventory } from "./indexer-discovery";
import { indexerGateway, type IndexerGateway, type IndexerMedia, type SearchResult } from "./indexer-gateway";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import type { DiscoveredIndexer } from "./prowlarr";
import { feedIdentity } from "./release-inbox";
import { queueMatchedReuse } from "./cross-seed";
import { movieQueryEvidence, movieSearchIds, planIndexerQuery, tvSearchEvidence } from "./indexer-query-plan";
import { recordIndexerTraffic } from "./indexer-traffic";

import { backfillSummarySchema, count, key, latestKey, targetKey, targetSchema, totals, inventorySchema,
  type Target, type TargetProgress, type Snapshot } from "./backfill-progress";
export { backfillSummarySchema } from "./backfill-progress";

const safeName = (name: string) => indexerFailure(name, null, null).provider;
export const backfillStartSchema = z.object({ requestId: z.string().uuid(), limitPerProvider: z.number().int().min(1).max(150).default(50) }).strict();
export const backfillStatusParamsSchema = z.object({ requestId: z.string().uuid(), offset: count.default(0), limit: z.number().int().min(1).max(100).default(25) }).strict();
export const backfillStatusSchema = backfillSummarySchema.extend({ targets: z.array(targetSchema), nextOffset: count.nullable() });
type Summary = z.infer<typeof backfillSummarySchema>;
type Provider = { key: string; provider: string };
export type CrossSeedBackfillAdapters = {
  sources?: (media: IndexerMedia) => Promise<DiscoveredIndexer[]>;
  gateway?: Pick<IndexerGateway, "search">;
};

function snapshot(repo: Parameters<typeof canReuse>[0] & Access<"movies" | "tv" | "catalog" | "releaseInbox">): Snapshot {
  const targets: Target[] = [];
  for (const book of repo.catalog.listAllBooks()) for (const media of ["audio", "ebook"] as const) {
    const scope = { media, targetId: book.id };
    if (canReuse(repo, scope)) targets.push({ scope, title: book.title, query: `${book.title} ${book.author}`.trim() });
  }
  for (const target of repo.movies.targets()) {
    const scope = { media: "movie" as const, targetId: target.id }, movie = repo.movies.movie(target.movie_id);
    if (movie && canReuse(repo, scope))
      targets.push({ scope, title: movie.title, query: `${movie.title}${movie.year ? ` ${movie.year}` : ""}` });
  }
  for (const target of repo.tv.targets()) {
    const scope = { media: "tv" as const, targetId: target.id }, entry = repo.tv.entry(target.entry_id);
    if (entry && canReuse(repo, scope))
      targets.push({ scope, title: entry.title, query: entry.title });
  }
  return { targets, throughId: repo.releaseInbox.retainedHighWater() };
}

type BackfillStatus = Access<"getJsonState" | "getJobStatus">;
type BackfillChange = Access<"transaction" | "getJsonState" | "setJsonState">;

export function startCrossSeedBackfill(repo: BackfillChange & BackfillStatus & Access<"createJob">, raw: z.input<typeof backfillStartSchema>): Summary {
  const input = backfillStartSchema.parse(raw);
  return repo.transaction(() => {
    const prior = repo.getJsonState<Summary>(key(input.requestId));
    if (prior) {
      if (prior.limitPerProvider !== input.limitPerProvider) throw new Error("Backfill request ID already has different parameters");
      return backfillSummarySchema.parse(prior);
    }
    const latest = latestCrossSeedBackfill(repo).backfill;
    if (latest && ["queued", "running"].includes(repo.getJobStatus(latest.jobId) ?? "")) return latest;
    const job = repo.createJob({ type: "torrent_reuse_backfill", payload: { requestId: input.requestId }, idempotencyKey: key(input.requestId) });
    const now = new Date().toISOString();
    const state: Summary = { ...input, jobId: job.id, status: "queued", scanned: 0, total: 0, queued: 0, skipped: 0, errors: 0, createdAt: now, updatedAt: now };
    repo.setJsonState(key(input.requestId), state);
    repo.setJsonState(latestKey, input.requestId);
    return state;
  });
}

export function latestCrossSeedBackfill(repo: BackfillStatus): { backfill: Summary | null } {
  const id = repo.getJsonState<string>(latestKey);
  if (!id) return { backfill: null };
  return { backfill: backfillSummarySchema.parse(crossSeedBackfillStatus(repo, { requestId: id, limit: 1 })) };
}

export function cancelCrossSeedBackfill(repo: BackfillChange & BackfillStatus & Access<"markJobCancelled">, id: string): Summary {
  return repo.transaction(() => {
    const state = backfillSummarySchema.parse(repo.getJsonState(key(id)));
    repo.markJobCancelled(state.jobId, "Administrator cancelled cross-seed backfill");
    const status = repo.getJobStatus(state.jobId);
    if (status !== "succeeded" && status !== "failed") state.status = "cancelled";
    state.updatedAt = new Date().toISOString(); repo.setJsonState(key(id), state); return state;
  });
}

export function crossSeedBackfillStatus(repo: BackfillStatus, raw: z.input<typeof backfillStatusParamsSchema>) {
  const input = backfillStatusParamsSchema.parse(raw), stored = repo.getJsonState<Summary>(key(input.requestId));
  if (!stored) throw new Error("Unknown cross-seed backfill");
  const state = backfillSummarySchema.parse(stored), jobStatus = repo.getJobStatus(state.jobId);
  if (jobStatus === "cancelled" || jobStatus === "failed") state.status = jobStatus;
  else if ((jobStatus === "queued" || jobStatus === "running") && ["failed", "cancelled", "queued"].includes(state.status)) state.status = jobStatus;
  const targets: TargetProgress[] = [];
  for (let index = input.offset; index < Math.min(state.total, input.offset + input.limit); index++) {
    const progress = repo.getJsonState<TargetProgress>(targetKey(input.requestId, index));
    if (progress) targets.push(targetSchema.parse(progress));
  }
  return { ...state, targets, nextOffset: input.offset + input.limit < state.total ? input.offset + input.limit : null };
}

function updateTarget(repo: BackfillChange, id: string, index: number, change: (target: TargetProgress) => void, marker?: string) {
  return repo.transaction(() => {
    const markerKey = marker ? `${key(id)}:record:${createHash("sha256").update(`${index}:${marker}`).digest("hex")}` : null;
    if (markerKey && repo.getJsonState(markerKey)) return;
    const target = targetSchema.parse(repo.getJsonState(targetKey(id, index))), previous = totals(target);
    change(target);
    const next = totals(target), state = backfillSummarySchema.parse(repo.getJsonState(key(id)));
    for (const field of ["queued", "skipped", "errors", "scanned"] as const) state[field] += next[field] - previous[field];
    state.updatedAt = new Date().toISOString();
    repo.setJsonState(targetKey(id, index), target); repo.setJsonState(key(id), state);
    if (markerKey) repo.setJsonState(markerKey, true);
  });
}

type BackfillContext = ReuseMatching & {
  readonly repo: Parameters<typeof queueMatchedReuse>[0] & Access<"getJsonState" | "setJsonState" | "releaseInbox">;
};

async function route(ctx: BackfillContext, id: string, target: Target, entries: { id: number; result: SearchResult<IndexerMedia> }[],
  step: string, origin: "backfill-history" | "backfill-search") {
  const receiptKey = `${key(id)}:batch:${createHash("sha256").update(step).digest("hex")}`;
  const saved = ctx.repo.getJsonState<{ queued: number; skipped: number }>(receiptKey);
  if (saved) return saved;
  const indexes = canReuse(ctx.repo, target.scope) ? await matchRetainedItem(ctx, target.scope, entries) : [];
  return ctx.repo.transaction(() => {
    const previous = ctx.repo.getJsonState<{ queued: number; skipped: number }>(receiptKey);
    if (previous) return previous;
    const admitted = queueMatchedReuse(ctx.repo, target.scope, indexes.map(index =>
      ({ releaseId: entries[index]!.id, origin, backfillId: id })));
    const queued = admitted.filter(row => row.queued).length, skipped = entries.length - queued;
    const result = { queued, skipped }; ctx.repo.setJsonState(receiptKey, result); return result;
  });
}

export async function prepareBackfill(ctx: BackfillContext, id: string, active: () => void) {
  const inventory = ctx.repo.transaction(() => {
    active();
    const prior = ctx.repo.getJsonState<Snapshot>(`${key(id)}:snapshot`);
    const inventory = prior ? inventorySchema.parse(prior) : snapshot(ctx.repo);
    const current = backfillSummarySchema.parse(ctx.repo.getJsonState(key(id)));
    current.status = "running"; current.total = inventory.targets.length;
    ctx.repo.setJsonState(`${key(id)}:snapshot`, inventory);
    for (const [index, target] of inventory.targets.entries()) if (!ctx.repo.getJsonState(targetKey(id, index)))
      ctx.repo.setJsonState(targetKey(id, index), { scope: target.scope, title: target.title, retainedDone: false, retainedQueued: 0, retainedSkipped: 0,
        providers: [{ key: `discovery:${target.scope.media}`, provider: "Indexer discovery", status: "pending", queued: 0, skipped: 0, error: null, retryAt: null }] });
    ctx.repo.setJsonState(key(id), current);
    return inventory;
  });
  // Retained routing never waits on discovery or a provider outage in another format.
  for (const [index, target] of inventory.targets.entries()) {
    active();
    if (targetSchema.parse(ctx.repo.getJsonState(targetKey(id, index))).retainedDone) continue;
    let queued = 0, skipped = 0, afterId = 0;
    for (;;) {
      const entries = ctx.repo.releaseInbox.retainedPage(target.scope.media, afterId, inventory.throughId, 25);
      if (!entries.length) break;
      afterId = entries[entries.length - 1]!.id;
      const result = await route(ctx, id, target, entries, `backfill:retained:${index}:${afterId}`, "backfill-history");
      queued += result.queued; skipped += result.skipped;
    }
    active();
    updateTarget(ctx.repo, id, index, progress => {
      progress.retainedDone = true; progress.retainedQueued = queued; progress.retainedSkipped = skipped;
    });
  }
}

/** One provider pass. Never repeat inventory or retained matching after handoff. */
export async function providerRound(ctx: BackfillContext, state: Summary, inventory: Snapshot,
  generation: number | null, round: number, active: () => void, adapters: CrossSeedBackfillAdapters, now = Date.now) {
  const id = state.requestId;
  const sourceList = async (media: IndexerMedia) => adapters.sources
    ? {sources:await adapters.sources(media),failure:null}
    : sourceInventory(ctx.getSettings(),media);
  const gateway = adapters.gateway ?? indexerGateway;
  const waits: number[] = [];
  const providers: Partial<Record<IndexerMedia, Provider[]>> = {};
  for (const media of [...new Set(inventory.targets.map(target => target.scope.media))]) {
    const step = `backfill:sources:${media}:g${generation}:${round}`, cacheKey = `${key(id)}:sources:${media}`;
    type Discovery = { generation: number | null; round: number; sources: Provider[]; failure: import("@podible/application/providers").IndexerFailure | null };
    async function discover(): Promise<Discovery> {
      active(); const cached = ctx.repo.getJsonState<Discovery>(cacheKey);
      if (cached && (!cached.failure && cached.sources.length || cached.failure?.retryAt !== null && cached.failure?.retryAt !== undefined && cached.failure.retryAt > now() ||
        cached.failure?.retryAt === null && cached.generation === generation && cached.round >= round)) return cached;
      let result: Discovery;
      try {
        const inventory = await sourceList(media);
        const sources = [...new Map(inventory.sources.map(source => [feedIdentity(source, media), { key: feedIdentity(source, media), provider: safeName(source.name) }])).values()];
        result = { generation, round, sources, failure: inventory.failure ?? (sources.length ? null : indexerFailure(`No configured ${media} indexers`, 400, null)) };
      } catch (error) {
        if (isExecutionInterruption(error)) throw error;
        result = { generation, round, sources: [], failure: error instanceof IndexerError ? error.failure : indexerFailure("Indexer discovery", null, now() + 60_000) };
      }
      active(); ctx.repo.setJsonState(cacheKey, result); return result;
    }
    const discovered = await discover();
    providers[media] = discovered.sources;
    if (discovered.failure?.retryAt != null) waits.push(discovered.failure.retryAt);
    active();
    for (const [index, target] of inventory.targets.entries()) if (target.scope.media === media) updateTarget(ctx.repo, id, index, progress => {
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
  for (const [index, target] of inventory.targets.entries()) for (const provider of providers[target.scope.media] ?? []) {
    const step = `backfill:search:${index}:${provider.key}:g${generation}:${round}`;
    const progress = targetSchema.parse(ctx.repo.getJsonState(targetKey(id, index))).providers.find(p => p.key === provider.key)!;
    if (progress.status === "completed") continue;
    if (progress.status === "waiting" && progress.retryAt !== null && progress.retryAt > now()) {
      waits.push(progress.retryAt);
      continue;
    }
    async function search() {
      active();
      const { media, targetId } = target.scope;
      const movieTarget = media === "movie" ? ctx.repo.movies.target(targetId) : null;
      const movie = movieTarget ? ctx.repo.movies.movie(movieTarget.movie_id) : null;
      const tvTarget = media === "tv" ? ctx.repo.tv.target(targetId) : null;
      const entry = tvTarget ? ctx.repo.tv.entry(tvTarget.entry_id) : null;
      const book = media === "audio" || media === "ebook" ? ctx.repo.catalog.getBookRow(targetId) : null;
      const owned = new Set(entry ? ctx.repo.tv.activeEpisodes(targetId).map(ep => ep.episode_id) : []);
      const tv = entry ? tvSearchEvidence(entry, entry.episodes.filter(ep => owned.has(ep.id))) : null;
      const evidence = movie ? movieQueryEvidence(movie) : tv?.evidence ??
        { media, query: target.query, title: target.title, author: book?.author };
      const options = movie ? { ids: movieSearchIds(movie) } : tv?.options;
      const cacheKey = `${key(id)}:search:${createHash("sha256").update(JSON.stringify([evidence, options, provider.key])).digest("hex")}`;
      type Cached = { generation: number | null; round: number; entries: ReturnType<Access<"releaseInbox">["releaseInbox"]["retainSearchResults"]>; failure: import("@podible/application/providers").IndexerFailure | null };
      const cached = ctx.repo.getJsonState<Cached>(cacheKey);
      if (cached && (!cached.failure || cached.failure.retryAt !== null && cached.failure.retryAt > now() || cached.failure.retryAt === null && cached.generation === generation && cached.round >= round))
        return cached;
      const remember = (entries: Cached["entries"], failure: Cached["failure"]) => {
        active(); const result = { generation, round, entries, failure }; ctx.repo.setJsonState(cacheKey, result); return result;
      };
      let batch: Awaited<ReturnType<IndexerGateway["search"]>>;
      try {
        const source = (await sourceList(target.scope.media)).sources.find(source => feedIdentity(source, target.scope.media) === provider.key);
        if (!source) return remember([], indexerFailure(provider.provider, 400, null));
        active();
        const plan = await planIndexerQuery(ctx.getSettings(), evidence, ctx.modelProvider);
        active();
        batch = await gateway.search([source], plan.primaryQuery, media, { limit: state.limitPerProvider,
          ...options, alternateQuery: plan.alternateQuery,
          onRequest: mode => recordIndexerTraffic(ctx.repo, "reuse", mode === "id" ? "search_id" : "search_text") });
      } catch (error) { if (isExecutionInterruption(error)) throw error; return remember([], error instanceof IndexerError ? error.failure : indexerFailure(provider.provider, null, now() + 60_000)); }
      active();
      return ctx.repo.transaction(() => {
        ctx.repo.releaseInbox.ensureFeed(provider.key, provider.provider, target.scope.media, new Date().toISOString());
        return remember(ctx.repo.releaseInbox.retainSearchResults(provider.key, batch.results.slice(0, state.limitPerProvider), new Date().toISOString()), batch.failures[0] ?? null);
      });
    }
    const attempt = await search();
    let queued = 0, skipped = 0;
    for (let offset = 0; offset < attempt.entries.length; offset += 25) {
      const result = await route(ctx, id, target, attempt.entries.slice(offset, offset + 25), step + ":batch:" + offset, "backfill-search");
      queued += result.queued; skipped += result.skipped;
    }
    active(); updateTarget(ctx.repo, id, index, target => {
      const current = target.providers.find(p => p.key === provider.key)!;
      current.queued += queued; current.skipped += skipped;
      current.status = attempt.failure ? attempt.failure.retryAt === null ? "error" : "waiting" : "completed";
      current.error = attempt.failure?.message ?? null; current.retryAt = attempt.failure?.retryAt ?? null;
    }, step + ":record");
    if (attempt.failure?.retryAt !== null && attempt.failure?.retryAt !== undefined) waits.push(attempt.failure.retryAt);
  }
  return waits;
}
